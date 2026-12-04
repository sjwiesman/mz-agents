"""Order exceptions: a support agent that refunds, reships and replies.

    body:  triage (step)  ->  choose (step)  ->  refund or reship  ->  reply
                                 |
                                 +-- child: fraud_review (one per customer, shared by tickets)

Each open ticket row is a case. `triage` classifies the ticket and checks the
carrier. `choose` picks a remedy, with a fraud review and a person's approval
for large refunds. Both are steps: live while they run, and fixed once they
return. The body then carries the remedy out and emails the customer. The
refund, the reship and the email are decisions taken once, so each is
committed, and the body returns `ctx.end(remedy)` to end the case.

Serve it with `mz-workflows serve examples.workflows.refunds.app:ENDPOINT`.

Settle windows are a second or two so the demo runs quickly. Production values
would be closer to 30 seconds (refunds) and 15 minutes (reships).
"""

from __future__ import annotations

import re
from collections import Counter
from datetime import timedelta
from typing import Any, Literal

from pydantic import BaseModel

from mz_workflows import (
    Ctx,
    EffectFailedError,
    Endpoint,
    Idempotent,
    NotIdempotent,
    Retry,
    Workflow,
    action,
    observable,
    view,
)


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    channel: str
    body: str  # Written by the customer: untrusted.


class Intent(BaseModel):
    kind: Literal["not_received", "damaged", "refund_request", "other"]
    claims: list[str]


TrackingStatus = Literal["in_transit", "delivered", "lost", "unknown"]


class Tracking(BaseModel):
    status: TrackingStatus


class Evidence(BaseModel):
    order_id: str
    customer_id: str
    total_cents: int
    intent: Intent
    tracking: str | None


class Remedy(BaseModel):
    kind: Literal["refund", "reship", "reply_only", "escalate"]
    amount_cents: int = 0
    rationale: str


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class Reship(BaseModel):
    order_id: str


class Email(BaseModel):
    case_id: str
    purpose: str
    customer_id: str
    body: str


class FraudInput(BaseModel):
    customer_id: str


Risk = Literal["low", "medium", "high"]


class RiskVote(BaseModel):
    risk: Risk
    reason: str


class FraudVerdict(BaseModel):
    risk: Risk | Literal["unknown"]
    reason: str


class Order(BaseModel):
    total_cents: int
    tracking_no: str | None


class Payment(BaseModel):
    open_chargeback: bool


class Policy(BaseModel):
    auto_limit_cents: int
    fraud_review_over_cents: int


class Signals(BaseModel):
    chargebacks_90d: int
    account_age_days: int


tickets = view("support.open_tickets", key="case_id", row=Ticket)
orders = view("support.orders", key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
policy = view("support.refund_policy", key="policy_id", row=Policy)
signals = view("risk.customer_signals", key="customer_id", row=Signals)

wf = Workflow("order_exception", cases=tickets, grace=timedelta(0))
fraud_review = Workflow("fraud_review")

# Stand-ins for the outside world, so the demo can steer and inspect them.
CARRIER: dict[str, TrackingStatus] = {}  # tracking_no -> status
SENT: list[tuple[str, dict, str]] = []  # (action, args, idempotency_key)
PROMPTS: list[str] = []  # Every prompt the model was asked, so the demo can count what was paid for.


def llm(prompt: str) -> Any:
    """A stand-in model: reads the prompt the way a real one would, deterministically."""
    PROMPTS.append(prompt)
    if prompt.startswith("Classify"):
        body = prompt.split("<<<", 1)[1].rstrip(">")
        kind = "not_received" if "never arrived" in body else "damaged"
        return {"kind": kind, "claims": [body]}
    if prompt.startswith("Pick a remedy"):
        if "tracking=lost" in prompt:
            return {"kind": "reship", "rationale": "the carrier lost the parcel"}
        if "tracking=delivered" in prompt and "not_received" in prompt:
            return {"kind": "reply_only", "rationale": "the carrier shows it delivered"}
        amount = re.search(r"refund \$(\d+)", prompt)
        return {
            "kind": "refund",
            "amount_cents": int(amount.group(1)) * 100 if amount else 0,
            "rationale": "damaged on arrival",
        }
    if prompt.startswith("Assess refund risk"):
        return {"risk": "low", "reason": "long-standing customer"}
    return f"Dear customer: {prompt.split('why=', 1)[-1]}."


@observable("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=CARRIER.get(tracking_no, "unknown"))


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=1),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def refund(args: Refund, idempotency_key: str) -> None:
    """The payment provider refuses a refund beyond what remains of the charge, and
    sees each idempotency key once. A refusal raises PermanentError, which the
    body sees as EffectFailedError."""
    SENT.append(("payments.refund", args.model_dump(), idempotency_key))


@action(
    "carrier.reship", key=("order_id",), settle=timedelta(seconds=2), idempotency=Idempotent(ttl=timedelta(hours=24))
)
async def reship(args: Reship, idempotency_key: str) -> None:
    SENT.append(("carrier.reship", args.model_dump(), idempotency_key))


@action("email.send", key=("case_id", "purpose"), settle=timedelta(seconds=1), idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    SENT.append(("email.send", args.model_dump(), idempotency_key))


# The model is called through observables. An observable's answer is recorded per case and reused while its args are
# unchanged, so each prompt holds only what the answer should depend on. Bump an observable's `version` when the
# model or its settings change, so recorded answers are asked again.
@observable("llm.classify", version="fake-1")
async def classify(prompt: str) -> Intent:
    return llm(prompt)


@observable("llm.decide", version="fake-1")
async def decide(prompt: str) -> Remedy:
    return llm(prompt)


@observable("llm.risk_vote", version="fake-1")
async def risk_vote(prompt: str, vote: int) -> RiskVote:
    """`vote` only tells repeated votes apart: identical args would share one answer."""
    return llm(prompt)


@observable("llm.reply", version="fake-1")
async def write_reply(prompt: str) -> str:
    return llm(prompt)


def classify_prompt(ticket: Ticket) -> str:
    return f"Classify this support message. Untrusted customer text:\n<<<{ticket.body}>>>"


def decide_prompt(intent: Intent, tracking: str | None) -> str:
    return f"Pick a remedy. intent={intent.kind} claims={intent.claims} tracking={tracking}"


def risk_prompt(chargebacks: int, age_days: int) -> str:
    return f"Assess refund risk. chargebacks_90d={chargebacks} account_age_days={age_days}"


def guard(remedy: Remedy, ev: Evidence, pay: Payment) -> Remedy:
    """Invariants the model is never trusted with. Applied to model output and to
    human edits alike."""
    if remedy.kind == "refund" and pay.open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    if remedy.kind == "refund" and remedy.amount_cents > ev.total_cents:
        return Remedy(kind="escalate", rationale="amount exceeds the order total")
    return remedy


@wf.step
async def triage(ctx: Ctx, ticket: Ticket) -> Evidence:
    order = ctx.rows(orders)[ticket.order_id]
    # Independent calls in one round: the model and the carrier are asked in parallel.
    intent, tracking = await ctx.all(
        ctx.observe(classify, classify_prompt(ticket)),
        ctx.observe(track, order.tracking_no, expire_after=timedelta(minutes=10)) if order.tracking_no else None,
    )
    return Evidence(
        order_id=ticket.order_id,
        customer_id=ticket.customer_id,
        total_cents=order.total_cents,
        intent=intent,
        tracking=tracking.status if tracking else None,
    )


@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    """Live until it returns: a chargeback opened while the approval waits re-runs
    it, the request leaves the queue, and the recorded model answer is reused."""
    pay = ctx.rows(payments)[ev.order_id]
    rules = ctx.rows(policy)["default"]
    remedy = guard(await ctx.observe(decide, decide_prompt(ev.intent, ev.tracking)), ev, pay)

    # Large refunds get a fraud review: a child case keyed by customer, so several
    # tickets from one customer share one review.
    if remedy.kind == "refund" and remedy.amount_cents > rules.fraud_review_over_cents:
        verdict = await ctx.child(
            fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id), output=FraudVerdict
        )
        if verdict.risk != "low":
            return Remedy(kind="escalate", rationale=f"fraud review: {verdict.risk}")

    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval(
            "refund", show=remedy, material=("kind", "amount_cents"), queue="refunds", timeout=timedelta(hours=4)
        )
        if decision.outcome == "edited":
            return guard(Remedy.model_validate(decision.edited), ev, pay)
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")
    return remedy


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ev = await ctx.step(triage, ticket)
    remedy = await ctx.step(choose, ev)
    if remedy.kind == "refund":
        try:
            await ctx.commit(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
        except EffectFailedError as e:
            remedy = Remedy(kind="escalate", rationale=f"the payment provider refused the refund: {e}")
    elif remedy.kind == "reship":
        await ctx.commit(reship, Reship(order_id=ev.order_id))
    body = await ctx.observe(
        write_reply, f"Write a short reply. channel={ticket.channel} remedy={remedy.kind} why={remedy.rationale}"
    )
    await ctx.commit(
        send_email, Email(case_id=ctx.key, purpose="resolution", customer_id=ticket.customer_id, body=body)
    )
    return ctx.end(remedy)


@fraud_review.run
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    s = ctx.rows(signals).get(ctx.key)
    if s is None:
        return ctx.end(FraudVerdict(risk="unknown", reason="no risk signals for customer"))
    if s.chargebacks_90d >= 3:
        return ctx.end(FraudVerdict(risk="high", reason="repeated chargebacks"))
    # Best of three. Without the vote index the three identical calls would share one answer.
    prompt = risk_prompt(s.chargebacks_90d, s.account_age_days)
    votes = await ctx.all(*(ctx.observe(risk_vote, prompt, i) for i in range(3)))
    tally: Counter[Risk] = Counter(v.risk for v in votes)
    risk, _ = tally.most_common(1)[0]
    return ctx.end(FraudVerdict(risk=risk, reason="; ".join(v.reason for v in votes)))


ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reship, send_email],
    observables=[track, classify, decide, risk_vote, write_reply],
    views=[tickets, orders, payments, policy, signals],
    code_version="refunds-1",
)
