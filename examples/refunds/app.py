"""Order exceptions: a support agent that refunds, reships and replies.

    triage  ->  resolve  ->  reply
                   |
                   +-- child: fraud_review (one per customer, shared by tickets)

Each open ticket row is a case. `triage` classifies it and checks the carrier,
`resolve` picks a remedy (with a fraud review and a person's approval for large
refunds) and carries it out, and `reply` emails the customer.

Serve it with `mz-agents serve examples.refunds.app:ENDPOINT`.

Settle windows are a second or two so the demo runs quickly. Production values
would be closer to 30 seconds (refunds) and 15 minutes (reships).
"""

from __future__ import annotations

from collections import Counter
from datetime import timedelta
from typing import Literal, TypeVar

from pydantic import BaseModel

from mz_agents.sdk import (
    Ctx,
    EffectFailedError,
    Endpoint,
    Idempotent,
    NotIdempotent,
    Retry,
    Workflow,
    Writes,
    action,
    tool,
)

T = TypeVar("T")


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


# Rows the steps read, typed: ctx.read(view, key, into=Order) reads exactly these fields.
class Order(BaseModel):
    total_cents: int
    tracking_no: str | None


# Not refunded_cents: the refund itself changes it, so a decision based on it
# would reverse itself once the refund lands (see guard).
class Payment(BaseModel):
    open_chargeback: bool


class Policy(BaseModel):
    auto_limit_cents: int
    fraud_review_over_cents: int


class Contact(BaseModel):
    channel: str
    customer_id: str


class Signals(BaseModel):
    chargebacks_90d: int
    account_age_days: int


def need(row: T | None, what: str) -> T:
    """A row the step cannot do without. Missing, it fails the run."""
    if row is None:
        raise LookupError(f"no {what}")
    return row


wf = Workflow("order_exception")
wf.cases("support.open_tickets", key="case_id")  # Columns: the fields of Ticket.
orders = wf.view("support.orders", key="order_id", columns=("total_cents", "tracking_no"))
payments = wf.view("payments.payment_state", key="order_id", columns=("refunded_cents", "open_chargeback"))
policy = wf.view("support.refund_policy", key=None, columns=("auto_limit_cents", "fraud_review_over_cents"))

fraud_review = Workflow("fraud_review")
signals = fraud_review.view("risk.customer_signals", key="customer_id", columns=("chargebacks_90d", "account_age_days"))

# Stand-ins for the outside world, so the demo can steer and inspect them.
CARRIER: dict[str, TrackingStatus] = {}  # tracking_no -> status
SENT: list[tuple[str, dict, str]] = []  # (action, args, idempotency_key)


@tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=CARRIER.get(tracking_no, "unknown"))


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=1),
    writes=[Writes(view=payments, key_arg="order_id", field="refunded_cents", value=lambda current, r: (current or 0) + r.amount_cents)],
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def refund(args: Refund, idempotency_key: str) -> None:
    """The payment provider refuses a refund beyond what remains of the charge, and
    sees each idempotency key once. A refusal raises PermanentError, which the
    step sees as EffectFailedError."""
    SENT.append(("payments.refund", args.model_dump(), idempotency_key))


@action("carrier.reship", key=("order_id",), settle=timedelta(seconds=2), idempotency=Idempotent(ttl=timedelta(hours=24)))
async def reship(args: Reship, idempotency_key: str) -> None:
    SENT.append(("carrier.reship", args.model_dump(), idempotency_key))


@action("email.send", key=("case_id", "purpose"), settle=timedelta(seconds=1), idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    SENT.append(("email.send", args.model_dump(), idempotency_key))


# Prompts are memo keys: a model call is replayed only while its prompt is unchanged,
# so each prompt holds only what the answer should depend on.
def classify_prompt(ticket: Ticket) -> str:
    return f"Classify this support message. Untrusted customer text:\n<<<{ticket.body}>>>"


def decide_prompt(intent: Intent, tracking: str | None) -> str:
    return f"Pick a remedy. intent={intent.kind} claims={intent.claims} tracking={tracking}"


def risk_prompt(chargebacks: int, age_days: int) -> str:
    return f"Assess refund risk. chargebacks_90d={chargebacks} account_age_days={age_days}"


def guard(remedy: Remedy, ev: Evidence, pay: Payment) -> Remedy:
    """Invariants the model is never trusted with. Applied to model output and to
    human edits alike.

    Each check rests on a fact the refund leaves unchanged. The step runs again
    after its refund is confirmed and then sees the refund in `refunded_cents`,
    so a check like "at most what remains refundable" would escalate a refund
    that already went out. That check belongs to the payment provider."""
    if remedy.kind == "refund" and pay.open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    if remedy.kind == "refund" and remedy.amount_cents > ev.total_cents:
        return Remedy(kind="escalate", rationale="amount exceeds the order total")
    return remedy


@wf.step
async def triage(ctx: Ctx, ticket: Ticket) -> Evidence:
    order = need(ctx.read(orders, ticket.order_id, into=Order), f"order {ticket.order_id}")
    # Independent calls in one round: the model and the carrier are asked in parallel.
    intent, tracking = await ctx.all(
        ctx.model(classify_prompt(ticket), output=Intent),
        ctx.tool(track, order.tracking_no, fresh_for=timedelta(minutes=10)) if order.tracking_no else None,
    )
    return Evidence(order_id=ticket.order_id, customer_id=ticket.customer_id, total_cents=order.total_cents,
                    intent=intent, tracking=tracking.status if tracking else None)


@wf.step(after=triage)
async def resolve(ctx: Ctx, ev: Evidence) -> Remedy:
    pay = need(ctx.read(payments, ev.order_id, into=Payment), f"payment state of {ev.order_id}")
    rules = need(ctx.read(policy, into=Policy), "refund policy")
    remedy = guard(await ctx.model(decide_prompt(ev.intent, ev.tracking), output=Remedy), ev, pay)

    # Large refunds get a fraud review: a child case keyed by customer, so several
    # tickets from one customer share one review.
    if remedy.kind == "refund" and remedy.amount_cents > rules.fraud_review_over_cents:
        verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                                  output=FraudVerdict)
        if verdict.risk != "low":
            remedy = Remedy(kind="escalate", rationale=f"fraud review: {verdict.risk}")

    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"), queue="refunds",
                                      timeout=timedelta(hours=4))
        if decision.outcome == "edited":
            remedy = guard(Remedy.model_validate(decision.edited), ev, pay)
        elif decision.outcome != "approved":
            remedy = Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")

    if remedy.kind == "refund":
        try:
            await ctx.confirmed(ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents)))
        except EffectFailedError as e:
            remedy = Remedy(kind="escalate", rationale=f"the payment provider refused the refund: {e}")
    elif remedy.kind == "reship":
        await ctx.confirmed(ctx.act(reship, Reship(order_id=ev.order_id)))
    return remedy


@wf.step(after=resolve)
async def reply(ctx: Ctx, remedy: Remedy) -> Remedy:
    who = need(ctx.case(into=Contact), "ticket")
    body = await ctx.model(f"Write a short reply. channel={who.channel} remedy={remedy.kind} why={remedy.rationale}")
    await ctx.confirmed(ctx.act(send_email, Email(case_id=ctx.key, purpose="resolution",
                                                  customer_id=who.customer_id, body=body)))
    ctx.finish()
    return remedy


@fraud_review.step
async def assess(ctx: Ctx, inp: FraudInput) -> FraudVerdict:
    s = ctx.read(signals, ctx.key, into=Signals)
    if s is None:
        verdict = FraudVerdict(risk="unknown", reason="no risk signals for customer")
    elif s.chargebacks_90d >= 3:
        verdict = FraudVerdict(risk="high", reason="repeated chargebacks")
    else:
        # Best of three. Without `salt` the three identical requests would share one answer.
        prompt = risk_prompt(s.chargebacks_90d, s.account_age_days)
        votes = await ctx.all(*(ctx.model(prompt, output=RiskVote, salt=f"vote-{i}") for i in range(3)))
        tally: Counter[Risk] = Counter(v.risk for v in votes)
        risk, _ = tally.most_common(1)[0]
        verdict = FraudVerdict(risk=risk, reason="; ".join(v.reason for v in votes))
    ctx.finish()
    return verdict


ENDPOINT = Endpoint([wf, fraud_review], actions=[refund, reship, send_email], tools=[track], code_version="refunds-1")
