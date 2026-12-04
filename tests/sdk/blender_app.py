"""The broken-blender workflow (protocol §10), written with the SDK.

The golden protocol fixtures take their manifest and observe requests from this
app, and `test_conformance.py` checks that `handle_invoke` reproduces every
invoke fixture exactly.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents.sdk import (
    Ctx,
    Endpoint,
    Idempotent,
    NotIdempotent,
    Retry,
    Workflow,
    action,
    observable,
    view,
)

CODE_VERSION = "2026-11-05.1"


class Ticket(BaseModel):
    order_id: str
    customer_id: str
    channel: str
    body: str


class Intent(BaseModel):
    kind: Literal["not_received", "damaged", "refund_request", "other"]
    claims: list[str]


class Remedy(BaseModel):
    kind: Literal["refund", "reship", "reply_only", "escalate"]
    amount_cents: int
    rationale: str


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class Email(BaseModel):
    case_id: str
    purpose: str
    customer_id: str
    body: str


class Tracking(BaseModel):
    status: str


class Order(BaseModel):
    total_cents: int
    tracking_no: str | None


class Payment(BaseModel):
    refunded_cents: int
    open_chargeback: bool


class Policy(BaseModel):
    auto_limit_cents: int


tickets = view("support.open_tickets", key="case_id", row=Ticket)
orders = view("support.orders", key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
policy = view("support.refund_policy", key="policy_id", row=Policy)
wf = Workflow("order_exception", cases=tickets, grace=timedelta(0))

# What the fake providers received, for endpoint tests.
SENT: list[tuple[str, dict, str]] = []


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=8),
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)),
)
async def refund(args: Refund, idempotency_key: str) -> None:
    SENT.append(("payments.refund", args.model_dump(), idempotency_key))


@action("email.send", key=("case_id", "purpose"), settle=timedelta(seconds=2), idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> dict:
    SENT.append(("email.send", args.model_dump(), idempotency_key))
    return {"message_id": "msg-77"}


@observable("carrier.track", version="2", retry=Retry(max_attempts=3, backoff=timedelta(seconds=1)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status="delivered")


# The model is called through observables, whose bodies the fixtures never run.
@observable("llm.classify", version="fake-1")
async def classify(prompt: str) -> Intent:
    raise NotImplementedError


@observable("llm.decide", version="fake-1")
async def decide(prompt: str) -> Remedy:
    raise NotImplementedError


@observable("llm.reply", version="fake-1")
async def write_reply(prompt: str) -> str:
    raise NotImplementedError


def classify_prompt(ticket: Ticket) -> str:
    return f"Classify this support message:\n<<<{ticket.body}>>>"


def decide_prompt(intent: Intent) -> str:
    return f"Pick a remedy. intent={intent.kind} claims={intent.claims}"


def reply_prompt(channel: str, outcome: str) -> str:
    return f"Write a short reply. channel={channel} outcome={outcome}"


def guard(remedy: Remedy, total_cents: int, pay) -> Remedy:
    """Invariants the model is never trusted with, each on a fact the refund leaves
    unchanged (see examples/workflows/refunds/app.py guard)."""
    if remedy.kind == "refund" and pay.open_chargeback:
        return Remedy(kind="reply_only", amount_cents=0, rationale="a chargeback is in progress")
    if remedy.kind == "refund" and remedy.amount_cents > total_cents:
        return Remedy(kind="escalate", amount_cents=0, rationale="amount exceeds the order total")
    return remedy


@wf.run
async def resolve(ctx: Ctx, ticket: Ticket) -> object:
    order = ctx.rows(orders, fields=("total_cents", "tracking_no")).get(ticket.order_id)
    intent = await ctx.observe(classify, classify_prompt(ticket))
    ctx.log("triaged", intent=intent.kind)

    pay = ctx.rows(payments, fields=("refunded_cents", "open_chargeback")).get(ticket.order_id)
    rules = ctx.rows(policy, fields=("auto_limit_cents",)).get("default")
    assert order is not None and rules is not None
    remedy = guard(await ctx.observe(decide, decide_prompt(intent)), order.total_cents, pay)

    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        ctx.log("awaiting approval", amount_cents=remedy.amount_cents)
        decision = await ctx.approval(
            "refund", show=remedy, material=("kind", "amount_cents"), queue="refunds", timeout=timedelta(hours=4)
        )
        if decision.outcome != "approved":
            remedy = Remedy(kind="reply_only", amount_cents=0, rationale=decision.note or "not approved")

    if remedy.kind == "refund":
        await ctx.commit(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))

    body = await ctx.observe(write_reply, reply_prompt(ticket.channel, remedy.rationale))
    email = Email(case_id=ctx.key, purpose="resolution", customer_id=ticket.customer_id, body=body)
    await ctx.commit(send_email, email)
    return ctx.end(remedy)


ENDPOINT = Endpoint(
    [wf],
    actions=[refund, send_email],
    observables=[track, classify, decide, write_reply],
    views=[orders, payments, policy],
    code_version=CODE_VERSION,
)
