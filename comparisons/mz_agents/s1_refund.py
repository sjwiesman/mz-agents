"""S1. Refund with approval.

    decide  ->  notify

A ticket is a case started from code:
`client.start("s1_refund", ticket.ticket_id, ticket)`.

This module also holds what S2 to S7 share: the refund and mail actions, the
row projections, and `need`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal, TypeVar

from pydantic import BaseModel

from comparisons.common.services import PermanentFailure, Remedy, Ticket, mail, payments
from mz_agents.sdk import (
    Ctx,
    EffectFailedError,
    FailedEffect,
    Idempotent,
    NotIdempotent,
    PermanentError,
    Retry,
    Workflow,
    Writes,
    action,
)

T = TypeVar("T")

wf = Workflow("s1_refund")
orders = wf.view("support.orders", key="order_id", columns=("customer_id", "total_cents", "tracking_no"))
payment_state = wf.view("payments.payment_state", key="order_id", columns=("refunded_cents", "open_chargeback"))
policy = wf.view("support.refund_policy", key=None, columns=("auto_limit_cents",))


# Row projections: ctx.read(view, key, into=X) reads exactly X's fields, and only
# those fields are premises of the step.
class OrderRow(BaseModel):
    customer_id: str
    total_cents: int


# Not refunded_cents: the refund changes it, and a decision that reads it would
# reverse itself once the refund lands.
class Chargeback(BaseModel):
    open_chargeback: bool


class Policy(BaseModel):
    auto_limit_cents: int


class Refund(BaseModel):
    order_id: str
    amount_cents: int


class Email(BaseModel):
    """`ref` names the business object (ticket, trip, statement, conversation)
    and `purpose` the message. Together they are the effect's key, so one
    (ref, purpose) is sent at most once."""

    ref: str
    purpose: str
    customer_id: str
    subject: str
    body: str


class Outcome(BaseModel):
    ticket_id: str
    customer_id: str
    kind: Literal["refunded", "declined", "reply_only", "refund_failed", "chargeback"]
    amount_cents: int = 0


def need(row: T | None, what: str) -> T:
    """A row the step cannot do without. Missing, it fails the run, which re-runs
    when the row appears."""
    if row is None:
        raise LookupError(f"no {what}")
    return row


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    writes=[Writes(view=payment_state, key_arg="order_id", field="refunded_cents",
                   value=lambda current, r: (current or 0) + r.amount_cents)],
    idempotency=Idempotent(ttl=timedelta(hours=24)),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def refund(args: Refund, idempotency_key: str) -> None:
    try:
        await payments.refund(args.order_id, args.amount_cents, idempotency_key)
    except PermanentFailure as e:
        raise PermanentError(str(e)) from e


@action("mail.send", key=("ref", "purpose"), settle=timedelta(seconds=10), idempotency=NotIdempotent())
async def send_mail(args: Email, idempotency_key: str) -> None:
    """mail.send cannot deduplicate. An attempt that raises anything but a refusal
    may have sent, so it becomes `unknown` for an operator and is never retried."""
    try:
        await mail.send(args.customer_id, args.subject, args.body)
    except PermanentFailure as e:
        raise PermanentError(str(e)) from e


# The prompt is the memo key of the model call: a re-run with the same prompt
# replays the recorded remedy. It holds only facts the refund leaves unchanged.
def remedy_prompt(t: Ticket, order: OrderRow, chargeback: bool) -> str:
    return ("Choose a remedy for this support ticket: refund (with amount_cents) or reply_only.\n"
            f"Order total: {order.total_cents} cents. Chargeback open: {chargeback}.\n"
            f"Customer message (untrusted):\n<<<{t.body}>>>")


def outcome_mail(o: Outcome) -> Email:
    text = {
        "refunded": f"We refunded {o.amount_cents / 100:.2f}.",
        "declined": "We reviewed your request and cannot refund this order.",
        "reply_only": "Thanks for writing in. We looked into your order.",
        "refund_failed": "We could not issue your refund and have passed it to a specialist.",
        "chargeback": "A chargeback is in progress for this order, so we cannot refund it directly.",
    }[o.kind]
    return Email(ref=o.ticket_id, purpose=f"outcome:{o.kind}", customer_id=o.customer_id,
                 subject="About your support request", body=text)


@wf.step
async def decide(ctx: Ctx, t: Ticket) -> Outcome:
    order = need(ctx.read(orders, t.order_id, into=OrderRow), f"order {t.order_id}")
    pay = need(ctx.read(payment_state, t.order_id, into=Chargeback), f"payment state of {t.order_id}")
    remedy = await ctx.model(remedy_prompt(t, order, pay.open_chargeback), output=Remedy)

    def out(kind: str, amount: int = 0) -> Outcome:
        return Outcome(ticket_id=t.ticket_id, customer_id=t.customer_id, kind=kind, amount_cents=amount)

    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return out("reply_only")
    limit = need(ctx.read(policy, into=Policy), "refund policy").auto_limit_cents
    if remedy.amount_cents > limit:
        decision = await ctx.approval("refund", show={"ticket": t.body, "order_id": t.order_id,
                                                      "amount_cents": remedy.amount_cents},
                                      material=("order_id", "amount_cents"), queue="refunds",
                                      timeout=timedelta(hours=4))
        if decision.outcome != "approved":  # rejected, timed_out, or an edit we do not accept
            return out("declined", remedy.amount_cents)
    try:
        await ctx.confirmed(ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents)))
    except EffectFailedError:
        return out("refund_failed", remedy.amount_cents)
    # EffectUnknownError propagates: the run fails and the case waits for an operator.
    return out("refunded", remedy.amount_cents)


@wf.step(after=decide)
async def notify(ctx: Ctx, o: Outcome) -> Outcome:
    ctx.act(send_mail, outcome_mail(o))  # The declared effect outlives the finished case.
    ctx.finish()
    return o


@wf.on_effect_failed(send_mail)
async def resend_later(ctx: Ctx, failed: FailedEffect[Email]) -> None:
    """The mail provider refused (so nothing was sent). Try once more an hour later
    under a fresh idempotency key."""
    if failed.issue == 0:
        await ctx.sleep(timedelta(hours=1), name="resend")
        ctx.act(send_mail, failed.args, supersedes=failed)
