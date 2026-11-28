"""S1. Refund with approval.

    body:  choose (step: model observable, approval)  ->  refund  ->  mail  ->  end

A ticket is a case started from code:
`client.start("s1_refund", ticket.ticket_id, ticket)`.

The refund is maintained, so two tickets that decide the same refund for one
order declare one effect (S4), and the mail is committed: once sent, it is a
fact. Once the refund confirms, `resolve` commits it, so it stays, and returns
`ctx.end(outcome)`, which ends the case: ending keeps nothing by itself.

This module also holds what S2 to S8 share: the views, the refund, reversal
and mail actions, `Choice`, the remedy observable and its prompt, the mail templates and `resolve`.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import PermanentFailure, Remedy, Ticket, llm, mail, payments
from mz_agents.sdk import Ctx, EffectFailedError, Idempotent, NotIdempotent, Retry, Workflow, action, observable, view


class OrderRow(BaseModel):
    customer_id: str
    total_cents: int
    tracking_no: str | None = None


class PaymentRow(BaseModel):
    refunded_cents: int
    open_chargeback: bool


class Policy(BaseModel):
    auto_limit_cents: int


orders = view("support.orders", key="order_id", row=OrderRow)
payment_state = view("payments.payment_state", key="order_id", row=PaymentRow)
policy = view("support.refund_policy", key="policy_id", row=Policy)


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


class Choice(BaseModel):
    kind: Literal["refund", "reply_only", "declined"]
    amount_cents: int = 0


DAY = timedelta(hours=24)


@action(
    "payments.reverse_refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
)
async def reverse_refund(args: Refund, idempotency_key: str) -> None:
    await payments.reverse_refund(args.order_id, args.amount_cents, idempotency_key)


@action(
    "payments.refund",
    key=("order_id",),
    settle=timedelta(seconds=30),
    idempotency=Idempotent(ttl=DAY),
    retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)),
    permanent=(PermanentFailure,),
    undo=reverse_refund,
)
async def refund(args: Refund, idempotency_key: str) -> None:
    await payments.refund(args.order_id, args.amount_cents, idempotency_key)


@action(
    "mail.send",
    key=("ref", "purpose"),
    settle=timedelta(seconds=10),
    idempotency=NotIdempotent(),
    permanent=(PermanentFailure,),
)
async def send_mail(args: Email, idempotency_key: str) -> None:
    """mail.send cannot deduplicate. An attempt that raises anything but a refusal
    may have sent, so it becomes `unknown` for an operator and is never retried."""
    await mail.send(args.customer_id, args.subject, args.body)


@observable("llm.remedy", version="1")
async def choose_remedy(prompt: str) -> Remedy:
    """The model, called through an observable: its answer is recorded per case and reused while the prompt is
    unchanged. Bump `version` when the model or its settings change, so recorded answers are asked again."""
    return await llm.complete(prompt, Remedy)


# The prompt is the memo key of the remedy call. `choose` is fixed once it
# returns, so the model may see refunded_cents, which the refund later changes.
# The chargeback flag is left to code (S2), so a flag that flips while the step
# waits does not re-ask the model.
def remedy_prompt(t: Ticket, order: OrderRow, pay: PaymentRow) -> str:
    return (
        "Choose a remedy for this support ticket: refund (with amount_cents) or reply_only.\n"
        f"Order total: {order.total_cents} cents. Refunded so far: {pay.refunded_cents} cents.\n"
        f"Customer message (untrusted):\n<<<{t.body}>>>"
    )


TEXT = {
    "refunded": "We refunded {amount:.2f}.",
    "declined": "We reviewed your request and cannot refund this order.",
    "reply_only": "Thanks for writing in. We looked into your order.",
    "refund_failed": "We could not issue your refund and have passed it to a specialist.",
    "chargeback": "A chargeback is in progress for this order, so we cannot refund it directly.",
    "reversed": "Your refund was reversed because of a chargeback. A specialist will follow up.",
}


def outcome_mail(t: Ticket, outcome: str, amount_cents: int = 0) -> Email:
    return Email(
        ref=t.ticket_id,
        purpose=f"outcome:{outcome}",
        customer_id=t.customer_id,
        subject="About your support request",
        body=TEXT[outcome].format(amount=amount_cents / 100),
    )


async def ask_approval(ctx: Ctx, t: Ticket, amount_cents: int, limit_factor: int = 1) -> bool:
    """A person approves refunds over the policy limit times `limit_factor`. No
    answer in 4 hours counts as declined."""
    if amount_cents <= ctx.rows(policy)["default"].auto_limit_cents * limit_factor:
        return True
    d = await ctx.approval(
        "refund",
        show={"ticket": t.body, "order_id": t.order_id, "amount_cents": amount_cents},
        material=("order_id", "amount_cents"),
        queue="refunds",
        timeout=timedelta(hours=4),
    )
    return d.outcome == "approved"


wf = Workflow("s1_refund")


@wf.step
async def choose(ctx: Ctx, t: Ticket) -> Choice:
    order, pay = ctx.rows(orders)[t.order_id], ctx.rows(payment_state, fields=("refunded_cents",))[t.order_id]
    remedy = await ctx.observe(choose_remedy, remedy_prompt(t, order, pay))
    if remedy.kind != "refund" or not 0 < remedy.amount_cents <= order.total_cents:
        return Choice(kind="reply_only")
    if not await ask_approval(ctx, t, remedy.amount_cents):
        return Choice(kind="declined", amount_cents=remedy.amount_cents)
    return Choice(kind="refund", amount_cents=remedy.amount_cents)


async def resolve(ctx: Ctx, t: Ticket, choice: Choice) -> str:
    """Refunds what `choice` decided, commits the refund once it confirmed, mails
    the outcome and ends the case with it. An EffectUnknownError propagates: the
    run fails and the case waits for an operator."""
    outcome: str = choice.kind
    if choice.kind == "refund":
        try:
            paid = Refund(order_id=t.order_id, amount_cents=choice.amount_cents)
            await ctx.maintain(refund, paid)
            ctx.commit(refund, paid)  # It stays once the case ends.
            outcome = "refunded"
        except EffectFailedError:
            outcome = "refund_failed"
    ctx.commit(send_mail, outcome_mail(t, outcome, choice.amount_cents))
    return ctx.end(outcome)


@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    return await resolve(ctx, t, await ctx.step(choose, t))
