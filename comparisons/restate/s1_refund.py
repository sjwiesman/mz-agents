"""S1. Refund with approval.

One workflow per ticket, keyed by ticket_id, so submitting the same ticket twice
attaches to the running workflow instead of starting a second one. The reviewer
decision arrives through a durable promise resolved by the `approve` handler.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import timedelta

import restate
from restate import (
    ObjectContext,
    ObjectSharedContext,
    TerminalError,
    WorkflowContext,
    WorkflowSharedContext,
)

from comparisons.common.services import (
    Order,
    PaymentState,
    PermanentFailure,
    Remedy,
    Ticket,
    db,
    llm,
    mail,
    payments,
)

APPROVAL_TIMEOUT = timedelta(hours=4)


@dataclass
class ReviewItem:
    ticket_id: str
    order_id: str
    customer_id: str
    amount_cents: int


# The reviewers' inbox. One object instance per queue name, so adds and
# withdrawals are serialized and the UI reads a consistent list.
review_inbox = restate.VirtualObject("ReviewInbox")


@review_inbox.handler()
async def add(ctx: ObjectContext, item: ReviewItem) -> None:
    items = await ctx.get("items", type_hint=dict) or {}
    items[item.ticket_id] = asdict(item)
    ctx.set("items", items)


@review_inbox.handler()
async def withdraw(ctx: ObjectContext, ticket_id: str) -> None:
    items = await ctx.get("items", type_hint=dict) or {}
    if items.pop(ticket_id, None) is not None:
        ctx.set("items", items)


@review_inbox.handler(kind="shared")
async def pending(ctx: ObjectSharedContext) -> list[dict]:
    items = await ctx.get("items", type_hint=dict) or {}
    return list(items.values())


REVIEW_QUEUE = "refunds"


async def issue_refund(order_id: str, amount_cents: int, idempotency_key: str) -> None:
    """Retried until it succeeds, except for a refusal, which is terminal."""
    try:
        await payments.refund(order_id, amount_cents, idempotency_key)
    except PermanentFailure as e:
        raise TerminalError(f"refund refused: {e}") from e


async def load(ctx: WorkflowContext, ticket: Ticket) -> tuple[Order, PaymentState]:
    order = await ctx.run_typed("load order", db.order, order_id=ticket.order_id)
    payment = await ctx.run_typed("load payment state", db.payment_state, order_id=ticket.order_id)
    if order is None or payment is None:
        raise TerminalError(f"unknown order {ticket.order_id}", status_code=404)
    return order, payment


async def needs_approval(ctx: WorkflowContext, remedy: Remedy) -> bool:
    if remedy.kind != "refund":
        return False
    limit = await ctx.run_typed("load auto limit", db.auto_limit_cents)
    return remedy.amount_cents > limit


async def ask_reviewer(ctx: WorkflowContext, ticket: Ticket, remedy: Remedy) -> bool:
    """Post the request, wait up to four hours, and treat silence as a decline."""
    item = ReviewItem(ticket.ticket_id, ticket.order_id, ticket.customer_id, remedy.amount_cents)
    ctx.object_send(add, key=REVIEW_QUEUE, arg=item)
    match await restate.select(
        decision=ctx.promise("approval", type_hint=bool).value(),
        timeout=ctx.sleep(APPROVAL_TIMEOUT),
    ):
        case ["decision", approved]:
            result = bool(approved)
        case _:
            result = False
    ctx.object_send(withdraw, key=REVIEW_QUEUE, arg=ticket.ticket_id)
    return result


async def notify(ctx: WorkflowContext, customer_id: str, subject: str, body: str) -> None:
    # mail.send is not idempotent. The journal stops a replay from resending,
    # but a crash after the provider accepted the mail and before Restate
    # recorded the result resends it once. No framework can close that gap
    # without an idempotent mail API.
    await ctx.run_typed("email customer", mail.send, to_customer_id=customer_id, subject=subject, body=body)


refund_workflow = restate.Workflow("RefundWorkflow")


@refund_workflow.main()
async def run(ctx: WorkflowContext, ticket: Ticket) -> str:
    order, payment = await load(ctx, ticket)
    remedy = await ctx.run_typed("decide remedy", llm.remedy, ticket=ticket, order=order, payment=payment)

    if remedy.kind == "reply_only":
        await notify(
            ctx, ticket.customer_id, "About your request", "We looked into your ticket and replied in the thread."
        )
        return "replied"

    approved = not await needs_approval(ctx, remedy) or await ask_reviewer(ctx, ticket, remedy)
    if not approved:
        await notify(ctx, ticket.customer_id, "About your refund", "We could not approve a refund for this order.")
        return "declined"

    try:
        await ctx.run_typed(
            "issue refund",
            issue_refund,
            order_id=ticket.order_id,
            amount_cents=remedy.amount_cents,
            idempotency_key=f"refund:{ticket.ticket_id}",
        )
    except TerminalError:
        await notify(ctx, ticket.customer_id, "About your refund", "The payment provider declined the refund.")
        return "refused"

    await notify(ctx, ticket.customer_id, "Refund issued", f"We refunded {remedy.amount_cents / 100:.2f}.")
    return "refunded"


@refund_workflow.handler()
async def approve(ctx: WorkflowSharedContext, approved: bool) -> None:
    """Called by the reviewer UI. A decision after the timeout is recorded and ignored."""
    await ctx.promise("approval", type_hint=bool).resolve(approved)
