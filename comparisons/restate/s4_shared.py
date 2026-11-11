"""S4. Shared fraud review per customer, one refund per order and amount.

Both guarantees come from virtual objects. Restate runs at most one exclusive
handler per object key at a time and queues the rest, so the first ticket of a
customer runs the review while the others wait in line and then read the
stored verdict. Refunds go through an object keyed by order_id, which records
the amounts it has already refunded.
"""

from __future__ import annotations

from typing import Literal

import restate
from restate import ObjectContext, TerminalError, WorkflowContext, WorkflowSharedContext

from comparisons.common.services import Ticket, llm
from comparisons.restate.s1_refund import ask_reviewer, issue_refund, load, needs_approval, notify

FRAUD_REVIEW_ABOVE_CENTS = 20_000

# Keyed by customer_id. The verdict lives as long as some ticket of the
# customer that asked for it is still open.
fraud_review = restate.VirtualObject("FraudReview")


@fraud_review.handler()
async def review(ctx: ObjectContext, ticket_id: str) -> str:
    tickets = set(await ctx.get("tickets", type_hint=list) or [])
    tickets.add(ticket_id)
    ctx.set("tickets", sorted(tickets))
    verdict = await ctx.get("verdict", type_hint=str)
    if verdict is None:
        verdict = await ctx.run_typed("fraud review", llm.fraud_review, customer_id=ctx.key())
        ctx.set("verdict", verdict)
    return verdict


@fraud_review.handler()
async def release(ctx: ObjectContext, ticket_id: str) -> None:
    tickets = set(await ctx.get("tickets", type_hint=list) or [])
    tickets.discard(ticket_id)
    if tickets:
        ctx.set("tickets", sorted(tickets))
    else:
        ctx.clear_all()


# Keyed by order_id. The record of refunded amounts outlives the payment
# provider's 24-hour idempotency window.
order_refunds = restate.VirtualObject("OrderRefunds")


@order_refunds.handler()
async def refund_once(ctx: ObjectContext, amount_cents: int) -> bool:
    """Returns True if this call issued the refund, False if an earlier one did."""
    done = await ctx.get("amounts", type_hint=list) or []
    if amount_cents in done:
        return False
    await ctx.run_typed(
        "issue refund",
        issue_refund,
        order_id=ctx.key(),
        amount_cents=amount_cents,
        idempotency_key=f"refund:{ctx.key()}:{amount_cents}",
    )
    ctx.set("amounts", [*done, amount_cents])
    return True


shared_refund = restate.Workflow("SharedRefundWorkflow")


@shared_refund.main()
async def run(ctx: WorkflowContext, ticket: Ticket) -> str:
    # Not try/finally: on suspension the SDK unwinds the coroutine with an
    # internal exception, and a finally block would send release too early.
    try:
        outcome = await handle(ctx, ticket)
    except TerminalError:
        ctx.object_send(release, key=ticket.customer_id, arg=ticket.ticket_id)
        raise
    ctx.object_send(release, key=ticket.customer_id, arg=ticket.ticket_id)
    return outcome


async def handle(
    ctx: WorkflowContext, ticket: Ticket
) -> Literal["replied", "declined", "duplicate", "refunded", "refused"]:
    order, payment = await load(ctx, ticket)
    remedy = await ctx.run_typed("decide remedy", llm.remedy, ticket=ticket, order=order, payment=payment)
    if remedy.kind == "reply_only":
        await notify(
            ctx, ticket.customer_id, "About your request", "We looked into your ticket and replied in the thread."
        )
        return "replied"

    if remedy.amount_cents > FRAUD_REVIEW_ABOVE_CENTS:
        verdict = await ctx.object_call(review, key=ticket.customer_id, arg=ticket.ticket_id)
        if verdict == "high":
            await notify(ctx, ticket.customer_id, "About your refund", "We could not approve a refund for this order.")
            return "declined"

    if await needs_approval(ctx, remedy) and not await ask_reviewer(ctx, ticket, remedy):
        await notify(ctx, ticket.customer_id, "About your refund", "We could not approve a refund for this order.")
        return "declined"

    try:
        issued = await ctx.object_call(refund_once, key=ticket.order_id, arg=remedy.amount_cents)
    except TerminalError:
        await notify(ctx, ticket.customer_id, "About your refund", "The payment provider declined the refund.")
        return "refused"
    if not issued:
        await notify(ctx, ticket.customer_id, "About your refund", "This refund was already issued on another ticket.")
        return "duplicate"
    await notify(ctx, ticket.customer_id, "Refund issued", f"We refunded {remedy.amount_cents / 100:.2f}.")
    return "refunded"


@shared_refund.handler()
async def approve(ctx: WorkflowSharedContext, approved: bool) -> None:
    await ctx.promise("approval", type_hint=bool).resolve(approved)
