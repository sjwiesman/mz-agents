"""S2 with change data capture allowed: Restate's Kafka ingress.

A Debezium topic of `payment_state`, keyed by order ID, is subscribed to
`PaymentStateFeed/changed` (https://docs.restate.dev/services/invocation/kafka).
Restate delivers a key's records to the Virtual Object of that key in partition
order, one at a time. The feed object keeps the row's latest flag and the
tickets watching it, and forwards each change to the per-ticket watch object of
S2, whose polling handler is gone. A ticket that starts watching is compared
with the feed's latest value, so a change between the workflow's read and the
subscription is not lost.

Registered once by an operator:

    curl localhost:9070/subscriptions --json '{"source": "kafka://cdc/pg.public.payment_state",
        "sink": "service://PaymentStateFeed/changed"}'
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Literal

import restate
from restate import ObjectContext, RestateDurableFuture, TerminalError, WorkflowContext, WorkflowSharedContext

from comparisons.common.services import Remedy, Ticket, db, llm, payments
from comparisons.restate.s1_refund import (
    APPROVAL_TIMEOUT,
    REVIEW_QUEUE,
    ReviewItem,
    add,
    issue_refund,
    load,
    needs_approval,
    notify,
    withdraw,
)

CHARGEBACK_WINDOW = timedelta(days=120)


@dataclass
class WatchStart:
    order_id: str
    baseline_open: bool


@dataclass
class ChargebackChange:
    seq: int
    open: bool


@dataclass
class RefundRecord:
    order_id: str
    amount_cents: int
    idempotency_key: str


# Keyed by order_id, fed by Kafka. Single-writer state: the latest flag and the
# tickets watching the order.
payment_feed = restate.VirtualObject("PaymentStateFeed")


@payment_feed.handler()
async def changed(ctx: ObjectContext, event: dict) -> None:
    """One Debezium change event. A redelivered or repeated value is forwarded
    again, and the watch ignores a value it already has."""
    is_open = bool(event["after"]["open_chargeback"])
    ctx.set("open", is_open)
    for ticket_id in await ctx.get("tickets", type_hint=list[str]) or []:
        ctx.object_send(observe, key=ticket_id, arg=is_open)


@payment_feed.handler()
async def subscribe(ctx: ObjectContext, ticket_id: str) -> None:
    tickets = await ctx.get("tickets", type_hint=list[str]) or []
    ctx.set("tickets", [*tickets, ticket_id])
    latest = await ctx.get("open", type_hint=bool)
    if latest is not None:
        ctx.object_send(observe, key=ticket_id, arg=latest)


@payment_feed.handler()
async def unsubscribe(ctx: ObjectContext, ticket_id: str) -> None:
    ctx.set("tickets", [t for t in await ctx.get("tickets", type_hint=list[str]) or [] if t != ticket_id])


# Keyed by ticket_id. Single-writer state: the last observed flag, the
# notification sequence number, and the refund once it is issued.
chargeback_watch = restate.VirtualObject("ChargebackWatchFed")


@chargeback_watch.handler()
async def start(ctx: ObjectContext, req: WatchStart) -> None:
    if await ctx.get("order_id", type_hint=str) is not None:
        return
    ctx.set("order_id", req.order_id)
    ctx.set("open", req.baseline_open)
    ctx.set("seq", 1)
    ctx.object_send(subscribe, key=req.order_id, arg=ctx.key())


@chargeback_watch.handler()
async def observe(ctx: ObjectContext, is_open: bool) -> None:
    if await ctx.get("order_id", type_hint=str) is None or is_open == await ctx.get("open", type_hint=bool):
        return
    ctx.set("open", is_open)
    if await on_change(ctx, is_open):
        return
    refund = await ctx.get("refund", type_hint=RefundRecord)
    if refund is not None and await ctx.time() > await ctx.get("watch_until", type_hint=float):
        ctx.object_send(unsubscribe, key=refund.order_id, arg=ctx.key())
        ctx.clear_all()


async def on_change(ctx: ObjectContext, is_open: bool) -> bool:
    """Tell the workflow, or reverse the refund. Returns True when watching is over."""
    refund = await ctx.get("refund", type_hint=RefundRecord)
    if refund is None:
        seq = await ctx.get("seq", type_hint=int)
        ctx.set("seq", seq + 1)
        ctx.workflow_send(chargeback_changed, key=ctx.key(), arg=ChargebackChange(seq, is_open))
        return False
    if not is_open:
        return False
    ctx.object_send(unsubscribe, key=refund.order_id, arg=ctx.key())
    await ctx.run_typed(
        "reverse refund",
        payments.reverse_refund,
        order_id=refund.order_id,
        amount_cents=refund.amount_cents,
        idempotency_key=f"reverse:{refund.idempotency_key}",
    )
    ctx.clear_all()
    return True


@chargeback_watch.handler()
async def refunded(ctx: ObjectContext, refund: RefundRecord) -> None:
    ctx.set("refund", refund)
    ctx.set("watch_until", await ctx.time() + CHARGEBACK_WINDOW.total_seconds())
    if await ctx.get("open", type_hint=bool):
        await on_change(ctx, True)


@chargeback_watch.handler()
async def stop(ctx: ObjectContext) -> None:
    order_id = await ctx.get("order_id", type_hint=str)
    if order_id is not None:
        ctx.object_send(unsubscribe, key=order_id, arg=ctx.key())
    ctx.clear_all()


chargeback_refund = restate.Workflow("ChargebackRefundFedWorkflow")


@chargeback_refund.handler()
async def chargeback_changed(ctx: WorkflowSharedContext, change: ChargebackChange) -> None:
    await ctx.promise(f"chargeback-{change.seq}", type_hint=bool).resolve(change.open)


@chargeback_refund.handler()
async def approve(ctx: WorkflowSharedContext, approved: bool) -> None:
    await ctx.promise("approval", type_hint=bool).resolve(approved)


async def clear_to_refund(
    ctx: WorkflowContext, ticket: Ticket, remedy: Remedy, cb_open: bool
) -> Literal["go", "declined", "chargeback"]:
    """Wait until the refund is approved and no chargeback is open, within one
    four-hour window. The review request is visible only while no chargeback is open."""
    approval: bool | None = None if await needs_approval(ctx, remedy) else True
    decision = ctx.promise("approval", type_hint=bool).value()
    deadline = ctx.sleep(APPROVAL_TIMEOUT)
    seq = 1
    change: RestateDurableFuture[bool] = ctx.promise(f"chargeback-{seq}", type_hint=bool).value()
    posted = False
    item = ReviewItem(ticket.ticket_id, ticket.order_id, ticket.customer_id, remedy.amount_cents)

    while approval is not False:
        if not cb_open and approval:
            # The feed may lag, so read the table once more
            # right before committing to the refund.
            fresh = await ctx.run_typed("recheck payment state", db.payment_state, order_id=ticket.order_id)
            if not (fresh and fresh.open_chargeback):
                break
            cb_open = True
        if not cb_open and approval is None and not posted:
            ctx.object_send(add, key=REVIEW_QUEUE, arg=item)
            posted = True
        elif cb_open and posted:
            ctx.object_send(withdraw, key=REVIEW_QUEUE, arg=ticket.ticket_id)
            posted = False

        waits = {"change": change, "deadline": deadline}
        if approval is None:
            waits["decision"] = decision
        match await restate.select(**waits):
            case ["change", is_open]:
                cb_open = bool(is_open)
                seq += 1
                change = ctx.promise(f"chargeback-{seq}", type_hint=bool).value()
            case ["decision", approved]:
                approval = bool(approved)
            case ["deadline", _]:
                break

    if posted:
        ctx.object_send(withdraw, key=REVIEW_QUEUE, arg=ticket.ticket_id)
    if approval is not True:
        return "declined"
    return "chargeback" if cb_open else "go"


@chargeback_refund.main()
async def run(ctx: WorkflowContext, ticket: Ticket) -> str:
    order, payment = await load(ctx, ticket)
    remedy = await ctx.run_typed("decide remedy", llm.remedy, ticket=ticket, order=order, payment=payment)
    if remedy.kind == "reply_only":
        await notify(
            ctx, ticket.customer_id, "About your request", "We looked into your ticket and replied in the thread."
        )
        return "replied"

    ctx.object_send(start, key=ticket.ticket_id, arg=WatchStart(ticket.order_id, payment.open_chargeback))
    outcome = await clear_to_refund(ctx, ticket, remedy, payment.open_chargeback)
    if outcome == "chargeback":
        ctx.object_send(stop, key=ticket.ticket_id, arg=None)
        await notify(
            ctx,
            ticket.customer_id,
            "About your refund",
            "A chargeback is in progress for this order, so we have not refunded it.",
        )
        return "chargeback"
    if outcome == "declined":
        ctx.object_send(stop, key=ticket.ticket_id, arg=None)
        await notify(ctx, ticket.customer_id, "About your refund", "We could not approve a refund for this order.")
        return "declined"

    key = f"refund:{ticket.ticket_id}"
    try:
        await ctx.run_typed(
            "issue refund",
            issue_refund,
            order_id=ticket.order_id,
            amount_cents=remedy.amount_cents,
            idempotency_key=key,
        )
    except TerminalError:
        ctx.object_send(stop, key=ticket.ticket_id, arg=None)
        await notify(ctx, ticket.customer_id, "About your refund", "The payment provider declined the refund.")
        return "refused"

    # From here the watcher owns the chargeback check and the reversal.
    ctx.object_send(refunded, key=ticket.ticket_id, arg=RefundRecord(ticket.order_id, remedy.amount_cents, key))
    await notify(ctx, ticket.customer_id, "Refund issued", f"We refunded {remedy.amount_cents / 100:.2f}.")
    return "refunded"
