"""S2 on Inngest, with database changes as events.

Inngest's Neon integration turns each row change into an event named
`db/<table>.<operation>` with no pipeline the user runs
(https://www.inngest.com/docs/features/events-triggers/neon). The event's data
is assumed here to carry the row as `new`. The source must be a Neon database
with logical replication enabled.

`cancel=` cancels a waiting ticket function when a chargeback opens on its
order. Cancellation takes effect between steps and runs no code in the
function, so three more functions do the rest: one reacts to the cancellation,
one restarts a cancelled ticket when the chargeback clears, and one reverses a
refund already made. They find each other through `tickets`, a table this
application owns.
"""

from __future__ import annotations

import dataclasses
from datetime import timedelta
from typing import Any

import inngest
from comparisons.common.services import Order, PaymentState, Ticket, db, llm, mail, payments
from comparisons.inngest.app import client

SAME_ORDER = "async.data.new.order_id == event.data.order_id"


class tickets:
    """This application's own table: (ticket, order, state, amount_cents), with
    state one of open, cancelled, refunded, closed. Stubs, as in `common/services.py`."""

    @staticmethod
    async def set(ticket: dict[str, Any], state: str, amount_cents: int = 0) -> None: ...

    @staticmethod
    async def cancel_if_open(ticket: dict[str, Any]) -> bool:
        """Sets an open ticket to cancelled. Returns whether it was open."""

    @staticmethod
    async def of_order(order_id: str, state: str) -> list[dict[str, Any]]: ...

    @staticmethod
    async def show_to_reviewers(ticket_id: str, amount_cents: int) -> None: ...

    @staticmethod
    async def hide_from_reviewers(ticket_id: str) -> None: ...


async def refund_unless_chargeback(t: dict[str, Any], amount_cents: int) -> bool:
    state = await db.payment_state(t["order_id"])
    if state is not None and state.open_chargeback:
        return False
    key = f"refund:{t['ticket_id']}"
    await payments.refund(t["order_id"], amount_cents, key)
    await tickets.set(t, "refunded", amount_cents)
    # A chargeback that opened during the call found no refunded ticket to
    # reverse, and its event cancels this run after this step. Read once more.
    state = await db.payment_state(t["order_id"])
    if state is not None and state.open_chargeback:
        await payments.reverse_refund(t["order_id"], amount_cents, f"reverse:{t['ticket_id']}")
        await tickets.set(t, "closed")
    return True


async def remedy(t: dict[str, Any]) -> dict[str, Any]:
    order, payment = await db.order(t["order_id"]), await db.payment_state(t["order_id"])
    assert isinstance(order, Order) and isinstance(payment, PaymentState)
    return dataclasses.asdict(await llm.remedy(Ticket(**t), order, payment))


@client.create_function(
    fn_id="s2c-ticket",
    trigger=inngest.TriggerEvent(event="support/ticket.created"),
    cancel=[
        inngest.Cancel(
            event="db/payment_state.updated",
            if_exp=f"{SAME_ORDER} && async.data.new.open_chargeback == true",
            timeout=timedelta(hours=5),
        )
    ],
    idempotency="event.data.ticket_id + '-' + string(event.data.attempt)",
)
async def handle_ticket(ctx: inngest.Context) -> str:
    t = dict(ctx.event.data)
    step = ctx.step
    await step.run("open", tickets.set, t, "open")
    payment = await step.run("load", db.payment_state, t["order_id"], output_type=PaymentState)
    if payment.open_chargeback:  # Opened before this run existed: no event will cancel it.
        await step.run("cancel", tickets.set, t, "cancelled")
        await step.run("mail", mail.send, t["customer_id"], "About your refund", "A chargeback is in progress.")
        return "chargeback"
    choice = await step.run("remedy", remedy, t)
    if choice["kind"] != "refund":
        await step.run("mail", mail.send, t["customer_id"], "About your request", "We replied in the thread.")
        return "replied"
    amount = int(choice["amount_cents"])
    if amount > await step.run("limit", db.auto_limit_cents):
        await step.run("ask", tickets.show_to_reviewers, t["ticket_id"], amount)
        decision = await step.wait_for_event(
            "decision",
            event="support/refund.decided",
            if_exp="async.data.ticket_id == event.data.ticket_id",
            timeout=timedelta(hours=4),
        )
        await step.run("asked", tickets.hide_from_reviewers, t["ticket_id"])
        if decision is None or not decision.data["approved"]:
            await step.run("close", tickets.set, t, "closed")
            await step.run("mail", mail.send, t["customer_id"], "About your refund", "We could not approve it.")
            return "declined"
    if not await step.run("refund", refund_unless_chargeback, t, amount):
        await step.run("cancel", tickets.set, t, "cancelled")
        await step.run("mail", mail.send, t["customer_id"], "About your refund", "A chargeback is in progress.")
        return "chargeback"
    await step.run("mail", mail.send, t["customer_id"], "Refund issued", f"We refunded {amount / 100:.2f}.")
    return "refunded"


@client.create_function(
    fn_id="s2c-ticket-cancelled",
    trigger=inngest.TriggerEvent(
        event="inngest/function.cancelled", expression="event.data.function_id == 'support-s2c-ticket'"
    ),
)
async def ticket_cancelled(ctx: inngest.Context) -> None:
    """The cancelled run's cleanup: its review request and its reply."""
    t = dict(ctx.event.data["event"]["data"])
    if not await ctx.step.run("cancel", tickets.cancel_if_open, t):
        return  # Cancelled after its refund step. `chargeback_changed` owns the reversal.
    await ctx.step.run("hide", tickets.hide_from_reviewers, t["ticket_id"])
    await ctx.step.run("mail", mail.send, t["customer_id"], "About your refund", "A chargeback is in progress.")


@client.create_function(fn_id="s2c-chargeback-changed", trigger=inngest.TriggerEvent(event="db/payment_state.updated"))
async def chargeback_changed(ctx: inngest.Context) -> None:
    row = ctx.event.data["new"]
    if row["open_chargeback"]:
        for t in await ctx.step.run("refunded", tickets.of_order, row["order_id"], "refunded"):
            key = f"reverse:{t['ticket_id']}"
            await ctx.step.run(f"reverse-{key}", payments.reverse_refund, t["order_id"], t["amount_cents"], key)
            await ctx.step.run(f"close-{key}", tickets.set, t, "closed")
        return
    # Cleared: a cancelled ticket starts over. Its model answer and its
    # reviewer's answer belonged to the cancelled run and are asked again.
    for t in await ctx.step.run("cancelled", tickets.of_order, row["order_id"], "cancelled"):
        retry = {**t, "attempt": t.get("attempt", 0) + 1}
        await ctx.step.send_event(f"retry-{t['ticket_id']}", inngest.Event(name="support/ticket.created", data=retry))


FUNCTIONS = [handle_ticket, ticket_cancelled, chargeback_changed]
