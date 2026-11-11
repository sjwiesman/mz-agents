"""S2. Refund with approval that reacts to chargebacks.

The payments team writes `payment_state.open_chargeback` and cannot call us.
DBOS has no way to observe a table it does not own, so a scheduled poller
workflow reads `payment_state` for every watched ticket and sends the ticket
workflow a message when the value differs from what the ticket last saw.
Latency is the poll interval (15 s in app.py) plus LISTEN/NOTIFY delivery of
the message, which is milliseconds.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime
from typing import Any

from dbos import DBOS, SetWorkflowAttributes, SetWorkflowID

from comparisons.common.services import PermanentFailure, Ticket, db, payments
from comparisons.dbos.s1_refund import (
    APPROVAL_TIMEOUT_S,
    auto_limit,
    decide_remedy,
    load_order,
    refund_key,
    send_mail,
    transient,
)

TOPIC = "ticket"
# How long after a refund a chargeback still needs a reversal.
CHARGEBACK_WINDOW_S = 120 * 24 * 60 * 60


def workflow_id(ticket_id: str) -> str:
    return f"s2-ticket-{ticket_id}"


@DBOS.step(name="s2.now")
async def now() -> float:
    return time.time()


@DBOS.step(name="s2.refund_unless_chargeback", retries_allowed=True, max_attempts=10, should_retry=transient)
async def refund_unless_chargeback(order_id: str, amount_cents: int, key: str) -> bool:
    """Returns False without refunding if a chargeback is open.

    A chargeback opened between the read and the refund is not lost: the
    workflow watches after refunding and reverses it.
    """
    state = await db.payment_state(order_id)
    if state is not None and state.open_chargeback:
        return False
    await payments.refund(order_id, amount_cents, key)
    return True


@DBOS.step(name="s2.chargeback_open", retries_allowed=True)
async def chargeback_open(order_id: str) -> bool:
    state = await db.payment_state(order_id)
    return bool(state and state.open_chargeback)


@DBOS.step(name="s2.reverse_refund", retries_allowed=True, max_attempts=10)
async def reverse_refund(order_id: str, amount_cents: int, key: str) -> None:
    await payments.reverse_refund(order_id, amount_cents, key)


async def _show(awaiting_approval: bool, chargeback: bool) -> None:
    wf = DBOS.workflow_id
    assert wf is not None
    await DBOS.update_workflow_attributes_async(
        wf, {"awaiting_approval": awaiting_approval, "chargeback": chargeback}, merge=True
    )


async def _wait_for_approval(chargeback: bool) -> tuple[bool, bool]:
    """Wait up to four hours. Returns (approved, chargeback open at the end).

    While a chargeback is open the request is hidden from reviewers and any
    decision is ignored. If it closes, the request reappears.
    """
    deadline = await now() + APPROVAL_TIMEOUT_S
    await _show(awaiting_approval=not chargeback, chargeback=chargeback)
    approved = False
    while (remaining := deadline - await now()) > 0:
        msg = await DBOS.recv_async(TOPIC, timeout_seconds=remaining)
        if msg is None:
            break
        if msg["kind"] == "chargeback":
            chargeback = msg["open"]
            await _show(awaiting_approval=not chargeback, chargeback=chargeback)
        elif not chargeback:
            approved = msg["approved"]
            break
    await _show(awaiting_approval=False, chargeback=chargeback)
    return approved, chargeback


async def _watch_after_refund(ticket: Ticket, amount_cents: int) -> None:
    deadline = await now() + CHARGEBACK_WINDOW_S
    while (remaining := deadline - await now()) > 0:
        msg = await DBOS.recv_async(TOPIC, timeout_seconds=remaining)
        if msg is None:
            return
        # Messages queue up while the workflow is busy, so an "open" may be
        # stale. Re-read before reversing.
        if msg["kind"] == "chargeback" and msg["open"] and await chargeback_open(ticket.order_id):
            await reverse_refund(ticket.order_id, amount_cents, f"reverse-{ticket.ticket_id}")
            await send_mail(
                ticket.customer_id,
                f"Ticket {ticket.ticket_id}",
                "A chargeback was opened, so we reversed our refund to avoid paying twice.",
            )
            return


@DBOS.workflow(name="s2.handle_ticket")
async def handle_ticket(ticket: Ticket) -> str:
    order, payment = await load_order(ticket.order_id)
    chargeback = payment.open_chargeback
    remedy = await decide_remedy(ticket, order, payment)
    if remedy.kind == "reply_only":
        outcome = "We looked into your order and have replied to your ticket."
        await send_mail(ticket.customer_id, f"Ticket {ticket.ticket_id}", outcome)
        return outcome

    approved = True
    if remedy.amount_cents > await auto_limit():
        approved, chargeback = await _wait_for_approval(chargeback)

    refunded = False
    if approved:
        # The step re-reads payment_state, so a chargeback seen earlier that
        # has since closed does not block the refund.
        try:
            key = refund_key(ticket.ticket_id)
            refunded = await refund_unless_chargeback(ticket.order_id, remedy.amount_cents, key)
            chargeback = not refunded
        except PermanentFailure:
            chargeback = False

    if chargeback:
        outcome = "A chargeback is in progress for this order, so we cannot refund it."
    elif refunded:
        outcome = f"We refunded {remedy.amount_cents / 100:.2f}."
    elif approved:
        outcome = "Our payment provider declined the refund. An agent will contact you."
    else:
        outcome = "We could not approve a refund for this order."
    await send_mail(ticket.customer_id, f"Ticket {ticket.ticket_id}", outcome)

    if refunded:
        await _watch_after_refund(ticket, remedy.amount_cents)
    return outcome


async def submit_ticket(ticket: Ticket) -> str:
    # Attributes make the ticket visible to the poller from its first step.
    attrs = {"watch_chargeback": True, "order_id": ticket.order_id, "chargeback": False}
    with SetWorkflowID(workflow_id(ticket.ticket_id)), SetWorkflowAttributes(attrs):
        handle = await DBOS.start_workflow_async(handle_ticket, ticket)
    return handle.get_workflow_id()


async def decide(ticket_id: str, approved: bool) -> None:
    await DBOS.send_async(
        workflow_id(ticket_id),
        {"kind": "approval", "approved": approved},
        TOPIC,
        idempotency_key=f"decision-{ticket_id}",
        send_to_forks=True,
    )


@DBOS.step(name="s2.read_chargebacks", retries_allowed=True)
async def read_chargebacks(watched: list[tuple[str, str, bool]]) -> list[tuple[str, bool]]:
    """Returns (workflow_id, open) for each ticket whose state changed."""
    states = await asyncio.gather(*(db.payment_state(order_id) for _, order_id, _ in watched))
    return [
        (wf, bool(s and s.open_chargeback))
        for (wf, _, seen), s in zip(watched, states, strict=True)
        if bool(s and s.open_chargeback) != seen
    ]


# Missing guarantee: the payments system cannot push the change, so this is a
# poll. One point read per watched ticket per tick, and a short-lived poller
# workflow per tick whose rows need a retention policy.
@DBOS.workflow(name="s2.poll_chargebacks")
async def poll_chargebacks(scheduled_at: datetime, context: Any) -> None:
    rows = await DBOS.list_workflows_async(
        name="s2.handle_ticket",
        status="PENDING",
        attributes={"watch_chargeback": True},
        load_input=False,
        load_output=False,
    )
    watched = [(r.workflow_id, r.attributes["order_id"], r.attributes["chargeback"]) for r in rows if r.attributes]
    for wf, is_open in await read_chargebacks(watched):
        await DBOS.send_async(
            wf,
            {"kind": "chargeback", "open": is_open},
            TOPIC,
            idempotency_key=f"chargeback-{wf}-{scheduled_at.isoformat()}",
        )
