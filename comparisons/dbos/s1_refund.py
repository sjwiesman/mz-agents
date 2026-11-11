"""S1. Refund with approval."""

from __future__ import annotations

from dbos import DBOS, SetWorkflowID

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

APPROVAL_TOPIC = "approval"
APPROVAL_TIMEOUT_S = 4 * 60 * 60


def workflow_id(ticket_id: str) -> str:
    return f"s1-ticket-{ticket_id}"


def refund_key(ticket_id: str) -> str:
    # Keyed by ticket, not by workflow ID, so a forked workflow reuses it.
    return f"refund-{ticket_id}"


def transient(e: BaseException) -> bool:
    return not isinstance(e, PermanentFailure)


@DBOS.step(name="s1.load_order", retries_allowed=True)
async def load_order(order_id: str) -> tuple[Order, PaymentState]:
    order = await db.order(order_id)
    payment = await db.payment_state(order_id)
    assert order is not None and payment is not None, order_id
    return order, payment


@DBOS.step(name="s1.auto_limit", retries_allowed=True)
async def auto_limit() -> int:
    return await db.auto_limit_cents()


@DBOS.step(name="s1.decide_remedy", retries_allowed=True, max_attempts=5)
async def decide_remedy(ticket: Ticket, order: Order, payment: PaymentState) -> Remedy:
    return await llm.remedy(ticket, order, payment)


@DBOS.step(name="s1.issue_refund", retries_allowed=True, max_attempts=10, should_retry=transient)
async def issue_refund(order_id: str, amount_cents: int, key: str) -> None:
    await payments.refund(order_id, amount_cents, key)


# Not retried: mail.send is not idempotent. DBOS checkpoints after the step
# returns, so a crash between the send and the checkpoint sends twice. No
# framework can close that window for a non-idempotent API.
@DBOS.step(name="s1.send_mail")
async def send_mail(customer_id: str, subject: str, body: str) -> None:
    await mail.send(customer_id, subject, body)


async def request_approval(ticket: Ticket, remedy: Remedy) -> bool:
    """Publish the request to the reviewer inbox and wait for a decision.

    The inbox is a query over workflow attributes, so no extra table is needed.
    A missing decision after four hours counts as declined.
    """
    wf = DBOS.workflow_id
    assert wf is not None
    await DBOS.update_workflow_attributes_async(
        wf,
        {"awaiting_approval": True, "order_id": ticket.order_id, "amount_cents": remedy.amount_cents},
        merge=True,
    )
    decision = await DBOS.recv_async(APPROVAL_TOPIC, timeout_seconds=APPROVAL_TIMEOUT_S)
    await DBOS.update_workflow_attributes_async(wf, {"awaiting_approval": False}, merge=True)
    return bool(decision and decision["approved"])


@DBOS.workflow(name="s1.handle_ticket")
async def handle_ticket(ticket: Ticket) -> str:
    order, payment = await load_order(ticket.order_id)
    remedy = await decide_remedy(ticket, order, payment)

    if remedy.kind == "reply_only":
        outcome = "We looked into your order and have replied to your ticket."
    elif remedy.amount_cents > await auto_limit() and not await request_approval(ticket, remedy):
        outcome = "We could not approve a refund for this order."
    else:
        try:
            await issue_refund(ticket.order_id, remedy.amount_cents, refund_key(ticket.ticket_id))
            outcome = f"We refunded {remedy.amount_cents / 100:.2f}."
        except PermanentFailure:
            outcome = "Our payment provider declined the refund. An agent will contact you."

    await send_mail(ticket.customer_id, f"Ticket {ticket.ticket_id}", outcome)
    return outcome


async def submit_ticket(ticket: Ticket) -> str:
    """Start the workflow. A redelivered ticket attaches to the existing run."""
    with SetWorkflowID(workflow_id(ticket.ticket_id)):
        handle = await DBOS.start_workflow_async(handle_ticket, ticket)
    return handle.get_workflow_id()


async def pending_approvals() -> list[dict]:
    """What the reviewer UI shows."""
    rows = await DBOS.list_workflows_async(
        name="s1.handle_ticket",
        status="PENDING",
        attributes={"awaiting_approval": True},
        load_input=False,
        load_output=False,
    )
    return [{"workflow_id": r.workflow_id, **(r.attributes or {})} for r in rows]


async def decide(ticket_id: str, approved: bool) -> None:
    """Called by the reviewer UI. `send_to_forks` reaches a workflow that was
    forked onto a new application version (see NOTES.md)."""
    await DBOS.send_async(
        workflow_id(ticket_id),
        {"approved": approved},
        APPROVAL_TOPIC,
        idempotency_key=f"decision-{ticket_id}",
        send_to_forks=True,
    )
