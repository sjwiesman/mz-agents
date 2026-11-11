"""S4. Shared fraud review per customer and one refund per (order, amount).

Both are expressed with DBOS's own deduplication. The fraud review is enqueued
with a per-customer deduplication ID, so every ticket that asks while it runs
gets a handle to the same workflow. The refund is a child workflow whose ID is
derived from (order, amount), so a second ticket attaches to the first refund
instead of starting another.
"""

from __future__ import annotations

from typing import Literal

from dbos import DBOS, SetEnqueueOptions, SetWorkflowID

from comparisons.common.services import PermanentFailure, Ticket, llm
from comparisons.dbos.s1_refund import (
    APPROVAL_TOPIC,
    auto_limit,
    decide_remedy,
    issue_refund,
    load_order,
    request_approval,
    send_mail,
)

FRAUD_REVIEW_ABOVE_CENTS = 200_00
# DBOS knows nothing of "open tickets". A finished review keeps its
# deduplication slot for this long so tickets opened shortly after share it.
FRAUD_VERDICT_TTL_S = 24 * 60 * 60
FRAUD_WAIT_S = 60 * 60


def workflow_id(ticket_id: str) -> str:
    return f"s4-ticket-{ticket_id}"


@DBOS.step(name="s4.review_customer", retries_allowed=True, max_attempts=5)
async def review_customer(customer_id: str) -> Literal["low", "high"]:
    return await llm.fraud_review(customer_id)


@DBOS.workflow(name="s4.fraud_review")
async def fraud_review(customer_id: str) -> str:
    verdict = await review_customer(customer_id)
    await DBOS.set_event_async("verdict", verdict)
    # Stay PENDING so the deduplication ID stays held. It is released when the
    # workflow completes, and the next enqueue would start a fresh review.
    await DBOS.sleep_async(FRAUD_VERDICT_TTL_S)
    return verdict


async def shared_fraud_verdict(customer_id: str) -> str:
    with SetEnqueueOptions(deduplication_id=f"fraud-{customer_id}", duplication_policy="return-existing"):
        handle = await DBOS.enqueue_workflow_async("fraud_reviews", fraud_review, customer_id)
    verdict = await DBOS.get_event_async(handle.get_workflow_id(), "verdict", timeout_seconds=FRAUD_WAIT_S)
    return verdict or "high"


@DBOS.workflow(name="s4.refund_once")
async def refund_once(order_id: str, amount_cents: int) -> None:
    await issue_refund(order_id, amount_cents, f"refund-{order_id}-{amount_cents}")


async def shared_refund(order_id: str, amount_cents: int) -> None:
    # Missing guarantee: the workflow ID is permanent, while payments forgets
    # keys after 24 hours. A legitimate second refund of the same amount on
    # the same order needs a different ID, which this scheme cannot express.
    with SetWorkflowID(f"refund-{order_id}-{amount_cents}"):
        handle = await DBOS.enqueue_workflow_async("refunds", refund_once, order_id, amount_cents)
    await handle.get_result()


@DBOS.workflow(name="s4.handle_ticket")
async def handle_ticket(ticket: Ticket) -> str:
    order, payment = await load_order(ticket.order_id)
    remedy = await decide_remedy(ticket, order, payment)

    if remedy.kind == "reply_only":
        outcome = "We looked into your order and have replied to your ticket."
    elif remedy.amount_cents > FRAUD_REVIEW_ABOVE_CENTS and await shared_fraud_verdict(ticket.customer_id) == "high":
        outcome = "Your request needs a manual review. An agent will contact you."
    elif remedy.amount_cents > await auto_limit() and not await request_approval(ticket, remedy):
        outcome = "We could not approve a refund for this order."
    else:
        try:
            await shared_refund(ticket.order_id, remedy.amount_cents)
            outcome = f"We refunded {remedy.amount_cents / 100:.2f}."
        except PermanentFailure:
            outcome = "Our payment provider declined the refund. An agent will contact you."

    await send_mail(ticket.customer_id, f"Ticket {ticket.ticket_id}", outcome)
    return outcome


async def submit_ticket(ticket: Ticket) -> str:
    with SetWorkflowID(workflow_id(ticket.ticket_id)):
        handle = await DBOS.start_workflow_async(handle_ticket, ticket)
    return handle.get_workflow_id()


async def decide(ticket_id: str, approved: bool) -> None:
    await DBOS.send_async(
        workflow_id(ticket_id),
        {"approved": approved},
        APPROVAL_TOPIC,
        idempotency_key=f"decision-{ticket_id}",
        send_to_forks=True,
    )
