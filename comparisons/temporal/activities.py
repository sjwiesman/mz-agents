"""Activities shared by several scenarios.

Every side effect and every read of the outside world lives in an activity, so
workflow code stays deterministic. Activities run at least once: the server
retries them after a worker crash, so each one is either a read or is made
idempotent by the key its caller passes.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import activity
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

from comparisons.common.services import (
    Order,
    PaymentState,
    Remedy,
    Ticket,
    db,
    llm,
    mail,
    payments,
)

TASK_QUEUE = "support"

# PermanentFailure from a service stub surfaces with this type name. Listing it
# as non-retryable turns "the provider refused" into an immediate ActivityError
# instead of a retry loop.
DEFAULT_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    non_retryable_error_types=["PermanentFailure", "NotFound"],
)

# Options most workflow code passes to execute_activity.
SHORT = dict(start_to_close_timeout=timedelta(seconds=30), retry_policy=DEFAULT_RETRY)
MODEL = dict(start_to_close_timeout=timedelta(minutes=2), retry_policy=DEFAULT_RETRY)


@activity.defn
async def load_order(order_id: str) -> Order:
    order = await db.order(order_id)
    if order is None:
        raise ApplicationError(f"order {order_id} not found", type="NotFound", non_retryable=True)
    return order


@activity.defn
async def load_payment_state(order_id: str) -> PaymentState:
    state = await db.payment_state(order_id)
    if state is None:
        raise ApplicationError(f"payment state for {order_id} not found", type="NotFound", non_retryable=True)
    return state


@activity.defn
async def load_auto_limit_cents() -> int:
    return await db.auto_limit_cents()


@activity.defn
async def decide_remedy(ticket: Ticket, order: Order, payment: PaymentState) -> Remedy:
    """The model is not deterministic, so its answer must be recorded once in
    history and never recomputed on replay. Running it as an activity does that."""
    return await llm.remedy(ticket, order, payment)


@activity.defn
async def issue_refund(order_id: str, amount_cents: int, idempotency_key: str) -> None:
    await payments.refund(order_id, amount_cents, idempotency_key)


@activity.defn
async def reverse_refund(order_id: str, amount_cents: int, idempotency_key: str) -> None:
    await payments.reverse_refund(order_id, amount_cents, idempotency_key)


@activity.defn
async def send_email(to_customer_id: str, subject: str, body: str) -> None:
    """At least once, not exactly once. If the worker dies after mail.send
    returns but before the completion reaches the server, the retry sends a
    second email. mail.send takes no idempotency key, so Temporal cannot close
    that window."""
    await mail.send(to_customer_id, subject, body)


ALL = [
    load_order,
    load_payment_state,
    load_auto_limit_cents,
    decide_remedy,
    issue_refund,
    reverse_refund,
    send_email,
]
