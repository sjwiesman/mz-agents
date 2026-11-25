"""Job handlers shared by several scenarios, and the registry `worker.py` serves.

In Camunda the process is the BPMN file. Python only does the work behind each
service task: a job worker activates jobs of one type, runs the handler, and
completes the job with the variables it returns. A job runs at least once. If a
worker dies after the effect and before the completion reaches the broker, the
job times out and another worker runs it again, so every effect here is a read
or takes an idempotency key that the BPMN computes.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import asdict
from typing import Any

from camunda_orchestration_sdk import ConnectedJobContext, JobError

from comparisons.common.services import Order, PaymentState, PermanentFailure, Ticket, db, llm, mail, payments

Handler = Callable[[ConnectedJobContext], Awaitable[dict[str, Any] | None]]

# job type -> (handler, job timeout in ms). `worker.py` opens one job worker per entry.
HANDLERS: dict[str, tuple[Handler, int]] = {}


def job(job_type: str, timeout_ms: int = 30_000) -> Callable[[Handler], Handler]:
    def register(fn: Handler) -> Handler:
        HANDLERS[job_type] = (fn, timeout_ms)
        return fn

    return register


def ticket_of(v: dict[str, Any]) -> Ticket:
    return Ticket(**v["ticket"])


@job("load-order")
async def load_order(job: ConnectedJobContext) -> dict[str, Any]:
    order_id = ticket_of(job.variables.to_dict()).order_id
    order, payment = await db.order(order_id), await db.payment_state(order_id)
    if order is None or payment is None:
        # A BPMN error with no catching boundary raises an incident, which an
        # operator resolves in Operate. Retrying a missing row would not help.
        raise JobError("ORDER_NOT_FOUND", f"order {order_id} not found")
    return {"order": asdict(order), "payment": asdict(payment)}


@job("decide-remedy", timeout_ms=120_000)
async def decide_remedy(job: ConnectedJobContext) -> dict[str, Any]:
    """The model is not deterministic. Its answer is stored as the variable
    `remedy` when the job completes, and nothing in the process asks it again."""
    v = job.variables.to_dict()
    remedy = await llm.remedy(ticket_of(v), Order(**v["order"]), PaymentState(**v["payment"]))
    return {"remedy": asdict(remedy)}


@job("load-auto-limit")
async def load_auto_limit(job: ConnectedJobContext) -> dict[str, Any]:
    return {"auto_limit_cents": await db.auto_limit_cents()}


@job("issue-refund")
async def issue_refund(job: ConnectedJobContext) -> dict[str, Any]:
    """`refund_key` is an input mapping in the BPMN, so the key is stable
    across retries and visible in the model."""
    v = job.variables.to_dict()
    try:
        await payments.refund(v["ticket"]["order_id"], v["remedy"]["amount_cents"], v["refund_key"])
    except PermanentFailure as err:
        raise JobError("REFUND_REFUSED", str(err)) from err
    return {"refunded": True}


@job("reverse-refund")
async def reverse_refund(job: ConnectedJobContext) -> dict[str, Any]:
    v = job.variables.to_dict()
    await payments.reverse_refund(v["ticket"]["order_id"], v["remedy"]["amount_cents"], v["reverse_key"])
    return {"reversed": True}


@job("send-email")
async def send_email(job: ConnectedJobContext) -> None:
    """`to`, `subject` and `body` are input mappings on the task. At least once:
    mail.send takes no key, and a job that times out after sending is
    activated again (a timeout does not use up a retry)."""
    v = job.variables.to_dict()
    await mail.send(v["to"], v["subject"], v["body"])
