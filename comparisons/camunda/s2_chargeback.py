"""S2. React to a chargeback. The process is `s2_chargeback.bpmn`.

The flag lives in the process as the variable `chargeback_open`. Conditional
events re-evaluate when it changes (https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/):
an interrupting conditional boundary on the approval subprocess withdraws the
user task, a conditional catch ends the hold when the flag clears, and another
starts the reversal after the refund. What sets the variable is the feed: here
a timer-cycle event subprocess that runs `read-chargeback` every 15 seconds,
in S2c a Kafka message (`s2c_chargeback.bpmn`).

Start a case with `s1_refund.start_ticket(client, ticket, PROCESS_ID)`.
"""

from __future__ import annotations

from typing import Any

from camunda_orchestration_sdk import ConnectedJobContext, JobError

from comparisons.camunda.jobs import job
from comparisons.common.services import db, payments

PROCESS_ID = "s2_chargeback"


@job("read-chargeback")
async def read_chargeback(job: ConnectedJobContext) -> dict[str, Any]:
    state = await db.payment_state(job.variables.to_dict()["ticket"]["order_id"])
    return {"chargeback_open": bool(state and state.open_chargeback)}


@job("refund-unless-chargeback")
async def refund_unless_chargeback(job: ConnectedJobContext) -> dict[str, Any]:
    """Read the flag right before paying. The variable is only as fresh as the
    feed, and a conditional boundary cannot guard a job already running (see
    the comment on the task in the BPMN). A chargeback that opens after this
    read is seen by the watch that follows the refund, and reversed."""
    v = job.variables.to_dict()
    order_id = v["ticket"]["order_id"]
    state = await db.payment_state(order_id)
    if state is not None and state.open_chargeback:
        raise JobError("CHARGEBACK_OPEN", "chargeback open", variables={"chargeback_open": True})
    await payments.refund(order_id, v["remedy"]["amount_cents"], v["refund_key"])
    return {"refunded": True}
