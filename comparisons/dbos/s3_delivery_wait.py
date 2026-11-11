"""S3. Wait for a shipment to be delivered.

The carrier integration writes `shipments` and cannot call us. Each waiting
workflow blocks in one durable `recv` with a seven-day timeout, which costs no
checkpoints while it waits. A scheduled poller reads the status of every
waiting tracking number and sends the workflow a message once it is delivered.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from dbos import DBOS, SetWorkflowID

from comparisons.common.services import carrier, db
from comparisons.dbos.s1_refund import send_mail

DELIVERED_TOPIC = "delivered"
DELIVERY_TIMEOUT_S = 7 * 24 * 60 * 60


@DBOS.step(name="s3.reship", retries_allowed=True, max_attempts=10)
async def reship(order_id: str, key: str) -> str:
    return await carrier.reship(order_id, key)


@DBOS.workflow(name="s3.reship_and_follow_up")
async def reship_and_follow_up(ticket_id: str, order_id: str, customer_id: str) -> bool:
    tracking_no = await reship(order_id, f"reship-{ticket_id}")
    wf = DBOS.workflow_id
    assert wf is not None
    # Registers the wait with the poller.
    await DBOS.update_workflow_attributes_async(
        wf, {"watch_delivery": True, "tracking_no": tracking_no}, merge=True
    )
    delivered = await DBOS.recv_async(DELIVERED_TOPIC, timeout_seconds=DELIVERY_TIMEOUT_S)
    if delivered:
        await send_mail(customer_id, "How did we do?", "Your replacement arrived. Tell us how we did.")
    else:
        await send_mail(customer_id, "Sorry for the delay", "Your replacement has not arrived yet. We are on it.")
    return bool(delivered)


async def start_reship(ticket_id: str, order_id: str, customer_id: str) -> str:
    with SetWorkflowID(f"reship-{ticket_id}"):
        handle = await DBOS.start_workflow_async(reship_and_follow_up, ticket_id, order_id, customer_id)
    return handle.get_workflow_id()


@DBOS.step(name="s3.read_deliveries", retries_allowed=True)
async def read_deliveries(watched: list[tuple[str, str]]) -> list[str]:
    statuses = await asyncio.gather(*(db.shipment_status(t) for _, t in watched))
    return [wf for (wf, _), status in zip(watched, statuses, strict=True) if status == "delivered"]


# Missing guarantee: no push from the table, so detection is a poll. Each
# waiting case costs one point read per tick and nothing else.
@DBOS.workflow(name="s3.poll_deliveries")
async def poll_deliveries(scheduled_at: datetime, context: Any) -> None:
    rows = await DBOS.list_workflows_async(
        name="s3.reship_and_follow_up",
        status="PENDING",
        attributes={"watch_delivery": True},
        load_input=False,
        load_output=False,
    )
    watched = [(r.workflow_id, r.attributes["tracking_no"]) for r in rows if r.attributes]
    for wf in await read_deliveries(watched):
        # One key per workflow, so later ticks cannot deliver a second message.
        await DBOS.send_async(wf, True, DELIVERED_TOPIC, idempotency_key=f"delivered-{wf}")
