"""S3 with change data capture allowed: a trigger on `shipments`.

`TRIGGER_SQL` is DDL on the carrier integration's table. It sends a message to
the workflow that registered the tracking number as a workflow attribute. The
workflow registers, then reads the status once, because a delivery committed
before the registration sends nothing.

A delivery whose transaction reads the registrations before the workflow
registers, and commits after the workflow's read, reaches neither. The wait
then ends at the deadline, so the workflow reads the status once more there.
"""

from __future__ import annotations

from dbos import DBOS, SetWorkflowID

from comparisons.common.services import db
from comparisons.dbos.s1_refund import send_mail
from comparisons.dbos.s3_delivery_wait import DELIVERED_TOPIC, reship

DELIVERY_TIMEOUT_S = 7 * 24 * 60 * 60

TRIGGER_SQL = """
CREATE FUNCTION notify_delivered() RETURNS trigger AS $$
BEGIN
    PERFORM dbos.send_message(w.workflow_uuid, 'true'::json, 'delivered', 'delivered-' || w.workflow_uuid)
    FROM dbos.workflow_status w
    WHERE w.attributes @> json_build_object('tracking_no', NEW.tracking_no)::jsonb AND w.status = 'PENDING';
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER shipment_delivered AFTER INSERT OR UPDATE OF status ON shipments
FOR EACH ROW WHEN (NEW.status = 'delivered') EXECUTE FUNCTION notify_delivered();
"""


@DBOS.step(name="s3c.delivered", retries_allowed=True)
async def delivered(tracking_no: str) -> bool:
    return await db.shipment_status(tracking_no) == "delivered"


@DBOS.workflow(name="s3c.reship_and_follow_up")
async def reship_and_follow_up(ticket_id: str, order_id: str, customer_id: str) -> bool:
    tracking_no = await reship(order_id, f"reship-{ticket_id}")
    wf = DBOS.workflow_id
    assert wf is not None
    await DBOS.update_workflow_attributes_async(wf, {"tracking_no": tracking_no}, merge=True)
    arrived = await delivered(tracking_no)
    if not arrived:
        arrived = bool(await DBOS.recv_async(DELIVERED_TOPIC, timeout_seconds=DELIVERY_TIMEOUT_S))
    if not arrived:
        arrived = await delivered(tracking_no)
    if arrived:
        await send_mail(customer_id, "How did we do?", "Your replacement arrived. Tell us how we did.")
    else:
        await send_mail(customer_id, "Sorry for the delay", "Your replacement has not arrived yet. We are on it.")
    return arrived


async def start_reship(ticket_id: str, order_id: str, customer_id: str) -> str:
    with SetWorkflowID(f"s3c-reship-{ticket_id}"):
        handle = await DBOS.start_workflow_async(reship_and_follow_up, ticket_id, order_id, customer_id)
    return handle.get_workflow_id()
