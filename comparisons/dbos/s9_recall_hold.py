"""S9. Hold every recalled order, for as long as it is recalled.

`TRIGGER_SQL` is DDL on the quality team's `recalled_orders`, in the database
that holds the DBOS system tables. An insert enqueues one workflow with
`dbos.enqueue_workflow`, in the inserting transaction. A delete sends that
workflow a message with `dbos.send_message`
(https://docs.dbos.dev/explanations/system-tables). The workflow ID carries the
inserting transaction, so an order recalled again gets a new workflow.
"""

from __future__ import annotations

from dbos import DBOS

from comparisons.common.services import warehouse
from comparisons.dbos.s1_refund import send_mail

RECALL_WINDOW_S = 365 * 24 * 60 * 60
QUEUE = "recalls"

TRIGGER_SQL = """
CREATE FUNCTION recall_changed() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM dbos.enqueue_workflow(
            's9.hold_order', 'recalls', ARRAY[to_json(NEW.order_id), to_json(NEW.customer_id)],
            workflow_id => 's9-' || NEW.order_id || '-' || txid_current()
        );
        RETURN NEW;
    END IF;
    PERFORM dbos.send_message(w.workflow_uuid, 'true'::json, 'lifted', 'lifted-' || w.workflow_uuid)
    FROM dbos.workflow_status w
    WHERE w.workflow_uuid LIKE 's9-' || OLD.order_id || '-%' AND w.status IN ('PENDING', 'ENQUEUED');
    RETURN OLD;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER recall_changed AFTER INSERT OR DELETE ON recalled_orders
FOR EACH ROW EXECUTE FUNCTION recall_changed();
"""


@DBOS.step(name="s9.hold", retries_allowed=True, max_attempts=10)
async def hold(order_id: str, key: str) -> None:
    await warehouse.hold(order_id, key)


@DBOS.step(name="s9.release", retries_allowed=True, max_attempts=10)
async def release(order_id: str, key: str) -> None:
    await warehouse.release(order_id, key)


@DBOS.workflow(name="s9.hold_order")
async def hold_order(order_id: str, customer_id: str) -> bool:
    wf = DBOS.workflow_id
    await hold(order_id, f"hold-{wf}")
    await send_mail(customer_id, "Your order is on hold", "A product in your order was recalled.")
    lifted = await DBOS.recv_async("lifted", timeout_seconds=RECALL_WINDOW_S)
    if lifted:
        await release(order_id, f"release-{wf}")
    return bool(lifted)
