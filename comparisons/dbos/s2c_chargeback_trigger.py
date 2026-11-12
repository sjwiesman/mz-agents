"""S2 with change data capture allowed: a trigger on `payment_state`.

DBOS ships `dbos.send_message` as a PL/pgSQL function for triggers
(https://docs.dbos.dev/explanations/system-tables). `TRIGGER_SQL` is DDL on the
payments team's table, in the database that holds the DBOS system tables. It
sends each change of `open_chargeback` to every pending ticket workflow of the
order, in the transaction that made the change. The workflow is S2's
`handle_ticket`, unchanged. The poller of S2 is not used.

The trigger finds workflows by ID, so the ID carries the order.
"""

from __future__ import annotations

from dbos import DBOS, SetWorkflowID

from comparisons.common.services import Ticket
from comparisons.dbos.s2_chargeback import TOPIC, handle_ticket

TRIGGER_SQL = """
CREATE FUNCTION notify_chargeback() RETURNS trigger AS $$
BEGIN
    PERFORM dbos.send_message(
        w.workflow_uuid,
        json_build_object('kind', 'chargeback', 'open', NEW.open_chargeback),
        'ticket',
        'chargeback-' || w.workflow_uuid || '-' || txid_current() || '-' || NEW.open_chargeback
    )
    FROM dbos.workflow_status w
    WHERE w.workflow_uuid LIKE 's2c-' || NEW.order_id || '-%' AND w.status IN ('PENDING', 'ENQUEUED');
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER chargeback_changed AFTER UPDATE OF open_chargeback ON payment_state
FOR EACH ROW WHEN (OLD.open_chargeback IS DISTINCT FROM NEW.open_chargeback)
EXECUTE FUNCTION notify_chargeback();
"""


def workflow_id(ticket: Ticket) -> str:
    return f"s2c-{ticket.order_id}-{ticket.ticket_id}"


async def submit_ticket(ticket: Ticket) -> str:
    with SetWorkflowID(workflow_id(ticket)):
        handle = await DBOS.start_workflow_async(handle_ticket, ticket)
    return handle.get_workflow_id()


async def decide(ticket: Ticket, approved: bool) -> None:
    await DBOS.send_async(
        workflow_id(ticket),
        {"kind": "approval", "approved": approved},
        TOPIC,
        idempotency_key=f"decision-{ticket.ticket_id}",
    )
