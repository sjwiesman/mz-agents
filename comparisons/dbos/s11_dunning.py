"""S11. Dunning: reminders on the policy's days after the due date, a suspension on the last.

`TRIGGER_SQL` is DDL on billing's `invoices` and the payments system's
`invoice_payments`, in the database that holds the DBOS system tables. An
insert into `invoices` enqueues one workflow with `dbos.enqueue_workflow`, in
the inserting transaction. An insert into `invoice_payments` sends that
workflow the message `paid` with `dbos.send_message`
(https://docs.dbos.dev/explanations/system-tables). Both run inside the other
teams' transactions, so the workflow exists before any later payment, and a
payment is queued for it even while it is still enqueued. `send_message` raises
for a destination that does not exist, which would abort the payments team's
write, so the trigger messages only a pending workflow: a payment for an
invoice that is not being dunned sends nothing.

The workflow races each deadline against the message. After suspending it waits
for the payment, then reinstates the account by hand. The policy and the due
date are read once, when the workflow starts: an edited schedule or a moved due
date does not reach invoices already waiting.
"""

from __future__ import annotations

import time

from dbos import DBOS

from comparisons.common.services import DunningPolicy, accounts, db
from comparisons.dbos.s1_refund import send_mail

DAY_S = 24 * 60 * 60
YEAR_S = 365 * DAY_S
QUEUE = "dunning"

TRIGGER_SQL = """
CREATE FUNCTION invoice_created() RETURNS trigger AS $$
BEGIN
    PERFORM dbos.enqueue_workflow(
        's11.dun', 'dunning',
        ARRAY[to_json(NEW.invoice_id), to_json(NEW.customer_id), to_json(NEW.amount_cents),
              to_json(extract(epoch FROM NEW.due_at))],
        workflow_id => 's11-' || NEW.invoice_id
    );
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER invoice_created AFTER INSERT ON invoices
FOR EACH ROW EXECUTE FUNCTION invoice_created();

CREATE FUNCTION invoice_paid() RETURNS trigger AS $$
BEGIN
    PERFORM dbos.send_message(w.workflow_uuid, 'true'::json, 'paid', 'paid-' || w.workflow_uuid)
    FROM dbos.workflow_status w
    WHERE w.workflow_uuid = 's11-' || NEW.invoice_id AND w.status IN ('PENDING', 'ENQUEUED');
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER invoice_paid AFTER INSERT ON invoice_payments
FOR EACH ROW EXECUTE FUNCTION invoice_paid();
"""


@DBOS.step(name="s11.now")
async def now() -> float:
    return time.time()


@DBOS.step(name="s11.load_policy", retries_allowed=True)
async def load_policy() -> DunningPolicy:
    return await db.dunning_policy()


@DBOS.step(name="s11.suspend", retries_allowed=True, max_attempts=10)
async def suspend(customer_id: str, invoice_id: str, key: str) -> None:
    await accounts.suspend(customer_id, invoice_id, key)


@DBOS.step(name="s11.reinstate", retries_allowed=True, max_attempts=10)
async def reinstate(customer_id: str, invoice_id: str, key: str) -> None:
    await accounts.reinstate(customer_id, invoice_id, key)


async def paid_before(deadline: float) -> bool:
    """Waits until `deadline` for the payment. True if it came first."""
    return bool(await DBOS.recv_async("paid", timeout_seconds=max(0.0, deadline - await now())))


@DBOS.workflow(name="s11.dun")
async def dun(invoice_id: str, customer_id: str, amount_cents: int, due_at: float) -> str:
    policy = await load_policy()
    for days in policy.reminder_days:
        if await paid_before(due_at + days * DAY_S):
            return "paid"
        await send_mail(customer_id, f"Invoice {invoice_id} is overdue", f"Please pay {amount_cents / 100:.2f}.")
    if await paid_before(due_at + policy.suspend_after_days * DAY_S):
        return "paid"
    wf = DBOS.workflow_id
    await suspend(customer_id, invoice_id, f"suspend-{wf}")
    while not await DBOS.recv_async("paid", timeout_seconds=YEAR_S):  # Suspended until the payment arrives.
        pass
    await reinstate(customer_id, invoice_id, f"reinstate-{wf}")
    return "reinstated"
