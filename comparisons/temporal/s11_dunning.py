"""S11. Dunning: reminders on the policy's days after the due date, a suspension on the last.

One workflow per invoice, ID ``dunning:{invoice_id}``, started by the
change-feed consumer for each insert into ``invoices`` (``on_invoice``). It
subscribes to the invoice's row in ``invoice_payments`` through
``cdc_bridge.py``, which replays a payment that landed before the subscription,
and races each deadline against the payment. After suspending it waits for the
payment, then reinstates the account by hand.

The policy and the due date are read once, when the workflow starts. An edited
schedule or a moved due date does not reach invoices already waiting: that
would need a subscription to each row and a recomputation of the deadline.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import DueInvoice, DunningPolicy, accounts, db
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import SHORT, TASK_QUEUE

DAY = 24 * 60 * 60  # Seconds.


@activity.defn
async def load_policy() -> DunningPolicy:
    return await db.dunning_policy()


@activity.defn
async def suspend(customer_id: str, invoice_id: str, idempotency_key: str) -> None:
    await accounts.suspend(customer_id, invoice_id, idempotency_key)


@activity.defn
async def reinstate(customer_id: str, invoice_id: str, idempotency_key: str) -> None:
    await accounts.reinstate(customer_id, invoice_id, idempotency_key)


@workflow.defn
class DunningWorkflow:
    def __init__(self) -> None:
        self._paid = False

    @workflow.run
    async def run(self, inv: DueInvoice) -> str:
        await workflow.execute_activity("subscribe", args=["invoice_payments", inv.invoice_id], **SHORT)
        policy = await workflow.execute_activity(load_policy, **SHORT)
        subject, body = f"Invoice {inv.invoice_id} is overdue", f"Please pay {inv.amount_cents / 100:.2f}."
        for days in policy.reminder_days:
            if await self._paid_before(inv.due_at + days * DAY):
                return "paid"
            await workflow.execute_activity(acts.send_email, args=[inv.customer_id, subject, body], **SHORT)
        if await self._paid_before(inv.due_at + policy.suspend_after_days * DAY):
            return "paid"
        key = f"{workflow.info().workflow_id}:{workflow.info().run_id}"
        await workflow.execute_activity(suspend, args=[inv.customer_id, inv.invoice_id, f"suspend:{key}"], **SHORT)
        await workflow.wait_condition(lambda: self._paid)  # Suspended until the payment arrives.
        await workflow.execute_activity(reinstate, args=[inv.customer_id, inv.invoice_id, f"reinstate:{key}"], **SHORT)
        return "reinstated"

    async def _paid_before(self, deadline: float) -> bool:
        left = deadline - workflow.now().timestamp()
        if self._paid or left <= 0:
            return self._paid
        try:
            await workflow.wait_condition(lambda: self._paid, timeout=timedelta(seconds=left))
        except TimeoutError:
            return False
        return True

    @workflow.signal
    def row_changed(self, paid_at: Any) -> None:
        """The invoice's row in ``invoice_payments``, forwarded by ``cdc_bridge.RowWatch``."""
        self._paid = paid_at is not None


async def on_invoice(client: Client, inv: DueInvoice) -> None:
    """Called by the change-feed consumer for each insert into ``invoices``. A
    redelivered event attaches to the running workflow, and one that arrives
    after the workflow finished is rejected, so an invoice is never dunned twice."""
    await client.start_workflow(
        DunningWorkflow.run,
        inv,
        id=f"dunning:{inv.invoice_id}",
        task_queue=TASK_QUEUE,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
    )


ACTIVITIES = [load_policy, suspend, reinstate]
