"""S9. Hold every recalled order, for as long as it is recalled.

One workflow per order, ID ``recall:{order_id}``. The change-feed consumer
reaches it with Signal-With-Start for every insert and delete of the order's
row in ``recalled_orders`` (``cdc_bridge.on_member``), so the consumer does not
need to know whether a workflow is running. The workflow reconciles "held"
with "recalled" until the order is neither.
"""

from __future__ import annotations

from temporalio import activity, workflow
from temporalio.client import Client

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import warehouse
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import SHORT, TASK_QUEUE


@activity.defn
async def hold(order_id: str, idempotency_key: str) -> None:
    await warehouse.hold(order_id, idempotency_key)


@activity.defn
async def release(order_id: str, idempotency_key: str) -> None:
    await warehouse.release(order_id, idempotency_key)


@workflow.defn
class RecallHoldWorkflow:
    def __init__(self) -> None:
        self._customer: str | None = None
        self._recalled: bool | None = None
        self._held = False

    @workflow.run
    async def run(self, order_id: str) -> int:
        await workflow.wait_condition(lambda: self._recalled is not None)
        n = 0
        while self._recalled or self._held:
            if self._recalled == self._held:
                await workflow.wait_condition(lambda: self._recalled != self._held)
                continue
            n += 1
            key = f"{workflow.info().workflow_id}:{workflow.info().run_id}:{n}"
            if self._recalled:
                await workflow.execute_activity(hold, args=[order_id, key], **SHORT)
                await workflow.execute_activity(
                    acts.send_email,
                    args=[self._customer, "Your order is on hold", "A product in your order was recalled."],
                    **SHORT,
                )
            else:
                await workflow.execute_activity(release, args=[order_id, key], **SHORT)
            self._held = not self._held
        return n

    @workflow.signal
    def row_changed(self, customer_id: str | None) -> None:
        """The order's row in ``recalled_orders``: its customer, or None once deleted."""
        self._recalled = customer_id is not None
        self._customer = customer_id or self._customer


async def on_member(client: Client, order_id: str, customer_id: str | None) -> None:
    """Called by the change-feed consumer for each insert (the row's customer)
    and delete (None) on ``recalled_orders``."""
    await client.start_workflow(
        RecallHoldWorkflow.run,
        order_id,
        id=f"recall:{order_id}",
        task_queue=TASK_QUEUE,
        start_signal="row_changed",
        start_signal_args=[customer_id],
    )


ACTIVITIES = [hold, release]
