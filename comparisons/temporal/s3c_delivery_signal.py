"""S3 with change data capture allowed: the delivery arrives as a signal.

The workflow subscribes to the shipment's row through `cdc_bridge.py` and
waits for `row_changed("delivered")` or seven days. The watch replays the
row's latest value to a new subscriber, so a delivery recorded before the
subscription is seen.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import SHORT
    from comparisons.temporal.s3_delivery_wait import reship

DELIVERY_DEADLINE = timedelta(days=7)


@workflow.defn
class ReshipSignalWorkflow:
    def __init__(self) -> None:
        self._status: str | None = None

    @workflow.run
    async def run(self, order_id: str, customer_id: str) -> bool:
        tracking_no = await workflow.execute_activity(
            reship, args=[order_id, f"reship:{workflow.info().workflow_id}"], **SHORT
        )
        await workflow.execute_activity("subscribe", args=["shipments", tracking_no], **SHORT)
        try:
            await workflow.wait_condition(lambda: self._status == "delivered", timeout=DELIVERY_DEADLINE)
            delivered = True
        except TimeoutError:
            delivered = False
        if delivered:
            subject, body = "How did we do?", f"Your replacement ({tracking_no}) arrived. Tell us how it went."
        else:
            subject, body = "Sorry for the delay", f"Your replacement ({tracking_no}) is late. We are on it."
        await workflow.execute_activity(acts.send_email, args=[customer_id, subject, body], **SHORT)
        return delivered

    @workflow.signal
    def row_changed(self, status: str) -> None:
        self._status = status
