"""S3. Reship, then wait for delivery or apologize after 7 days.

The carrier integration writes ``shipments.status`` and cannot call Temporal,
so the wait is a poll. It uses the server-side retry pattern: the activity
raises while the parcel is not delivered and the retry policy reschedules it
every ``POLL_INTERVAL``. Retries are not written to workflow history, so a case
that waits the full 7 days costs one activity in history plus about 670 small
activity tasks and DB reads, and no worker memory between polls. The
schedule-to-close timeout is the 7-day deadline.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, TimeoutError

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import carrier, db
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import SHORT

DELIVERY_DEADLINE = timedelta(days=7)
POLL_INTERVAL = timedelta(minutes=15)


@activity.defn
async def reship(order_id: str, idempotency_key: str) -> str:
    return await carrier.reship(order_id, idempotency_key)


@activity.defn
async def check_delivered(tracking_no: str) -> None:
    """Return when the shipment is delivered, raise otherwise so the retry
    policy polls again."""
    if await db.shipment_status(tracking_no) != "delivered":
        raise ApplicationError("not delivered yet", type="NotDelivered")


@workflow.defn
class ReshipWorkflow:
    @workflow.run
    async def run(self, order_id: str, customer_id: str) -> bool:
        tracking_no = await workflow.execute_activity(
            reship, args=[order_id, f"reship:{workflow.info().workflow_id}"], **SHORT
        )
        try:
            await workflow.execute_activity(
                check_delivered,
                tracking_no,
                schedule_to_close_timeout=DELIVERY_DEADLINE,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(
                    initial_interval=POLL_INTERVAL,
                    backoff_coefficient=1.0,
                    maximum_interval=POLL_INTERVAL,
                ),
            )
            delivered = True
        except ActivityError as err:
            # The deadline can surface two ways: as a schedule-to-close timeout,
            # or as the last NotDelivered failure when the next retry would
            # start past the deadline.
            cause = err.cause
            timed_out = isinstance(cause, TimeoutError) or (
                isinstance(cause, ApplicationError) and cause.type == "NotDelivered"
            )
            if not timed_out:
                raise
            delivered = False

        if delivered:
            subject, body = "How did we do?", f"Your replacement ({tracking_no}) arrived. Tell us how it went."
        else:
            subject, body = (
                "Sorry for the delay",
                f"Your replacement ({tracking_no}) has not arrived yet. We are on it.",
            )
        await workflow.execute_activity(acts.send_email, args=[customer_id, subject, body], **SHORT)
        return delivered


ACTIVITIES = [reship, check_delivered]
