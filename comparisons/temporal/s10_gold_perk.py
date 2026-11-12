"""S10. Expedited shipping for as long as the customer is gold.

One workflow per customer, ID ``perk:{customer_id}``, subscribed to the
customer's row through ``cdc_bridge.py``. It reconciles "granted" with "gold"
for the membership year. Each grant and revoke is an activity with its own
idempotency key.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import activity, workflow

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import db, perks
    from comparisons.temporal.activities import SHORT

MEMBERSHIP = timedelta(days=365)
MAX_CHANGES = 500  # Continue as new before history grows without bound.


@activity.defn
async def load_tier(customer_id: str) -> str | None:
    return await db.customer_tier(customer_id)


@activity.defn
async def grant(customer_id: str, idempotency_key: str) -> None:
    await perks.grant(customer_id, idempotency_key)


@activity.defn
async def revoke(customer_id: str, idempotency_key: str) -> None:
    await perks.revoke(customer_id, idempotency_key)


@workflow.defn
class GoldPerkWorkflow:
    def __init__(self) -> None:
        self._tier: str | None = None
        self._granted = False

    @workflow.run
    async def run(self, customer_id: str, granted: bool = False, days_left: float = MEMBERSHIP.days) -> bool:
        self._granted, started = granted, workflow.now()
        self._tier = await workflow.execute_activity(load_tier, customer_id, **SHORT)
        await workflow.execute_activity("subscribe", args=["customers", customer_id], **SHORT)
        for n in range(MAX_CHANGES):
            left = timedelta(days=days_left) - (workflow.now() - started)
            try:
                await workflow.wait_condition(lambda: (self._tier == "gold") != self._granted, timeout=left)
            except TimeoutError:
                return self._granted
            key = f"{workflow.info().workflow_id}:{workflow.info().run_id}:{n}"
            await workflow.execute_activity(revoke if self._granted else grant, args=[customer_id, key], **SHORT)
            self._granted = not self._granted
        left = timedelta(days=days_left) - (workflow.now() - started)
        workflow.continue_as_new(args=[customer_id, self._granted, left / timedelta(days=1)])

    @workflow.signal
    def row_changed(self, tier: str) -> None:
        self._tier = tier


ACTIVITIES = [load_tier, grant, revoke]
