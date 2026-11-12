"""S10. Expedited shipping for as long as the customer is gold.

One workflow per customer. `TRIGGER_SQL`, DDL on the loyalty team's
`customers`, sends each change of `tier` to it. The workflow applies the
changes in the order they were sent, one grant or revoke per change of
standing.
"""

from __future__ import annotations

import time

from dbos import DBOS, SetWorkflowID

from comparisons.common.services import db, perks

MEMBERSHIP_S = 365 * 24 * 60 * 60

TRIGGER_SQL = """
CREATE FUNCTION tier_changed() RETURNS trigger AS $$
BEGIN
    PERFORM dbos.send_message(w.workflow_uuid, to_json(NEW.tier), 'tier')
    FROM dbos.workflow_status w
    WHERE w.workflow_uuid = 's10-' || NEW.customer_id AND w.status IN ('PENDING', 'ENQUEUED');
    RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER tier_changed AFTER UPDATE OF tier ON customers
FOR EACH ROW WHEN (OLD.tier IS DISTINCT FROM NEW.tier) EXECUTE FUNCTION tier_changed();
"""


@DBOS.step(name="s10.now")
async def now() -> float:
    return time.time()


@DBOS.step(name="s10.load_tier", retries_allowed=True)
async def load_tier(customer_id: str) -> str | None:
    return await db.customer_tier(customer_id)


@DBOS.step(name="s10.grant", retries_allowed=True, max_attempts=10)
async def grant(customer_id: str, key: str) -> None:
    await perks.grant(customer_id, key)


@DBOS.step(name="s10.revoke", retries_allowed=True, max_attempts=10)
async def revoke(customer_id: str, key: str) -> None:
    await perks.revoke(customer_id, key)


@DBOS.workflow(name="s10.track")
async def track(customer_id: str) -> bool:
    deadline = await now() + MEMBERSHIP_S
    tier, granted, n = await load_tier(customer_id), False, 0
    while True:
        if (tier == "gold") != granted:
            n += 1
            await (revoke if granted else grant)(customer_id, f"{DBOS.workflow_id}-{n}")
            granted = not granted
        tier = await DBOS.recv_async("tier", timeout_seconds=deadline - await now())
        if tier is None:
            return granted


async def start(customer_id: str) -> None:
    with SetWorkflowID(f"s10-{customer_id}"):
        await DBOS.start_workflow_async(track, customer_id)
