"""Recording what time decides: the stays of the rows of case relations, and commit times.

`stay_changes` names the event each row's stay needs next: a row with no open stay arrives as its next
stay, an open stay whose row is gone leaves, a stay that left departs once its workflow's grace has
passed, and one whose row is back before that comes back. The writer inserts that event into `stays`,
which takes the row out of `stay_changes`. Writing one event twice is harmless: the views read each
stay's newest event.

`commit_due` names the effects to commit: an effect past the gate that a standing run now declares with
`ctx.commit`, and a maintained effect whose commit time passed. The writer records each in `commitments`.
The views that decide read these tables, not the clock, so maintenance can write through them.
"""

from __future__ import annotations

import logging

from mz_workflows.runtime.db import Pool, logical_now
from mz_workflows.runtime.effects import COMMITMENT_SQL, KeyLocks, commitment

log = logging.getLogger("mz_workflows.runtime")


class StayWriter:
    """Writes one `stay_changes` row `(workflow, row_key, n, event)` into `stays`."""

    def __init__(self, pool: Pool) -> None:
        self.pool = pool

    async def handle(self, row: tuple) -> None:
        workflow, row_key, n, event = row
        async with self.pool.connection() as conn:
            at = await logical_now(conn)
            await conn.execute(
                "INSERT INTO stays (workflow, row_key, n, event, at) VALUES (%s, %s, %s, %s, %s::text::mz_timestamp)",
                [workflow, row_key, n, event, str(at)],
            )
        log.debug("%s/%s stay %d: %s", workflow, row_key, n, event)


class CommitWriter:
    """Writes one `commit_due` row `(effect_id, action, key, obligation, issue)` into `commitments`.
    Under the lock of the effect's key it reads `commit_due` again and writes only if the row is still
    there, so a commitment and the first `attempting` row of an undo or update of the effect never both
    stand."""

    def __init__(self, pool: Pool, keys: KeyLocks) -> None:
        self.pool = pool
        self.keys = keys

    async def handle(self, row: tuple) -> None:
        effect_id, action, key, obligation, issue = row
        async with self.keys.hold((action, key)), self.pool.connection() as conn:
            cur = await conn.execute("SELECT 1 FROM commit_due WHERE effect_id = %s", [effect_id])
            if await cur.fetchone() is None:
                return
            at = await logical_now(conn)
            await conn.execute(COMMITMENT_SQL, [*commitment(effect_id, obligation, issue), str(at)])
        log.debug("effect %s committed", effect_id)
