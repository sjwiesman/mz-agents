"""Recording the stays of the rows of case relations.

`stay_changes` names the event each row's stay needs next: a row with no open stay arrives as its next
stay, an open stay whose row is gone leaves, and a stay that left and whose row is back within its
workflow's grace comes back. The writer inserts that event into `stays`, which takes the row out of
`stay_changes`. Writing one event twice is harmless: the views read each stay's newest event.
"""

from __future__ import annotations

import logging

from mz_agents.runtime.db import Pool, logical_now

log = logging.getLogger("mz_agents.runtime")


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
