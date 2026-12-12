"""Publishing events: the runtime is the only writer of `event_positions`.

`unpublished_events` names the streams (workflow, case_id, name) with an event in `event_inbox` and no
position. The publisher gives each such event the next positions of its stream and stamps them with the
logical time of the write, in one `INSERT ... SELECT`. Materialize runs such a statement atomically, so
publishers on several runtimes never give two events one position or one event two, and a stream's
positions have no gaps and only grow at its end. A body reads an event once it is published, never
before.

Within one publication, one sender's events keep their order (it sends them in `seq` order, on a clock
that does not go back), and senders are interleaved by when they sent.
"""

from __future__ import annotations

import logging

from mz_workflows.runtime.db import Pool, logical_now

log = logging.getLogger("mz_workflows.runtime")

PUBLISH_SQL = """
INSERT INTO event_positions (workflow, case_id, name, producer, seq, n, at)
SELECT u.workflow, u.case_id, u.name, u.producer, u.seq,
       coalesce((SELECT max(p.n) FROM event_positions p
                 WHERE p.workflow = %(workflow)s AND p.case_id = %(case_id)s AND p.name = %(name)s), 0)
         + row_number() OVER (ORDER BY u.sent, u.producer, u.seq),
       %(at)s::text::mz_timestamp
FROM (SELECT i.workflow, i.case_id, i.name, i.producer, i.seq, min(i.at::text::bigint) AS sent
      FROM event_inbox i
      WHERE i.workflow = %(workflow)s AND i.case_id = %(case_id)s AND i.name = %(name)s
        AND NOT EXISTS (SELECT FROM event_positions p WHERE p.producer = i.producer AND p.seq = i.seq)
      GROUP BY i.workflow, i.case_id, i.name, i.producer, i.seq) u
"""


class EventPublisher:
    """Publishes the unpublished events of one stream, given as an `unpublished_events` row
    `(workflow, case_id, name)`."""

    def __init__(self, pool: Pool) -> None:
        self.pool = pool

    async def handle(self, row: tuple) -> None:
        workflow, case_id, name = row
        async with self.pool.connection() as conn:
            at = str(await logical_now(conn))
            cur = await conn.execute(PUBLISH_SQL, {"workflow": workflow, "case_id": case_id, "name": name, "at": at})
        log.debug("%s/%s %s: published %d events", workflow, case_id, name, cur.rowcount)
