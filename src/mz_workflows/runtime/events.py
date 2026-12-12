"""Publishing events.

A client sends an event into `event_inbox`. The runtime, the engine's only writer of `event_positions`, publishes
it: it gives the event the next ordinal of its stream. A published position never changes, so a run that read
the first n events of a stream reads the same n later. An event sent late, whatever time it was stamped with,
goes after every event already published.

The unpublished events of one case are published by one handler, one batch at a time (`handle_case`). Within a
batch, each producer's events keep the order it sent them in (`producer_seq`), and the producers' next events are
merged by submission time, then producer, sequence and event ID (`merge_producers`). A batch is one insert, so it
is published whole or not at all. The insert reads before it writes, atomically: it inserts nothing when one of its
events or positions is already published or one of its streams is quarantined. So an insert still in flight from
a handler that failed, or a conflict sent after the batch was read, cannot make an event published twice or a
quarantined stream grow. A handler that fails is safe to run again: it reads the stream heads and unpublished
events afresh.
"""

from __future__ import annotations

import heapq
import logging
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass

from mz_workflows.runtime.db import Pool, logical_now
from mz_workflows.tracing import span

log = logging.getLogger("mz_workflows.runtime")


class EventConflict(ValueError):
    """An event ID was sent with another stream or payload than it was sent with before."""


# The most events of one case one insert publishes.
BATCH = 256

# How many times in a row a handler reads again after its insert was refused before it raises.
REFUSALS = 3


@dataclass(frozen=True)
class Submission:
    """An event sent and not yet published. `payload` is its JSON text, and `at` the logical time it was
    stamped with."""

    name: str
    event_id: str
    payload: str
    producer: str
    producer_seq: int
    at: int


def merge_producers(submissions: Iterable[Submission]) -> list[Submission]:
    """The submissions of one stream in publication order: each producer's in `producer_seq` order, and the
    producers' next submissions merged by `(at, producer, producer_seq, event_id)`."""
    by_producer: dict[str, list[Submission]] = defaultdict(list)
    for s in submissions:
        by_producer[s.producer].append(s)
    queues = [sorted(q, key=lambda s: (s.producer_seq, s.event_id)) for q in by_producer.values()]

    def head(i: int, j: int) -> tuple:
        s = queues[i][j]
        return (s.at, s.producer, s.producer_seq, s.event_id, i, j)

    heap = [head(i, 0) for i in range(len(queues))]
    heapq.heapify(heap)
    order: list[Submission] = []
    while heap:
        *_, i, j = heapq.heappop(heap)
        order.append(queues[i][j])
        if j + 1 < len(queues[i]):
            heapq.heappush(heap, head(i, j + 1))
    return order


class Publisher:
    """Publishes the unpublished events of a case."""

    def __init__(self, pool: Pool) -> None:
        self.pool = pool

    async def handle_case(self, case: tuple) -> None:
        """Publishes every unpublished event of the case `(workflow, case_id)`, a batch of at most BATCH at a
        time. Raises when the database fails; running it again then publishes what is left."""
        workflow, case_id = case
        refused = 0
        while True:
            published = await self._publish_batch(workflow, case_id)
            if published is None:
                refused += 1
                if refused == REFUSALS:
                    raise RuntimeError(f"{workflow}/{case_id}: publishing was refused {refused} times in a row")
                continue
            refused = 0
            if published < BATCH:
                return

    async def _publish_batch(self, workflow: str, case_id: str) -> int | None:
        """Publishes up to BATCH of the case's unpublished events in one insert, and returns how many, or None
        when the insert was refused because what it read had changed."""
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT name, event_id, payload::text, producer, producer_seq, at::text FROM unpublished_events "
                "WHERE workflow = %s AND case_id = %s",
                [workflow, case_id],
            )
            pending = [Submission(n, e, p, pr, int(seq), int(at)) for n, e, p, pr, seq, at in await cur.fetchall()]
            if not pending:
                return 0
            cur = await conn.execute(
                "SELECT name, count FROM stream_heads WHERE workflow = %s AND case_id = %s", [workflow, case_id]
            )
            heads = {name: int(count) for name, count in await cur.fetchall()}
            streams: dict[str, list[Submission]] = defaultdict(list)
            for s in pending:
                streams[s.name].append(s)
            rows: list[tuple[str, int, Submission]] = []
            for name in sorted(streams):
                for i, s in enumerate(merge_producers(streams[name])):
                    rows.append((name, heads.get(name, 0) + i, s))
            # Each stream's batch starts at its head, so a stream's events are published in order however the
            # batch is cut.
            rows.sort(key=lambda r: (r[1], r[0]))
            rows = sorted(rows[:BATCH], key=lambda r: (r[0], r[1]))
            with span("publish", workflow=workflow, case_id=case_id) as sp:
                at = await logical_now(conn)
                values = ", ".join(
                    ["(%s, %s, %s, %s, %s, %s::jsonb, %s::text::mz_timestamp, %s::text::mz_timestamp)"] * len(rows)
                )
                params: list = []
                for name, ordinal, s in rows:
                    params += [workflow, case_id, name, ordinal, s.event_id, s.payload, str(s.at), str(at)]
                ids = ", ".join(["%s"] * len(rows))
                slots = ", ".join(["(%s, %s::bigint)"] * len(rows))
                names = sorted({name for name, _, _ in rows})
                in_names = ", ".join(["%s"] * len(names))
                cur = await conn.execute(
                    "INSERT INTO event_positions (workflow, case_id, name, ordinal, event_id, payload, submitted, at) "
                    "SELECT * FROM (VALUES " + values + ") AS v(workflow, case_id, name, ordinal, event_id, payload, "
                    "submitted, at) "
                    "WHERE NOT EXISTS (SELECT FROM event_positions p WHERE p.workflow = %s AND p.case_id = %s "
                    "                  AND (p.event_id IN (" + ids + ") OR (p.name, p.ordinal) IN (" + slots + "))) "
                    "  AND NOT EXISTS (SELECT FROM event_inbox a JOIN event_inbox b ON b.event_id = a.event_id "
                    "                  WHERE a.workflow = %s AND a.case_id = %s AND a.name IN (" + in_names + ") "
                    "                    AND (a.workflow, a.case_id, a.name, a.payload) "
                    "                        <> (b.workflow, b.case_id, b.name, b.payload))",
                    [
                        *params,
                        workflow,
                        case_id,
                        *(s.event_id for _, _, s in rows),
                        *(x for name, ordinal, _ in rows for x in (name, ordinal)),
                        workflow,
                        case_id,
                        *names,
                    ],
                )
                if cur.rowcount != len(rows):
                    sp.set_attribute("mz_workflows.published", 0)
                    log.info("%s/%s publishing refused: published events or a conflict changed", workflow, case_id)
                    return None
                sp.set_attribute("mz_workflows.published", len(rows))
            log.debug("%s/%s published %d events", workflow, case_id, len(rows))
            return len(rows)
