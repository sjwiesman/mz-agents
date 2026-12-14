"""Compare maintenance writes on a disposable installation with enable_repeat_row."""

import asyncio
import json
import os
from collections import defaultdict
from contextlib import AsyncExitStack
from itertools import batched
from statistics import median
from time import perf_counter

from psycopg import sql
from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.cycle import checkpoint
from mz_workflows.runtime.prefix import Proposal, connect, feed, maintain, publish, submit
from tests.reference.cycle import SCHEMA
from tests.reference.db import scratch

# Every row needed to retire an entire ticket, including its assignment, is
# visible at one pin. Orphan assignments can also exist after ordinary cleanup.
# The fixture is bounded. LIMIT on individual rows would split tickets.
ROWS = """
CREATE VIEW retire_rows AS
SELECT 'accesses' AS kind, a.ticket, a.seen AS ts, a.scope, a.k, a.writes, a.val, NULL::bigint AS cut
FROM retire_tickets JOIN accesses a USING (ticket)
UNION ALL
SELECT 'assignments', a.ticket, a.epoch, NULL, NULL, NULL::bool, NULL, NULL::bigint
FROM assignments a JOIN (
    SELECT ticket FROM retire_tickets UNION ALL SELECT ticket FROM retire_assignments
) r USING (ticket)
UNION ALL
SELECT 'assignments', NULL, epoch, NULL, NULL, NULL::bool, NULL, NULL::bigint FROM retire_stamps
UNION ALL
SELECT 'checkpoints', c.ticket, c.epoch, c.scope, c.k, NULL::bool, c.val, c.cut
FROM checkpoints c JOIN retire_images USING (cut)
"""

KEYS = """
CREATE VIEW retire_keys AS
SELECT ticket, NULL::bigint AS stamp, NULL::bigint AS cut FROM retire_tickets
UNION ALL SELECT NULL, epoch, NULL::bigint FROM retire_stamps
UNION ALL SELECT NULL, NULL::bigint, cut FROM retire_images
"""

# Explicit types preserve nullable marker fields even in an all-NULL batch.
TYPES = {
    "accesses": "text int8 text text bool text",
    "assignments": "text int8",
    "checkpoints": "int8 text int8 text text text",
}


async def retract(db, rows):
    """Consume a complete batch once. Replaying it can corrupt the table."""
    groups = defaultdict(list)
    for kind, ticket, ts, scope, key, writes, val, cut in rows:
        if kind == "accesses":
            row = (ticket, ts, scope, key, writes, val)
        elif kind == "assignments":
            row = (ticket, ts)
        else:
            assert kind == "checkpoints"
            row = (cut, ticket, ts, scope, key, val)
        groups[kind].append(row)
    # This transaction contains only constant inserts. A table reference in
    # the SELECT would introduce a read dependency and lose the blind path.
    async with db.transaction():
        for table, records in groups.items():
            fields = [sql.SQL("%s::{}").format(sql.Identifier(t)) for t in TYPES[table].split()]
            group = sql.SQL("({})").format(sql.SQL(",").join(fields))
            for chunk in batched(records, 256, strict=False):
                query = sql.SQL("INSERT INTO {} SELECT v.* FROM (VALUES {}) AS v, repeat_row(-1)").format(
                    sql.Identifier(table), sql.SQL(",").join([group] * len(chunk))
                )
                await db.execute(query, [value for record in chunk for value in record])


async def bulk_delete(db):
    """One indexed snapshot supplies the ticket IDs, old markers and cuts."""
    keys = await (await db.execute("SELECT * FROM retire_keys")).fetchall()
    tickets = [t for t, _, _ in keys if t is not None]
    stamps = [s for _, s, _ in keys if s is not None]
    cuts = [c for _, _, c in keys if c is not None]
    # This fixture starts each pass without orphan assignments.
    assert tickets and stamps
    await db.execute("DELETE FROM accesses WHERE ticket = ANY(%s::text[])", (tickets,))
    await db.execute(
        "DELETE FROM assignments WHERE ticket = ANY(%s::text[]) OR (ticket IS NULL AND epoch = ANY(%s::bigint[]))",
        (tickets, stamps),
    )
    if cuts:
        await db.execute("DELETE FROM checkpoints WHERE cut = ANY(%s::bigint[])", (cuts,))


async def stream_probe(url, db, writer, stream, epoch):
    """Check the feedback path with a pending writer and a stale read."""
    async with asyncio.timeout(30), AsyncExitStack() as stack:
        # A live SUBSCRIBE holds the connection. Close it without a COMMIT.
        sub = await connect(url)
        stack.push_async_callback(sub.close)
        changes = sub.cursor().stream("SUBSCRIBE retire_rows WITH (SNAPSHOT=false, PROGRESS)")
        assert (await anext(changes))[1]
        key = ("probe", "independent")
        await submit(writer, Proposal("stale", 0, {key: "must lose"}, frozenset({("cell", "guard")})))
        await publish(writer, await anext(stream))
        await submit(writer, Proposal("pending", epoch, {key: "new"}))
        pending = await anext(stream)

        async def next_change(sign):
            batch = []
            timestamp = None
            async for stamp, progress, diff, *row in changes:
                if progress:
                    if timestamp is not None and stamp > timestamp:
                        return batch
                    continue
                assert diff == sign and (timestamp is None or stamp == timestamp)
                timestamp = stamp
                batch.append(tuple(row))
            raise ConnectionError("retirement subscription ended")

        # One publication retires two access rows, one assignment and the
        # previous high-water marker. The next change is our own feedback.
        positives = await next_change(1)
        assert len(positives) == 4
        assert {row[1] for row in positives} == {"stale", None}
        await retract(db, positives)
        assert set(await next_change(-1)) == set(positives)
        assert await (await db.execute("SELECT ticket FROM pending_tickets")).fetchall() == [("pending",)]
        assert not await (await db.execute("SELECT * FROM heads WHERE scope='probe'")).fetchall()
        await publish(writer, pending)
        assert await (await db.execute("SELECT val FROM heads WHERE scope='probe'")).fetchall() == [("new",)]


async def run(url):
    async with await connect(url) as db, await connect(url) as writer, feed(url) as stream:
        await db.execute(ROWS)
        await db.execute("CREATE INDEX retire_rows_idx ON retire_rows(kind)")
        await db.execute(KEYS)
        await db.execute("CREATE INDEX retire_keys_idx ON retire_keys(ticket)")
        for query, index in [
            (sql.SQL("SELECT * FROM retire_rows"), "retire_rows_idx"),
            (sql.SQL("SELECT * FROM retire_keys"), "retire_keys_idx"),
        ]:
            [(plan,)] = await (await db.execute(sql.SQL("EXPLAIN ") + query)).fetchall()
            assert index in plan, plan

        async def close(proposals):
            await submit(writer, *proposals)
            batch = await anext(stream)
            assert {t for t, _ in batch} == {p.ticket for p in proposals}
            await publish(writer, batch)
            return batch[0][1]

        async def verify(epoch, expected):
            # The same read barrier for all methods includes propagation into
            # indexes and checks the resulting image, including original epochs.
            rows = await (
                await db.execute("""
                SELECT p.epoch, h.scope, h.k, h.val, h.epoch, h.ticket,
                       (SELECT count(*) FROM retire_rows),
                       (SELECT count(*) FROM submitted)
                FROM closed_prefix p, heads h
            """)
            ).fetchall()
            assert len(rows) == len(expected)
            assert all(p == epoch and due == 0 and pending == 0 for p, *_, due, pending in rows)
            assert {(s, k): (v, ts, ticket) for _, s, k, v, ts, ticket, _, _ in rows} == expected

        guard = ("cell", "guard")
        epoch = await close([Proposal("seed", 0, {guard: "live"})])
        expected = {guard: ("live", epoch, "seed")}
        await checkpoint(db)
        while await maintain(db):
            pass
        methods = ("maintain", "bulk_delete", "retract")
        for count, size in [(128, 64), (128, 4096), (512, 64)]:
            for image in (True, False):
                samples = defaultdict(list)
                for turn in range(6):
                    for method in methods[turn % 3 :] + methods[: turn % 3]:
                        # Losing tickets have a stale read and an uncontended
                        # write. Removing only the read would resurrect them.
                        proposals = []
                        for i in range(count):
                            ticket = f"{epoch}/{i}"
                            key = ("cell" if image else "discard", str(i))
                            payload = ticket.ljust(size, "x")
                            proposals.append(
                                Proposal(ticket, epoch if image else 0, {key: payload}, frozenset({guard}))
                            )
                        epoch = await close(proposals)
                        if image:
                            for p in proposals:
                                for k, value in p.writes.items():
                                    expected[k] = (value, epoch, p.ticket)
                            assert await checkpoint(db) == len(expected) + 1
                        [(due,)] = await (await db.execute("SELECT count(*) FROM retire_tickets")).fetchall()
                        assert due == count
                        start = perf_counter()
                        if method == "maintain":
                            await maintain(db, count)
                        elif method == "bulk_delete":
                            await bulk_delete(db)
                        else:
                            rows = await (await db.execute("SELECT * FROM retire_rows")).fetchall()
                            await retract(db, rows)
                        written = perf_counter()
                        await verify(epoch, expected)
                        end = perf_counter()
                        if turn:
                            samples[method].append((1000 * (written - start), 1000 * (end - start)))
                for method, values in samples.items():
                    ack, total = (round(median(col), 1) for col in zip(*values, strict=True))
                    print(
                        json.dumps(
                            dict(tickets=count, bytes=size, image=image, method=method, ack_ms=ack, verified_ms=total)
                        ),
                        flush=True,
                    )

        await stream_probe(url, db, writer, stream, epoch)


if __name__ == "__main__":
    with scratch(os.environ["MZ_URL"], *SCHEMA) as connection:
        asyncio.run(run(make_conninfo(os.environ["MZ_URL"], dbname=connection.info.dbname)))
