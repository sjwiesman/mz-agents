"""Compare maintenance writes on a disposable installation with enable_repeat_row."""

import asyncio
import json
import os
from collections import defaultdict
from contextlib import AsyncExitStack
from statistics import median
from time import perf_counter

from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.cycle import checkpoint
from mz_workflows.runtime.maintenance import can_retract, delete_groups, maintain, retract
from mz_workflows.runtime.prefix import Proposal, connect, feed, publish, submit
from tests.reference.cycle import SCHEMA
from tests.reference.db import scratch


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
        assert {row[2] for row in positives} == {"stale", None}
        await retract(db, positives)
        assert set(await next_change(-1)) == set(positives)
        assert await (await db.execute("SELECT ticket FROM pending_tickets")).fetchall() == [("pending",)]
        assert not await (await db.execute("SELECT * FROM heads WHERE scope='probe'")).fetchall()
        await publish(writer, pending)
        assert await (await db.execute("SELECT val FROM heads WHERE scope='probe'")).fetchall() == [("new",)]


async def run(url):
    async with await connect(url) as db, await connect(url) as writer, feed(url) as stream:
        if not await can_retract(db):
            raise RuntimeError("the benchmark requires enable_repeat_row on its disposable instance")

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
        methods = ("bounded", "bulk_delete", "all_rows")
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
                        if method == "bounded":
                            # Include the previous marker and any superseded image.
                            await maintain(db, count + 2)
                        elif method == "bulk_delete":
                            keys = await (await db.execute("SELECT batch_key FROM retire_groups")).fetchall()
                            await delete_groups(db, [key for (key,) in keys])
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
