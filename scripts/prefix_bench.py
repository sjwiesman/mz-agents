"""Time blind concurrent appends separately from closing their native timestamps."""

import asyncio
import json
import os
from statistics import median
from time import perf_counter

from psycopg.conninfo import make_conninfo

from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.prefix import Proposal, connect, feed, maintain, publish, submit
from tests.reference.db import scratch, snapshot


async def measure(url):
    async with (
        asyncio.timeout(120),
        await connect(url) as a,
        await connect(url) as b,
        await connect(url) as clock,
        feed(url) as stream,
    ):
        for count, keys in [(16, 16), (128, 128), (128, 16), (128, 1)]:
            samples = []
            for i in range(6):
                seen, _ = await snapshot(a, set())
                group = f"{count}/{keys}/{i}"
                proposals = [Proposal(f"{group}/{j}", seen, {(group, str(j % keys)): str(j)}) for j in range(count)]

                # Withhold all decisions until both submissions complete.
                start = perf_counter()
                await asyncio.gather(submit(a, *proposals[::2]), submit(b, *proposals[1::2]))
                appended = perf_counter()
                remaining = count
                while remaining:
                    batch = await anext(stream)
                    await publish(clock, batch)
                    remaining -= len(batch)
                    assert remaining >= 0
                [(decided, winners)] = await (
                    await clock.execute(
                        "SELECT count(*),count(*) FILTER (WHERE accepted) FROM decisions WHERE epoch>%s", (seen,)
                    )
                ).fetchall()
                done = perf_counter()
                assert (decided, winners) == (count, keys)
                samples.append((appended - start, done - appended, done - start))
                while await maintain(clock):
                    pass
            append_ms, close_ms, total_ms = [round(1000 * median(col), 1) for col in zip(*samples[1:], strict=True)]
            print(
                json.dumps(
                    dict(
                        proposals=count,
                        keys=keys,
                        winners=winners,
                        append_ms=append_ms,
                        close_ms=close_ms,
                        total_ms=total_ms,
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    url = os.getenv("MZ_URL", DEFAULT_URL)
    with scratch(url, str(SQL / "prefix.sql"), "outbox.sql") as db:
        asyncio.run(measure(make_conninfo(url, dbname=db.info.dbname)))
