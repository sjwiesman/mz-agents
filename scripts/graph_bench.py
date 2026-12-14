"""Compare the same SDK loop and indexed repair path on two admission mechanisms."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from time import perf_counter

from psycopg.conninfo import make_conninfo

from mz_workflows.cli import DEFAULT_URL
from scripts.cycle_demo import until
from tests.engine.test_effects import connection
from tests.engine.test_loop_cost import Meter
from tests.engine.test_loops import Cell, Driver, app, cold, lab, ran
from tests.reference import cycle
from tests.reference.db import insert, scratch
from tests.reference.prefix import connect, feed, relay


@asynccontextmanager
async def native(mz, size):
    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        revision = 0

        def edit(changes):
            nonlocal revision
            revision += 1
            rows = []
            for i, v in changes.items():
                if i == "driver":
                    rows.append(
                        ("app.driver", "i", revision, Driver(size=v, revision=revision).model_dump_json(), None)
                    )
                else:
                    rows.append(("app.cells", str(i), revision, Cell(value=v).model_dump_json(), None))
            insert(db, "events", rows)

        def rows(query, *args):
            return db.execute(query, args).fetchall()

        async with (
            await connect(url) as writer,
            await connect(url) as clock,
            feed(url) as stream,
            asyncio.TaskGroup() as group,
        ):
            pump = group.create_task(relay(clock, stream))

            async def tick(socket):
                proposal = await cycle.evaluate(writer, socket, app, "decide:i")
                if not proposal:
                    return False
                if not await cycle.apply(writer, url, proposal):
                    raise AssertionError("single writer lost a proposal")
                return True

            try:
                edit({i: 2 for i in range(size)})
                yield rows, edit, tick
            finally:
                pump.cancel()


async def measure(mz, sizes, repeats, *, reference):
    setup = native(mz, max(sizes)) if reference else lab(mz, app, size=max(sizes))
    async with setup as (rows, edit, tick, *_), connection(app, batch_size=128) as socket:
        worker = Meter(socket)
        values = [2] * max(sizes)
        for size in sizes:
            pos = size // 2 + 1
            for iteration in range(repeats + 1):
                ran.clear()
                worker.counts.clear()
                before = set(rows("SELECT eid FROM members WHERE owner='decide:i'"))
                if iteration:
                    values[pos] = 4 + iteration
                edit({pos: values[pos]} if iteration else {"driver": size})
                start = perf_counter()
                rounds = 0
                while await tick(worker):
                    rounds += 1
                    assert rounds < size + 10
                elapsed = perf_counter() - start
                after = set(rows("SELECT eid FROM members WHERE owner='decide:i'"))
                assert rows("SELECT value FROM workflow_outputs") == [(cold(values[:size])[0],)]
                assert ran == ([pos] if iteration else list(range(size))), ran
                if iteration:
                    assert len(before - after) == len(after - before) == size.bit_length()
                    assert worker.counts["fetch"] == 1
                print(
                    json.dumps(
                        dict(
                            engine="native" if reference else "deployed",
                            size=size,
                            iteration=iteration,
                            calls=len(ran),
                            added=len(after - before),
                            rounds=rounds,
                            wire=worker.counts["bytes"],
                            ms=round(elapsed * 1000, 1),
                        )
                    ),
                    flush=True,
                )


async def fanout(mz, workers, *, partitioned):
    """Measure speculative work through publication of each independent cohort."""
    size = 8
    count = 16
    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        insert(db, "events", [("app.cells", str(i), 1, Cell(value=2).model_dump_json(), None) for i in range(size)])
        async with await connect(url) as clock, feed(url) as stream, asyncio.TaskGroup() as group:
            tasks = [group.create_task(relay(clock, stream))]
            for i in range(workers):
                job = cycle.workflow_loop(url, app, i, workers) if partitioned else cycle.workflow_loop(url, app)
                tasks.append(group.create_task(job))
            try:
                for run in range(4):
                    ran.clear()
                    batch = [
                        ("app.driver", str(run * count + i), 1, Driver(size=size, revision=1).model_dump_json(), None)
                        for i in range(count)
                    ]
                    start = perf_counter()
                    insert(db, "events", batch)
                    await until(
                        lambda n=(run + 1) * count: (
                            db.execute("SELECT count(*) FROM workflow_outputs").fetchone() == (n,)
                        )
                    )
                    elapsed = perf_counter() - start
                    calls = len(ran)
                    assert db.execute("SELECT DISTINCT value FROM workflow_outputs").fetchall() == [
                        (cold([2] * size)[0],)
                    ]
                    assert calls >= count * size
                    if partitioned:
                        assert calls == count * size
                    if run:
                        print(
                            json.dumps(
                                dict(
                                    workers=workers,
                                    partitioned=partitioned,
                                    owners=count,
                                    size=size,
                                    iteration=run,
                                    calls=calls,
                                    ms=round(elapsed * 1000, 1),
                                )
                            ),
                            flush=True,
                        )
            finally:
                # Stop producers before closing the ordering subscription.
                for task in tasks[1:]:
                    task.cancel()
                await asyncio.gather(*tasks[1:], return_exceptions=True)
                tasks[0].cancel()


async def main():
    mz = os.getenv("MZ_URL", DEFAULT_URL)
    for reference in [True, False]:
        await measure(mz, [32, 128, 512], 5, reference=reference)
    for workers, partitioned in [(1, True), (4, False), (4, True)]:
        await fanout(mz, workers, partitioned=partitioned)


if __name__ == "__main__":
    asyncio.run(main())
