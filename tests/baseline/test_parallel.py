"""Parallel owners overlap private work while sharing one admission boundary."""

import asyncio
from collections import Counter

from psycopg.conninfo import make_conninfo

from mz_workflows import Budget, Ctx, Retry
from mz_workflows.sdk.worker import serve
from tests.baseline import engine
from tests.baseline.maintenance import maintain
from tests.baseline.test_providers import Input, deployed
from tests.reference.actions import App, Operation


async def wait_for(predicate):
    async with asyncio.timeout(45):
        while not predicate():
            await asyncio.sleep(0.05)


def test_parallel_owners(mz):
    app = App("parallel")
    driver = app.view("app.driver", "id", Input)
    active = set()
    started = []
    sent = []
    release = asyncio.Event()

    @app.observable(retry=Retry(max_attempts=2, backoff_ms=10, timeout_ms=30_000))
    async def process(key: str) -> str:
        assert key not in active
        started.append((key, asyncio.current_task()))
        active.add(key)
        try:
            await release.wait()
            return key
        finally:
            active.remove(key)

    @app.action("commit", key=str, budget=Budget("last", 1, 600_000))
    async def limited(op: Operation[str, str]) -> str:
        sent.append(op.key)
        return op.key

    @app.action("commit", key=str)
    async def shared(op: Operation[str, str]) -> str:
        sent.append(op.key)
        return op.key

    @app.workflow(over=driver, observes=[process], actions=[limited, shared])
    async def run(ctx: Ctx, row: Input) -> str:
        if row.mode == "quota":
            return await ctx.commit(limited, row.id)
        if row.mode == "shared":
            return await ctx.commit(shared, "same")
        return await ctx.observe(process, row.id)

    async def scenario():
        async with deployed(mz, app) as (db, change, rows, _):
            url = make_conninfo(mz, dbname=db.info.dbname)
            for key in "abc":
                change(key, "work")
            async with engine.listen(app, url, workers=2, timeout=40) as address:
                workers = [asyncio.create_task(serve(app, address)) for _ in range(3)]
                try:
                    await wait_for(lambda: len(active) == 2)
                    # Lose a provider reply. A peer can recover the still-demanded generation.
                    lost, task = started[0]
                    assert task in workers
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    await wait_for(lambda: len(active) == 2 and len(started) >= 3)
                    assert len(active) == 2
                    cleanup = asyncio.create_task(maintain(db))
                    await asyncio.sleep(0.1)
                    assert not cleanup.done()
                    release.set()
                    await cleanup
                    await wait_for(lambda: len(rows("SELECT * FROM workflow_outputs")) == 3)
                    assert Counter(k for k, _ in started) == Counter(["a", "b", "c", lost])
                    for key in ("e", "f"):
                        change(key, "shared")
                    await wait_for(lambda: len(rows("SELECT * FROM workflow_outputs")) == 5)
                    assert sent == ["same"]
                    for key in ("g", "h"):
                        change(key, "quota")
                    await wait_for(lambda: len(rows("SELECT * FROM workflow_outputs")) == 6)
                    await wait_for(lambda: rows("SELECT blocked FROM capacity") == [("business",)])
                    assert len(sent) == 2
                    assert rows("SELECT used FROM budget_usage WHERE lane='business'") == [(1,)]
                finally:
                    release.set()
                    for worker in workers:
                        worker.cancel()
                    await asyncio.gather(*workers, return_exceptions=True)

    asyncio.run(scenario())


def test_two_pins_superseded_before_fetch(mz, monkeypatch):
    from mz_workflows.sdk import worker

    app = App("pins")
    driver = app.view("app.driver", "id", Input)
    seen = []
    sent = []

    @app.action("commit", key=str)
    async def send(op: Operation[str, str]) -> str:
        sent.append(op.key)
        return op.key

    @app.workflow(over=driver, reads=[driver], actions=[send])
    async def view(ctx: Ctx, row: Input) -> str:
        value = ctx.rows(driver)["a"].mode
        seen.append((row.id, value))
        if value == "old":
            ctx.commit(send, row.id)
        return value

    async def scenario():
        async with deployed(mz, app) as (db, change, rows, _):
            url = make_conninfo(mz, dbname=db.info.dbname)
            pinned = set()
            release = asyncio.Event()
            evaluate = worker.evaluate

            async def paused(app, job, *args):
                pinned.add(job.owner)
                await release.wait()
                return await evaluate(app, job, *args)

            monkeypatch.setattr(worker, "evaluate", paused)
            change("a", "old")
            change("b", "fixed")
            async with engine.listen(app, url, workers=2) as address:
                peers = [asyncio.create_task(serve(app, address)) for _ in range(2)]
                try:
                    await wait_for(lambda: pinned == {"view:a", "view:b"})
                    change("a", "new")
                    release.set()
                    await wait_for(lambda: rows("SELECT value FROM workflow_outputs") == [("new",), ("new",)])
                    assert sorted(seen) == [("a", "new"), ("a", "old"), ("b", "new"), ("b", "old")]
                    assert not sent and not rows("SELECT * FROM operation_history")
                finally:
                    release.set()
                    for peer in peers:
                        peer.cancel()
                    await asyncio.gather(*peers, return_exceptions=True)

    asyncio.run(scenario())
