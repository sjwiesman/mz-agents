"""Independent runtime sessions must agree on publications and provider authority."""

import asyncio

from psycopg.conninfo import make_conninfo

from mz_workflows import Budget, Ctx
from mz_workflows.sdk import worker
from tests.baseline import certification, engine, maintenance
from tests.baseline.test_parallel import wait_for
from tests.baseline.test_providers import Input, deployed
from tests.engine.test_effects import connection
from tests.reference.actions import App, Operation


def test_two_runtimes(mz, monkeypatch):
    app = App("contenders")
    driver = app.view("app.driver", "id", Input)
    sent = []
    evaluated = set()
    release = asyncio.Event()
    original = worker.evaluate

    @app.action("commit", key=str)
    async def share(op: Operation[str, str]) -> str:
        sent.append(op)
        return op.key

    @app.action("commit", key=str, budget=Budget("last", 1, 300000))
    async def spend(op: Operation[str, str]) -> str:
        sent.append(op)
        return op.key

    @app.workflow(over=driver, actions=[share, spend])
    async def decide(ctx: Ctx, row: Input) -> str:
        if row.mode == "quota":
            return await ctx.commit(spend, row.id)
        return await ctx.commit(share, "one")

    async def paused(app, job, *args):
        if job.owner == "decide:a" and not release.is_set():
            evaluated.add(asyncio.current_task())
            await release.wait()
        return await original(app, job, *args)

    monkeypatch.setattr(worker, "evaluate", paused)

    async def run():
        async with deployed(mz, app) as (db, change, rows, _):
            url = make_conninfo(mz, dbname=db.info.dbname)
            # Inspect all physical successors, including any hidden by DISTINCT ON.
            await db.execute(
                "CREATE VIEW app.successors AS SELECT owner,seq,count(*) AS copies FROM mw.attempts GROUP BY owner,seq"
            )
            await db.execute("CREATE INDEX copies ON app.successors (owner,seq)")
            change("a", "same")
            async with engine.listen(app, url, workers=2) as first, engine.listen(app, url, workers=2) as second:
                tasks = [
                    asyncio.create_task(worker.serve(app, address)) for address in (first, second) for _ in range(2)
                ]
                try:
                    await wait_for(lambda: len(evaluated) == 2)
                    release.set()
                    change("b", "same")
                    await wait_for(lambda: len(rows("SELECT * FROM workflow_outputs")) == 2)
                    assert [op.key for op in sent] == ["one"]
                    change("c", "quota")
                    change("d", "quota")
                    await wait_for(lambda: len(rows("SELECT * FROM workflow_outputs")) == 3)
                    await wait_for(lambda: rows("SELECT blocked FROM capacity") == [("business",)])
                    assert rows("SELECT used FROM budget_usage WHERE lane='business'") == [(1,)]
                    assert len(sent) == 2 and sent[-1].key in ("c", "d")
                    assert rows("SELECT count(*) FROM operation_history") == [(2,)]
                    assert rows("SELECT blocked FROM capacity") == [("business",)]
                    assert not rows("SELECT owner FROM app.successors WHERE copies > 1")
                    assert all(not t.done() for t in tasks)
                finally:
                    release.set()
                    for t in tasks:
                        t.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
            assert not rows("SELECT * FROM outstanding")

    asyncio.run(run())


def test_occupied_owner_yields_socket(mz, monkeypatch):
    app = App("occupied")
    driver = app.view("app.driver", "id", Input)
    evaluating = asyncio.Event()
    release = asyncio.Event()
    original = worker.evaluate

    @app.workflow(over=driver)
    async def decide(ctx: Ctx, row: Input) -> str:
        return row.mode

    async def paused(app, job, *args):
        if job.owner == "decide:a":
            evaluating.set()
            await release.wait()
        return await original(app, job, *args)

    monkeypatch.setattr(worker, "evaluate", paused)

    async def run():
        async with deployed(mz, app) as (db, change, rows, _):
            url = make_conninfo(mz, dbname=db.info.dbname)
            change("a", "busy")
            async with engine.listen(app, url, workers=1) as address, asyncio.timeout(25):
                peer = asyncio.create_task(worker.serve(app, address))
                try:
                    await evaluating.wait()
                    # A different executor occupies a after the subscription
                    # delivered its hint. Only one worker is available for b.
                    async with certification.proposal(db, {("owner", "decide:a")}):
                        change("b", "free")
                        release.set()
                        await wait_for(lambda: rows("SELECT value FROM workflow_outputs") == [("free",)])
                        assert not rows("SELECT * FROM dispatch WHERE owner='decide:a'")
                    await wait_for(lambda: len(rows("SELECT * FROM workflow_outputs")) == 2)
                    assert not peer.done()
                finally:
                    release.set()
                    peer.cancel()
                    await asyncio.gather(peer, return_exceptions=True)

    asyncio.run(run())


def test_sweep_during_speculation(mz, monkeypatch):
    app = App("pin-cut")
    driver = app.view("app.driver", "id", Input)
    pinned = asyncio.Event()
    release = asyncio.Event()
    original = worker.evaluate

    @app.workflow(over=driver)
    async def decide(ctx: Ctx, row: Input) -> str:
        return row.mode

    async def paused(*args):
        pinned.set()
        await release.wait()
        return await original(*args)

    monkeypatch.setattr(worker, "evaluate", paused)

    async def run():
        async with deployed(mz, app) as (db, change, rows, drain), connection(app) as socket:
            url = make_conninfo(mz, dbname=db.info.dbname)
            change("a", "old")
            async with await engine.connect(url) as other, asyncio.timeout(25):
                task = asyncio.create_task(engine.step(db, socket, app, "decide:a"))
                await pinned.wait()
                await maintenance.maintain(other)
                change("a", "new")
                release.set()
                assert await task
                assert not rows("SELECT * FROM latest")
                await drain(socket)
                assert rows("SELECT value FROM workflow_outputs") == [("new",)]

    asyncio.run(run())
