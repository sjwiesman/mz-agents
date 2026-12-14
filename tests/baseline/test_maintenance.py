"""Every maintenance boundary may be followed by a fresh runtime."""

import asyncio

import pytest

from mz_workflows import Budget, Ctx
from tests.baseline import engine, maintenance
from tests.baseline.test_providers import Input, connection, deployed
from tests.reference.actions import App, Operation


def test_retention(mz, monkeypatch):
    app = App("prune")
    driver = app.view("app.driver", "id", Input)
    sent = []
    calls = []

    @app.observable()
    async def quote(name: str) -> str:
        calls.append(name)
        return name

    @app.compute(observes=[quote])
    async def price(ctx: Ctx, name: str) -> str:
        return await ctx.observe(quote, name)

    @app.action("maintain", key=lambda value: "only")
    async def hold(op: Operation[str, str]) -> str:
        sent.append(op)
        if op.target == "lost":
            raise TimeoutError
        return op.id

    @app.action("commit", key=str, budget=Budget("mail", 1, 60000))
    async def send(op: Operation[str, str]) -> str:
        sent.append(op)
        return "sent"

    @app.workflow(over=driver, calls=[price], actions=[send, hold])
    async def decide(ctx: Ctx, row: Input) -> str:
        frozen = await ctx.step(price, "fixed")
        if row.mode == "notify":
            return frozen + await ctx.commit(send, row.id)
        return frozen + await ctx.maintain(hold, row.mode)

    async def run():
        async with deployed(mz, app) as (db, change, rows, drain):
            async with connection(app) as socket:
                for key, mode in [("a", "notify"), ("a", "set"), ("a", "replace"), ("a", "lost"), ("b", "notify")]:
                    change(key, mode)
                    await drain(socket)

            def snapshot():
                return (
                    rows("SELECT * FROM workflow_outputs ORDER BY row_key"),
                    rows("SELECT * FROM dispatch"),
                    rows("SELECT * FROM eligible"),
                    rows("SELECT * FROM step_values ORDER BY step_key"),
                    rows("SELECT * FROM budget_usage"),
                    rows("SELECT * FROM unresolved"),
                    rows("SELECT * FROM pending JOIN latest USING (eid) ORDER BY owner"),
                    rows("SELECT * FROM effect_results ORDER BY operation"),
                )

            before = snapshot()
            assert len(before[3]) == 2 and len(before[5]) == 1 and len(before[6]) == 2
            assert rows("SELECT * FROM retire_attempts")
            delete = maintenance.delete_ids
            stopped = set()

            async def interrupt(db, table, columns, batch):
                await delete(db, table, columns, batch)
                if table not in stopped:
                    stopped.add(table)
                    raise ConnectionError

            # A pin held through record excludes even a one-ID batch.
            async with maintenance.barrier(db):
                task = asyncio.create_task(maintenance.maintain(db, limit=1))
                await asyncio.sleep(0)
                assert not task.done()
            await task
            with monkeypatch.context() as patch:
                patch.setattr(maintenance, "delete_ids", interrupt)
                for _ in range(80):
                    try:
                        n = await maintenance.maintain(db, limit=3)
                    except ConnectionError:
                        n = 1
                    assert snapshot() == before
                    if not n:
                        break
                else:
                    pytest.fail("cleanup did not converge")
            assert {"witnesses", "children", "evaluations", "operations", "outcomes", "pruning"} <= stopped
            assert not rows("SELECT * FROM retire_nodes")
            assert not rows("SELECT * FROM pruning_nodes")
            assert len(calls) == 2
            [(op,)] = rows("SELECT operation FROM unresolved")
            await engine.resolve(db, app, op, engine.pb.Outcome(result='"late"'), evidence="lookup")
            async with connection(app) as socket:
                await drain(socket)
                assert rows("SELECT value FROM workflow_outputs WHERE row_key='a'") == [("fixedlate",)]
                change("a", "notify")
                await drain(socket)
                assert rows("SELECT value FROM workflow_outputs WHERE row_key='a'") == [("fixedsent",)]
                assert len(calls) == 2
                assert len([op for op in sent if op.key == "a"]) == 1
                assert sent[-1].target is None and sent[-1].receipt == "late"

    asyncio.run(run())
