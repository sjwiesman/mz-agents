"""A full connection restart preserves sealed and externally confirmed decisions."""

import asyncio
from datetime import datetime

from psycopg.conninfo import make_conninfo

from mz_workflows import Budget, Ctx
from mz_workflows.sdk.worker import serve
from tests.baseline.engine import listen
from tests.baseline.test_providers import Input, deployed, until
from tests.reference.actions import App, Operation


def test_cold_restart(mz):
    app = App("restart")
    driver = app.view("app.driver", "id", Input)
    calls = []
    budget = Budget("provider", 3, 60000)

    @app.observable(calls=budget)
    async def price(key: str) -> int:
        calls.append(key)
        return 3

    @app.compute(observes=[price])
    async def lookup(ctx: Ctx, key: str) -> int:
        return await ctx.observe(price, key)

    @app.action("maintain", key=str, calls=budget)
    async def hold(op: Operation[str, str]) -> str:
        calls.append(op.id)
        return "held"

    @app.action("commit", key=str, calls=budget)
    async def send(op: Operation[str, str]) -> str:
        calls.append(op.id)
        return "sent"

    @app.workflow(over=driver, reads=[driver], calls=[lookup], actions=[hold, send])
    async def decide(ctx: Ctx, row: Input) -> str:
        initial = await ctx.step(lookup, row.id)
        current = await ctx.compute(lookup, row.id)
        assert initial == current
        state = await ctx.maintain(hold, row.id)
        await ctx.sleep_until(datetime.fromisoformat(ctx.rows(driver)[row.id].mode))
        receipt = await ctx.commit(send, row.id)
        return f"{state}/{receipt}/{row.mode}"

    async def run():
        async with deployed(mz, app) as (db, change, rows, _drain):
            url = make_conninfo(mz, dbname=db.info.dbname)
            snapshots = []
            for date in ("2020-01-01T00:00:00Z", "2020-01-02T00:00:00Z"):
                change("i", date)
                async with listen(app, url) as address:
                    worker = asyncio.create_task(serve(app, address))
                    await until(
                        lambda date=date: rows("SELECT value FROM workflow_outputs") == [(f"held/sent/{date}",)]
                    )
                await worker
                assert len(calls) == 3
                snapshots.append(
                    (
                        rows("SELECT * FROM step_values"),
                        rows("SELECT * FROM effect_results ORDER BY operation"),
                        rows("SELECT * FROM active_charges ORDER BY charge"),
                    )
                )
            assert list(map(len, snapshots[0])) == [1, 2, 3]
            assert snapshots[0] == snapshots[1]

    asyncio.run(run())
