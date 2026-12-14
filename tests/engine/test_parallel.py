"""The runtime can keep proposing work while the ordering feed is paused."""

import asyncio

from psycopg.conninfo import make_conninfo

from mz_workflows import App, Ctx, Operation
from mz_workflows.runtime import engine
from scripts.cycle_demo import until
from tests.engine.test_agents import Input
from tests.reference import cycle
from tests.reference.db import insert, scratch


def test_workers_do_not_wait_for_verdicts(mz, monkeypatch):
    app = App("paused")
    jobs = app.view("app.jobs", "id", Input)
    sent = []

    @app.action("commit", key=str)
    async def issue(op: Operation[str, str]) -> str:
        sent.append(op.id)
        return op.id

    @app.workflow(over=jobs, actions=[issue])
    async def run(ctx: Ctx, row: Input) -> str:
        return await ctx.commit(issue, row.mode)

    async def scenario(db):
        count = 10
        release = asyncio.Event()
        relay = engine.relay

        async def paused(clock, stream):
            await release.wait()
            await relay(clock, stream)

        monkeypatch.setattr(engine, "relay", paused)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with cycle.running(url, app, workers=2):
            insert(
                db,
                "events",
                [
                    ("app.jobs", str(i), 1, Input(id=str(i), mode="shared").model_dump_json(), None)
                    for i in range(count)
                ],
            )
            # Two sockets must drain ten pure calls without one published cut.
            await until(lambda: db.execute("SELECT count(*) FROM pending_tickets").fetchone() == (count,))
            assert db.execute("SELECT epoch FROM closed_prefix").fetchone() == (0,)
            assert not db.execute("SELECT * FROM reservations").fetchall()
            assert not db.execute("SELECT * FROM workflow_outputs").fetchall()
            assert not sent
            release.set()
            await until(lambda: db.execute("SELECT count(*) FROM workflow_outputs").fetchone() == (count,))
            assert len(sent) == 1
            assert db.execute("SELECT DISTINCT value FROM workflow_outputs").fetchall() == [(sent[0],)]
            assert db.execute("SELECT count(*) FROM operations").fetchone() == (1,)

    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        asyncio.run(scenario(db))
