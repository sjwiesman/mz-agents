"""Exercise shared identities through the worker, resolver and settlement views."""

import asyncio
from datetime import timedelta

from psycopg.conninfo import make_conninfo

from mz_workflows import ActionCtx, App, Budget, Ctx, EffectFailed, Saga
from mz_workflows.runtime import cycle
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import connect, feed, maintain, publish, submit
from tests.engine.test_agents import Input, controlled, deployed
from tests.engine.test_effects import connection
from tests.reference.db import scratch


def application(events, *, update=True):
    app = App("lifecycle")
    drivers = app.view("app.driver", "id", Input)
    capacity = Budget("calls", 20, 600_000)

    @app.action(key=lambda value: value.split("/")[0], calls=capacity, budget=capacity)
    async def provision(ctx: ActionCtx, value: str) -> str:
        events.append(("create", ctx.owner, value))
        if value == "full":
            raise EffectFailed("no space")
        return "receipt/" + value

    if update:

        @provision.update
        async def change(receipt: str, value: str) -> str:
            events.append(("update", receipt, value))
            if "bad" in value:
                raise EffectFailed("invalid change")
            return "receipt/" + value

    @provision.undo
    async def release(ctx: ActionCtx, receipt: str) -> None:
        events.append(("undo", ctx.key, receipt))

    @app.workflow(over=drivers, maintain=[provision], commit=[provision])
    async def manage(ctx: Ctx, row: Input) -> str:
        if row.mode == "off":
            return "off"
        mode, value = row.mode.split(" ", 1)
        if mode == "buy":
            return await ctx.commit(provision, value)
        delay = timedelta(milliseconds=int(mode)) if mode.isnumeric() else None
        try:
            return await ctx.maintain(provision, value, promote_after=delay)
        except EffectFailed:
            return "refused"

    return app


def test_exclusive_hold_and_local_promotion(mz):
    events = []
    app = application(events)

    async def run():
        async with deployed(mz, app) as (tick, change, rows, drain), connection(app) as worker:
            change("a", "hold one")
            await drain(worker)
            change("b", "buy one")
            change("c", "hold one")
            await drain(worker)
            assert rows("SELECT owner FROM workflow_outputs") == [("manage:a",)]
            change("a", "buy one/other")
            await drain(worker)
            assert not rows("SELECT owner FROM workflow_outputs")
            assert len(events) == 1
            change("a", "buy one")
            assert await tick(worker)
            assert rows("SELECT kind FROM ready") == [("promote",)]
            assert await tick(worker)
            # A vanished authority must skip the local transfer.
            change("a", "hold one")
            assert rows("SELECT authorized FROM delivery") == [(False,)]
            await drain(worker)
            assert rows("SELECT kind FROM confirmed") == [("maintain",)]
            change("a", "buy one")
            await drain(worker)
            assert rows("SELECT kind,result FROM confirmed") == [("promote", '"receipt/one"')]
            assert rows("SELECT count(*) FROM workflow_outputs WHERE value='\"receipt/one\"'") == [(3,)]
            change("a", "off")
            change("b", "hold one/other")
            change("c", None)
            await drain(worker)
            assert rows("SELECT owner FROM workflow_outputs") == [("manage:a",)]
            assert rows("SELECT count(*) FROM charges") == [(2,)]
            assert events == [("create", "manage:a", "one")]

    asyncio.run(run())


def test_release_reacquire_and_unsupported_update(mz):
    events = []
    app = application(events, update=False)

    async def run():
        async with deployed(mz, app) as (_, change, rows, drain), connection(app) as worker:
            change("a", "hold x/1")
            await drain(worker)
            [(start,)] = rows("SELECT since_ms FROM confirmed")
            change("a", "hold x/2")
            change("b", "hold x/2")
            await drain(worker)
            assert not rows("SELECT * FROM workflow_outputs")
            assert len(events) == 1
            change("a", None)
            await drain(worker)
            assert rows("SELECT owner,since_ms > %s FROM confirmed", start) == [("manage:b", True)]
            assert events == [
                ("create", "manage:a", "x/1"),
                ("undo", "x", "receipt/x/1"),
                ("create", "manage:b", "x/2"),
            ]

    asyncio.run(run())


def test_timed_promotion_across_update_and_checkpoint(mz):
    events = []
    app = application(events)

    async def run():
        with scratch(mz) as db:
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.events (rev int, mode text)")
            db.execute(
                "CREATE VIEW app.driver AS SELECT 'k'::text AS id,mode FROM app.events ORDER BY rev DESC LIMIT 1"
            )
            install(db, app)
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with controlled(db, url, app) as (_, drain), connection(app) as worker, await connect(url) as writer:
                db.execute("INSERT INTO app.events VALUES (1,'7776000000 x/1')")
                await drain(worker)
                [(start,)] = db.execute("SELECT since_ms FROM confirmed").fetchall()
                db.execute("INSERT INTO app.events VALUES (2,'7776000000 x/2')")
                await drain(worker)
                db.execute("INSERT INTO app.events VALUES (3,'7776000000 x/bad')")
                await drain(worker)
                assert db.execute("SELECT value FROM workflow_outputs").fetchone() == ("refused",)
                assert await cycle.checkpoint(writer)
                while await maintain(writer, 100):
                    pass
                assert db.execute("SELECT since_ms,result FROM confirmed").fetchone() == (start, '"receipt/x/2"')
                db.execute("INSERT INTO app.events VALUES (4,'7776000000 x/2')")
                await drain(worker)
                assert db.execute("SELECT due_ms FROM promotable").fetchone() == (start + 7776000000,)
                assert db.execute("SELECT kind FROM confirmed").fetchone() == ("maintain",)
                db.execute("INSERT INTO app.events VALUES (5,'1 x/2')")
                await drain(worker)
                assert db.execute("SELECT kind,since_ms,result FROM confirmed").fetchone() == (
                    "promote",
                    start,
                    '"receipt/x/2"',
                )
                assert len(events) == 3

    asyncio.run(run())


def test_saga_compensates_only_its_own_commits(mz):
    events = []
    app = App("saga")
    commands = app.view("app.driver", "id", Input)

    @app.action(key=str)
    async def take(value: str) -> str:
        events.append(("take", value))
        if value == "bad":
            raise EffectFailed("sold out")
        return value

    @take.undo
    async def give_back(receipt: str) -> None:
        events.append(("undo", receipt))

    @app.saga(over=commands, actions=[take])
    async def purchase(saga: Saga, command: Input) -> list[str]:
        return [await saga.commit(take, item) for item in command.mode.split(",")]

    async def run():
        async with deployed(mz, app) as (_, change, rows, drain), connection(app) as worker:
            change("a", "shared")
            await drain(worker)
            change("b", "shared,own,bad")
            await drain(worker)
            assert dict(rows("SELECT owner,value FROM workflow_outputs")) == {
                "purchase:a": {"status": "succeeded", "value": ["shared"]},
                "purchase:b": {"status": "compensated", "failed_action": "take", "reason": "sold out"},
            }
            assert events == [("take", "shared"), ("take", "own"), ("take", "bad"), ("undo", "own")]

    asyncio.run(run())


def test_deadline_and_same_pin_contention(mz):
    """Time alone promotes the winner. The loser can then read the permanent receipt."""
    events = []
    app = application(events)

    async def run():
        with scratch(mz) as db:
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.driver (id text, mode text)")
            db.execute("INSERT INTO app.driver VALUES ('a','1500 x'),('b','1500 x')")
            install(db, app)
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with (
                await connect(url) as writer,
                feed(url) as stream,
                connection(app) as worker,
            ):

                async def close(*proposals):
                    await submit(writer, *proposals)
                    await publish(writer, await anext(stream))

                owners = ("manage:a", "manage:b")
                await close(*[await cycle.evaluate(writer, worker, app, owner) for owner in owners])
                [(resource,)] = db.execute("SELECT DISTINCT resource FROM ready").fetchall()
                a, b = [await cycle.reserve(writer, owner, resource) for owner in owners]
                assert a and b and a.seen == b.seen
                await close(a, b)
                [(operation, winner)] = db.execute("SELECT operation,owner FROM delivery").fetchall()
                reply = await cycle.deliver(writer, worker, app, operation)
                assert reply
                await close(cycle.settle(reply))
                await close(await cycle.evaluate(writer, worker, app, winner))
                assert db.execute("SELECT owner FROM workflow_outputs").fetchall() == [(winner,)]
                async with asyncio.timeout(15):
                    while not db.execute("SELECT 1 FROM ready WHERE kind='promote'").fetchone():
                        await asyncio.sleep(0.05)
                promotion = await cycle.reserve(writer, winner, resource)
                assert promotion
                await close(promotion)
                reply = await cycle.deliver(writer, worker, app, promotion.ticket)
                assert reply
                await close(cycle.settle(reply))
                assert db.execute("SELECT kind FROM confirmed").fetchall() == [("promote",)]
                assert db.execute("SELECT owner FROM workflow_outputs").fetchall() == [(winner,)]
                assert db.execute("SELECT operation FROM effect_results").fetchall() == [(operation,)]
                assert db.execute("SELECT owner FROM work").fetchall() == [(next(o for o in owners if o != winner),)]
                assert events == [("create", winner, "x")]

    asyncio.run(run())


def test_competing_refusals_quiesce(mz):
    events = []
    app = application(events)

    async def run():
        async with deployed(mz, app) as (_, change, rows, drain), connection(app) as worker:
            change("a", "hold full")
            change("b", "hold full")
            await drain(worker)
            assert rows("SELECT value FROM workflow_outputs") == [("refused",), ("refused",)]
            assert len(events) == 2
            change("a", "hold full/larger")
            await drain(worker)
            assert rows("SELECT owner,value FROM workflow_outputs") == [("manage:a", "receipt/full/larger")]
            assert not rows("SELECT * FROM effect_results WHERE refusal IS NOT NULL")
            assert len(events) == 3

    asyncio.run(run())
