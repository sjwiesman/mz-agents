"""Run SDK workloads against immutable proofs selected by the native resolver."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from psycopg.conninfo import make_conninfo

from mz_workflows import App, Budget, Ctx, Measured
from mz_workflows.runtime.prefix import connect, feed, publish, submit
from scripts.cycle_demo import event, until
from scripts.graph_bench import native
from tests.engine import test_loop_waits as nested, test_loops as forest
from tests.engine.test_effects import connection
from tests.engine.test_read_path import Invoice, Receipt, invoice_app
from tests.reference import cycle
from tests.reference.db import scratch


@asynccontextmanager
async def graph(mz, app):
    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        yield db, make_conninfo(mz, dbname=db.info.dbname)


def test_transitive_repair_and_losing_batch(mz):
    async def run():
        calls = []
        app = invoice_app(calls)
        async with graph(mz, app) as (db, url), connection(app) as worker, await connect(url) as writer:
            event(db, "a", 1, Receipt(qty=4), source="app.receipts")
            event(db, "i", 1, Invoice(po="a", qty=10), source="app.invoices")

            def outputs():
                return db.execute("SELECT value FROM workflow_outputs").fetchall()

            async with feed(url) as stream:
                # Two complete evaluations race from the same snapshot.
                # Both contain a helper. Only one subtree may enter reuse.
                first = await cycle.evaluate(writer, worker, app, "review:i")
                second = await cycle.evaluate(writer, worker, app, "review:i")
                assert first and second
                await submit(writer, first, second)
                assert not outputs() and not db.execute("SELECT * FROM reusable").fetchall()
                await publish(writer, await anext(stream))
                assert db.execute("SELECT count(*) FROM nodes").fetchone() == (2,)
                assert db.execute("SELECT count(*) FROM losers").fetchone() == (1,)
                assert outputs() == [("short",)]

                async def drain():
                    for _ in range(15):
                        row = db.execute("SELECT owner FROM work LIMIT 1").fetchone()
                        if not row:
                            return
                        proposal = await cycle.evaluate(writer, worker, app, row[0])
                        assert proposal
                        await submit(writer, proposal)
                        await publish(writer, await anext(stream))
                    raise AssertionError("graph did not converge")

                await drain()
                assert outputs() == [("short",)] * 3
                calls.clear()
                event(db, "a", 2, Receipt(qty=5), source="app.receipts")
                assert not outputs()
                await drain()
                assert outputs() == [("short",)] * 3
                assert calls == ["helper"]
                calls.clear()
                event(db, "a", 3, Receipt(qty=10), source="app.receipts")
                assert not outputs()
                await drain()
                assert outputs() == [("matched",)] * 3
                assert calls == ["helper", "review"]

    asyncio.run(run())


def test_nested_actions_and_seal(mz):
    async def run():
        nested.observed.clear()
        forest.sent.clear()
        async with graph(mz, nested.app) as (db, url), cycle.running(url, nested.app, workers=2):

            def edit(pos, rev, value):
                event(db, str(pos), rev, forest.Cell(value=value), source="app.cells")

            def output():
                return db.execute("SELECT value FROM workflow_outputs").fetchone()

            edit(5, 1, 4)
            edit(9, 1, 2)
            event(db, "i", 1, forest.Driver(size=13, revision=1), source="app.driver")
            await until(lambda: output() == ("sent/held/5/4/41",) and len(forest.sent) == 3)
            assert nested.observed == [4]
            assert [op.target for op in forest.sent] == ["5/4", "held/5/4/41", "9/2"]
            assert db.execute("SELECT result FROM step_values").fetchall() == [("41",)]
            edit(9, 2, 1)
            await until(lambda: bool(db.execute("SELECT * FROM collisions").fetchall()))
            assert not output() and not db.execute("SELECT * FROM ready").fetchall()
            edit(5, 2, -1)
            await until(lambda: output() == ("",) and len(forest.sent) == 5)
            assert sorted(op.key for op in forest.sent[3:] if op.target is None) == ["5", "9"]
            edit(9, 3, 8)
            edit(5, 3, 4)
            await until(lambda: output() == ("sent/held/5/4/41",) and len(forest.sent) == 7)
            assert nested.observed == [4]
            assert db.execute(
                "SELECT kind,count(*) FROM operations "
                "WHERE kind IN ('seal','commit','observe') AND status='result' GROUP BY kind ORDER BY kind"
            ).fetchall() == [("commit", 1), ("observe", 1), ("seal", 1)]

    asyncio.run(run())


def test_pause_resume_and_convergence(mz):
    async def run():
        async with native(mz, 64) as (rows, edit, tick), connection(forest.app, batch_size=16) as worker:
            values = [2] * 64

            async def drain():
                for _ in range(30):
                    if not await tick(worker):
                        assert rows("SELECT value FROM workflow_outputs") == [(forest.cold(values)[0],)]
                        return
                raise AssertionError("loop did not converge")

            edit({"driver": 64})
            forest.ran.clear()
            await drain()
            assert forest.ran == list(range(64))
            before = set(rows("SELECT eid FROM members"))
            edit({0: 0})
            forest.ran.clear()
            assert await tick(worker)
            assert forest.ran == [0]
            assert rows("SELECT action FROM ready") == [("permission",)]
            assert not rows("SELECT * FROM workflow_outputs")
            edit({33: 4})
            assert not await tick(worker)
            values[33] = 4
            edit({0: 2})
            assert not rows("SELECT * FROM ready")
            forest.ran.clear()
            await drain()
            assert forest.ran == [33]
            after = set(rows("SELECT eid FROM members"))
            assert len(before - after) == len(after - before) == 7
            # A changed boundary must invalidate the right question until
            # the incoming state converges. A stop cuts off all later edits.
            for changes, expected in [({5: 3}, [5, 6]), ({17: -1}, [17]), ({35: 6}, [])]:
                forest.ran.clear()
                edit(changes)
                for i, v in changes.items():
                    values[i] = v
                await drain()
                assert forest.ran == expected

    asyncio.run(run())


def test_timer_refresh_and_sealed_child(mz):
    app = App("refresh")
    driver = app.view("app.jobs", "id", forest.Cell)
    meter = Budget("reads", 20, 60000, units=lambda: 3)
    observed, computed = [], []
    price = 5

    @app.observable(ttl_ms=3000, calls=meter)
    async def quote() -> Measured[int]:
        observed.append(price)
        return Measured(price, 1)

    @app.compute(observes=[quote])
    async def lookup(ctx: Ctx) -> int:
        value = await ctx.observe(quote)
        computed.append(value)
        return value

    @app.workflow(over=driver, calls=[lookup])
    async def review(ctx: Ctx, row: forest.Cell) -> int:
        if row.value < 0:
            return await ctx.step(lookup)
        await ctx.sleep_until(datetime.fromtimestamp(row.value / 1000, UTC))
        return await ctx.compute(lookup)

    async def run():
        nonlocal price
        async with graph(mz, app) as (db, url), cycle.running(url, app):

            def outputs():
                return db.execute("SELECT owner,value FROM workflow_outputs ORDER BY owner").fetchall()

            def settlements():
                return db.execute(
                    "SELECT count(*) FROM operations WHERE kind='observe' AND status='result'"
                ).fetchone()[0]

            # A timer must wake on SQL time alone. One owner keeps a live
            # edge to the helper. The other's step severs it after sealing.
            now = int(db.execute("SELECT mz_now()::text FROM closed_prefix").fetchone()[0])
            event(db, "a", 1, forest.Cell(value=now + 1800), source="app.jobs")
            await until(lambda: bool(db.execute("SELECT * FROM timers_by_node").fetchall()))
            assert not outputs() and not observed
            event(db, "b", 1, forest.Cell(value=-1), source="app.jobs")
            expected = [("review:a", 5), ("review:b", 5)]
            await until(lambda: outputs() == expected)
            roots = db.execute("SELECT owner,eid FROM latest ORDER BY owner").fetchall()
            assert computed == [5, 5]
            await until(lambda: settlements() >= 3 and outputs() == expected)
            assert roots == db.execute("SELECT owner,eid FROM latest ORDER BY owner").fetchall()
            assert computed == [5, 5]
            price = 8
            await until(lambda: outputs() == [("review:a", 8), ("review:b", 5)])
            assert computed == [5, 5, 8]
            assert db.execute(
                "SELECT count(*) FROM operations WHERE owner='review:b' AND kind='observe'"
            ).fetchone() == (1,)
            assert db.execute("SELECT used FROM budget_usage").fetchone() == (len(observed),)

    asyncio.run(run())
