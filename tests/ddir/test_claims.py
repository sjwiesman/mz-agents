"""A call in flight competes with a permanent decision for the very same units."""

import asyncio
from datetime import timedelta

from examples.sandbox import sandbox
from mz_workflows import App, Ctx, DecisionCtx, Measured
from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, PROGRAM
from mz_workflows.ddir.server import pulse, server
from tests.ddir.test_quote import Order


def test_cross_workflow_reservation(mz):
    def setup(db):
        db.execute("CREATE TABLE app.checks(id text,boxes int,zone text)")
        db.execute("CREATE TABLE app.orders(id text,boxes int,zone text)")
        db.execute("INSERT INTO app.checks VALUES ('check',1,'West')")

    async def run():
        app = App("shared")
        checks = app.view("app.checks", "id", Order)
        orders = app.view("app.orders", "id", Order)
        room = app.resource("room", limit=10)
        slots = app.resource("slots", limit=1)
        attempts = app.resource("attempts", limit=2, window=timedelta(minutes=1))
        entered, release = asyncio.Event(), asyncio.Event()

        @app.observable(admission=lambda zone: [slots.hold(), attempts.consume(), room.reserve(7, key=zone)])
        async def inspect(zone: str) -> Measured[str]:
            entered.set()
            await release.wait()
            return Measured(zone, 3)

        @app.workflow(over=checks, observes=[inspect])
        async def check(ctx: Ctx, order: Order) -> str:
            return await ctx.observe(inspect, order.zone)

        def cost(order: Order):
            yield attempts.consume()
            yield room.consume(order.boxes, key=order.zone)

        @app.decision(over=orders, admission=cost)
        def book(ctx: DecisionCtx, order: Order) -> str:
            return ctx.finalize("yes", otherwise="no")

        async with sandbox(app, setup, workers=3) as demo, asyncio.timeout(30):

            def balances():
                return dict(demo.rows("SELECT source,available FROM capacity_usage"))

            await entered.wait()
            demo.db.execute("INSERT INTO app.orders VALUES ('a',4,'West')")
            while not demo.rows("SELECT value FROM final_outputs"):
                await asyncio.sleep(0.05)
            assert demo.rows("SELECT value FROM final_outputs") == [("no",)]
            assert balances() == {"room": 3, "attempts": 1, "slots": 0}
            release.set()
            await demo.drain.wait()
            assert balances() == {"room": 7, "attempts": 1, "slots": 1}
            demo.db.execute("INSERT INTO app.orders VALUES ('b',7,'West')")
            await demo.drain.wait()
            assert dict(demo.rows("SELECT row_key,value FROM final_outputs")) == {"a": "no", "b": "yes"}
            assert balances() == {"room": 0, "attempts": 0, "slots": 1}

    asyncio.run(run())


def test_same_cut_dispatch():
    """Four offers share a pool. A failed vector consumes neither its slot nor its debit."""

    async def run():
        async with server(PROGRAM, INPUTS, 4) as db:
            rows = [("bindings", Update("orders", ("scan", "@scan"))), ("clock", Update((), 100))]
            rows.extend(pulse("tick", (), 1, 1))
            rows.extend(pulse("internal", "pages", (10, 0), 1))
            rows.extend(pulse("internal", "restricted", (1, 0), 1))
            q = ("scan", "")
            for t, (name, units) in enumerate([("a", 4), ("b", 5), ("c", 6), ("d", 1)], 1):
                rows.extend([("slots", Update(t)), ("rows", Update(("orders", name), "{}"))])
                rows.extend(pulse("accesses", (t, ("scan", name), 1), (0, 1, ""), 1))
                rows.extend(pulse("returns", t, (q, ("", 0, 0)), 1))
                rows.extend(pulse("evidence", t, (q, (-1, "orders", name, "{}", 0)), 1))
                rows.extend(pulse("intents", t, (q, (0, name, (0, "ocr", "", "[]", 0, -1), 1, "")), 1))
                rows.extend(pulse("quotes", t, (q, (name, "[]", "pages", units, 0)), 1))
                if name == "b":
                    rows.extend(pulse("quotes", t, (q, (name, "[]", "restricted", 2, 0)), 1))
            await db.advance(rows)
            assert {r.value[0] for r in await db.peek("assigned", 1) if isinstance(r.value, tuple)} == {
                ("", "a"),
                ("", "c"),
            }
            assert dict((r.key, r.value) for r in await db.peek("balances", 1)) == {
                ("pages", ""): (10, 1, 0, 10),
                ("restricted", ""): (1, 1, 0, 0),
            }

    asyncio.run(run())
