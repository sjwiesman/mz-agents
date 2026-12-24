"""Only the first broken question needs work. Equal answers cut propagation short."""

import asyncio

import pytest

from mz_workflows import App, Continue, Ctx, HelperCtx, Iteration, Stop
from tests.ddir.test_quote import OUTPUT, Order, Rate, running, wait


def test_cutoff_and_output_read(mz):
    async def run():
        app = App("bands")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)
        calls = []

        @app.compute(uses=[rates])
        async def low(ctx: HelperCtx, zone: str) -> bool:
            calls.append("low")
            rate = ctx.read(rates, zone)
            assert rate
            return rate.price <= 5

        @app.workflow(over=orders, uses=[low])
        async def quote(ctx: Ctx, order: Order) -> int:
            calls.append("quote")
            return 1 if await ctx.call(low, order.zone) else 2

        @app.workflow(over=orders, uses=[quote])
        async def report(ctx: Ctx, order: Order) -> int:
            value = ctx.read(quote, "A17")
            assert value
            calls.append("report")
            return value * 10

        query = "SELECT workflow,value FROM mw.workflow_outputs ORDER BY workflow"
        async with running(mz, app, 2) as db:
            await wait(db, query, [("quote", 1), ("report", 10)])
            calls.clear()
            db.execute("UPDATE app.rates SET price=3 WHERE zone='West'")
            await wait(db, "SELECT count(*) FROM mw.obsolete WHERE kind='live'", [(4,)])
            await wait(db, query, [("quote", 1), ("report", 10)])
            assert calls == ["low"]
            calls.clear()
            db.execute("UPDATE app.rates SET price=7 WHERE zone='West'")
            await wait(db, query, [("quote", 2), ("report", 20)])
            assert calls == ["low", "quote", "report"]

    asyncio.run(run())


def test_step_and_live_use(mz):
    async def run():
        app = App("step")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)

        @app.compute(uses=[rates])
        async def rate(ctx: HelperCtx, zone: str) -> int:
            found = ctx.read(rates, zone)
            assert found
            return found.price

        @app.workflow(over=orders, uses=[rate])
        async def price(ctx: Ctx, order: Order) -> int:
            live = await ctx.call(rate, order.zone)
            frozen = await ctx.freeze(rate, order.zone)
            return live * 10 + frozen

        async with running(mz, app) as db:
            await wait(db, OUTPUT, [("A17", 44)])
            db.execute("UPDATE app.rates SET price=9 WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", 94)])
            db.execute("DELETE FROM app.orders")
            await wait(db, OUTPUT, [])
            db.execute("INSERT INTO app.orders VALUES ('A17',3,'West')")
            await wait(db, OUTPUT, [("A17", 94)])

    asyncio.run(run())


forest = App("ranges")
orders = forest.view("app.orders", "id", Order)
cells = forest.view("app.cells", "id", Rate)
turns = []


@forest.loop(uses=[cells])
async def weigh(ctx: Ctx, i: int, state: int, limit: int) -> Iteration[int]:
    turns.append(i)
    cell = ctx.read(cells, str(i))
    assert cell
    total = state + int(cell.price > 5)
    return Stop(total) if i + 1 == limit else Continue(total)


@forest.workflow(over=orders, uses=[weigh])
async def boxes(ctx: Ctx, order: Order) -> int:
    return await ctx.loop(weigh, init=0, inputs=8)


def setup_cells(db):
    db.execute("CREATE TABLE app.cells(id text, price int)")
    db.execute("INSERT INTO app.cells SELECT i::text,3 FROM generate_series(0,7) AS i")


@pytest.mark.parametrize("batch_size", [128, 2])
def test_loop_ranges(mz, batch_size):
    async def run():
        turns.clear()
        async with running(mz, forest, batch_size=batch_size, extra=setup_cells) as db:
            await wait(db, OUTPUT, [("A17", 0)])
            assert turns == list(range(8))
            turns.clear()
            db.execute("UPDATE app.cells SET price=4 WHERE id='4'")
            await wait(db, "SELECT count(*) FROM mw.obsolete WHERE kind='live'", [(2,)])
            await wait(db, OUTPUT, [("A17", 0)])
            assert turns == [4]
            turns.clear()
            db.execute("UPDATE app.cells SET price=9 WHERE id='4'")
            await wait(db, OUTPUT, [("A17", 1)])
            assert turns == [4, 5, 6, 7]

    asyncio.run(run())


def test_blocked_child_and_driver_switch(mz):
    async def run():
        app = App("routing")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)
        calls = []

        @app.compute(uses=[rates])
        async def price(ctx: HelperCtx, zone: str) -> int:
            calls.append(zone)
            found = ctx.read(rates, zone)
            assert found
            return found.price

        @app.workflow(over=orders, uses=[price])
        async def route(ctx: Ctx, order: Order) -> int:
            return await ctx.call(price, order.zone)

        async with running(mz, app) as db:
            await wait(db, OUTPUT, [("A17", 4)])
            db.execute("INSERT INTO app.rates VALUES ('West',9)")
            await wait(db, OUTPUT, [])
            db.execute("UPDATE app.orders SET zone='East'")
            await wait(db, OUTPUT, [("A17", 8)])
            db.execute("DELETE FROM app.rates WHERE price=9")
            db.execute("UPDATE app.rates SET price=6 WHERE zone='East'")
            await wait(db, OUTPUT, [("A17", 6)])
            assert calls == ["West", "East", "East"]

    asyncio.run(run())
