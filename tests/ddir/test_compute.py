"""A compute can do whatever a workflow can, and still runs again on its own."""

import asyncio
from datetime import UTC, datetime

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, EffectFailed, Iteration, Live, Stop
from mz_workflows.sdk.app import Compute
from tests.ddir.test_quote import OUTPUT, Order, Rate, running, wait


def booking(name: str):
    app = App(name)
    log = []

    @app.action(key="self")
    async def hold(target: str) -> str:
        log.append(f"hold {target}")
        return target

    @hold.undo
    async def release(receipt: str) -> None:
        log.append(f"release {receipt}")

    @app.action(key="self")
    async def book(target: str) -> str:
        log.append(f"book {target}")
        if target == "full":
            raise EffectFailed("full")
        return target

    return app, app.view("app.orders", "id", Order), app.view("app.rates", "zone", Rate), hold, book, log


async def settled(log, expected):
    async with asyncio.timeout(10):
        while sorted(log) != sorted(expected):
            await asyncio.sleep(0.02)
    log.clear()


def test_a_hold_changes_while_the_answer_stays(mz):
    """The compute repairs its own hold. The caller sees an equal answer and does not run."""

    async def run():
        app, orders, rates, hold, _, log = booking("holds")
        runs = []

        @app.compute(uses=[rates], maintain=[hold])
        async def desk(ctx: Ctx, zone: str) -> bool:
            runs.append("desk")
            rate = ctx.rows(rates).get(zone)
            assert rate
            await ctx.maintain(hold, f"{zone}/{rate.price}")
            return True

        @app.workflow(over=orders, uses=[desk], maintain=[hold])
        async def plan(ctx: Ctx, order: Order) -> int:
            runs.append("plan")
            return int(await ctx.call(desk, order.zone)) if order.boxes else 0

        async with running(mz, app) as db:
            await wait(db, OUTPUT, [("A17", 1)])
            await settled(log, ["hold West/4"])
            runs.clear()
            db.execute("UPDATE app.rates SET price=5 WHERE zone='West'")
            await settled(log, ["hold West/5", "release West/4"])
            await wait(db, OUTPUT, [("A17", 1)])
            assert set(runs) == {"desk"}
            # The caller stops calling, so what the compute held goes away.
            db.execute("UPDATE app.orders SET boxes=0")
            await wait(db, OUTPUT, [("A17", 0)])
            await settled(log, ["release West/5"])
            db.execute("UPDATE app.orders SET boxes=3")
            await settled(log, ["hold West/5"])
            db.execute("DELETE FROM app.orders")
            await settled(log, ["release West/5"])

    asyncio.run(run())


nested, nested_orders, nested_rates, _, nested_book, nested_log = booking("commits")


@nested.loop(commit=[nested_book])
async def attempt(ctx: Ctx, i: int, state: str, target: str) -> Iteration[str]:
    try:
        return Stop(await ctx.commit(nested_book, target))
    except EffectFailed as exc:
        return Stop(f"refused: {exc}")


@nested.compute(uses=[attempt], commit=[nested_book])
async def inner(ctx: Ctx, target: str) -> str:
    return await ctx.loop(attempt, init="", inputs=target)


@nested.compute(uses=[nested_rates, inner], commit=[nested_book])
async def outer(ctx: Ctx, zone: str) -> str:
    rate = ctx.rows(nested_rates).get(zone)
    return await ctx.call(inner, "full" if rate and rate.price > 5 else zone)


@nested.workflow(over=nested_orders, uses=[outer], commit=[nested_book])
async def nested_plan(ctx: Ctx, order: Order) -> str:
    return await ctx.call(outer, order.zone)


def test_commit_refusal_and_nesting(mz):
    """A commit two calls and a loop deep happens once, stays, and can be refused."""

    async def run():
        async with running(mz, nested, 2) as db:
            await wait(db, OUTPUT, [("A17", "West")])
            db.execute("UPDATE app.rates SET price=9 WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", "refused: full")])
            db.execute("UPDATE app.rates SET price=4 WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", "West")])
            assert nested_log == ["book West", "book full"]

    asyncio.run(run())


def test_sleep_inside_a_compute(mz):
    """What was asked for before the sleep starts at once, and the caller waits for the answer."""

    async def run():
        app, orders, rates, hold, _, log = booking("sleeps")

        @app.compute(uses=[rates], maintain=[hold])
        async def grace(ctx: Ctx, zone: str) -> int:
            ctx.maintain(hold, zone)
            rate = ctx.rows(rates).get(zone)
            assert rate
            if rate.price == 4:
                await ctx.sleep_until(datetime.fromtimestamp(ctx.read_at / 1000 + 3600, UTC))
            return rate.price

        @app.workflow(over=orders, uses=[grace], maintain=[hold])
        async def plan(ctx: Ctx, order: Order) -> int:
            return await ctx.call(grace, order.zone)

        async with running(mz, app) as db:
            await settled(log, ["hold West"])
            assert db.execute(OUTPUT).fetchall() == []
            db.execute("UPDATE app.rates SET price=7 WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", 7)])
            assert log == []

    asyncio.run(run())


def test_freeze_inside_a_compute_and_of_one_that_sleeps(mz):
    async def run():
        app, orders, rates, *_ = booking("freezes")
        due = []

        @app.compute(uses=[rates])
        async def later(ctx: Ctx, zone: str) -> int:
            if not due:
                due.append(ctx.read_at + 300)
            await ctx.sleep_until(datetime.fromtimestamp(due[0] / 1000, UTC))
            rate = ctx.rows(rates).get(zone)
            assert rate
            return rate.price

        @app.compute(uses=[rates, later])
        async def quote(ctx: Ctx, zone: str) -> int:
            rate = ctx.rows(rates).get(zone)
            assert rate
            return rate.price * 10 + await ctx.freeze(later, zone)

        @app.workflow(over=orders, uses=[quote])
        async def plan(ctx: Ctx, order: Order) -> int:
            return await ctx.call(quote, order.zone)

        async with running(mz, app) as db:
            await wait(db, OUTPUT, [("A17", 44)])
            db.execute("UPDATE app.rates SET price=9 WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", 94)])

    asyncio.run(run())


class Stock(BaseModel):
    sku: str
    units: Live


class Request(BaseModel):
    id: str
    boxes: int


class Reservation(BaseModel):
    order: str
    units: int


def test_allocation_inside_a_compute(mz):
    """The engine settles it, a short pool refuses it, and new stock runs it again."""

    def stock(db):
        db.execute("CREATE TABLE app.stock(sku text, units int)")
        db.execute("INSERT INTO app.stock VALUES ('box',4)")

    async def run():
        app = App("stock")
        orders = app.view("app.orders", "id", Request)
        pool = app.pool("stock", over=app.view("app.stock", "sku", Stock), limit="units")

        @app.allocation(key="order")
        def reserve(r: Reservation):
            yield pool.take("box", r.units)

        @app.compute(maintain=[reserve])
        async def held(ctx: Ctx, order: str, units: int) -> bool:
            try:
                await ctx.maintain(reserve, Reservation(order=order, units=units))
                return True
            except EffectFailed:
                return False

        @app.workflow(over=orders, uses=[held], maintain=[reserve])
        async def plan(ctx: Ctx, order: Request) -> str:
            return "reserved" if await ctx.call(held, order.id, order.boxes) else "short"

        async with running(mz, app, extra=stock) as db:
            await wait(db, OUTPUT, [("A17", "reserved")])
            db.execute("INSERT INTO app.orders VALUES ('B',3,'West')")
            await wait(db, OUTPUT, [("A17", "reserved"), ("B", "short")])
            db.execute("UPDATE app.stock SET units=6")
            await wait(db, OUTPUT, [("A17", "reserved"), ("B", "reserved")])
            db.execute("DELETE FROM app.orders WHERE id='B'")
            await wait(db, OUTPUT, [("A17", "reserved")])
            db.execute("INSERT INTO app.orders VALUES ('C',3,'West')")
            await wait(db, OUTPUT, [("A17", "reserved"), ("C", "reserved")])

    asyncio.run(run())


@pytest.mark.parametrize("batch_size", [128, 2])
def test_a_compute_calls_itself(mz, batch_size):
    """Each level is its own question. A small budget ends a run early and a later one goes on."""

    async def run():
        app, orders, rates, *_ = booking("recursive")
        runs = []

        async def climb(ctx: Ctx, n: int) -> int:
            runs.append(n)
            if n == 0:
                rate = ctx.rows(rates).get("West")
                assert rate
                return rate.price
            return n + await ctx.call(climbing, n - 1)

        climbing = app._register(Compute, None, [rates], recursive=True)(climb)

        @app.workflow(over=orders, uses=[climbing])
        async def plan(ctx: Ctx, order: Order) -> int:
            return await ctx.call(climbing, 5)

        async with running(mz, app, batch_size=batch_size) as db:
            await wait(db, OUTPUT, [("A17", 19)])
            db.execute("UPDATE app.rates SET price=5 WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", 20)])
            assert set(runs) == set(range(6))

    asyncio.run(run())


def test_many_calls_continue_across_runs(mz):
    """The budget ends a run inside a nested call too. Nothing that finished runs again."""

    async def run():
        app, orders, *_ = booking("fanout")
        runs = []

        @app.compute()
        async def leaf(ctx: Ctx, n: int) -> int:
            runs.append(n)
            return n

        @app.compute(uses=[leaf])
        async def group(ctx: Ctx, n: int) -> int:
            return sum([await ctx.call(leaf, n * 10 + i) for i in range(10)])

        @app.workflow(over=orders, uses=[group])
        async def plan(ctx: Ctx, order: Order) -> int:
            return sum([await ctx.call(group, n) for n in range(4)])

        async with running(mz, app, 2, batch_size=16) as db:
            await wait(db, OUTPUT, [("A17", sum(range(40)))])
            assert sorted(runs) == list(range(40))

    asyncio.run(run())
