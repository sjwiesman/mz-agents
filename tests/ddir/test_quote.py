"""Exercise the bridge, DDIR server and SDK over a real WebSocket."""

import asyncio
from contextlib import asynccontextmanager
from typing import LiteralString

import psycopg
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows.ddir.bridge import install
from mz_workflows.ddir.engine import listen
from mz_workflows.sdk import worker
from tests.reference.db import scratch


class Order(BaseModel):
    boxes: int
    zone: str


class Rate(BaseModel):
    price: int


def quotes(calls: list):
    app = App("quote")
    orders = app.view("app.orders", "id", Order)
    rates = app.view("app.rates", "zone", Rate, readiness="app.coverage")

    @app.workflow(over=orders, reads=[rates])
    async def quote(ctx: Ctx, order: Order) -> int:
        rate = ctx.rows(rates).get(order.zone)
        calls.append((order.zone, rate.price if rate else None, ctx.read_at))
        return order.boxes * rate.price if rate else 0

    return app


def setup(db: psycopg.Connection):
    db.execute("CREATE SCHEMA app")
    db.execute("CREATE TABLE app.orders(id text, boxes int, zone text)")
    db.execute("CREATE TABLE app.rates(zone text, price int)")
    db.execute("CREATE TABLE app.coverage(ready bool)")
    db.execute("INSERT INTO app.coverage VALUES (true)")
    db.execute("INSERT INTO app.orders VALUES ('A17',3,'West')")
    db.execute("INSERT INTO app.rates VALUES ('West',4),('East',8)")


@asynccontextmanager
async def running(mz, app, workers=1, *, batch_size=128, extra=None):
    with scratch(mz) as db:
        setup(db)
        if extra:
            extra(db)
        install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with asyncio.timeout(40), listen(app, url, workers=workers) as addr:
            tasks = [asyncio.create_task(worker.serve(app, addr, batch_size=batch_size)) for _ in range(workers)]
            try:
                yield db
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


async def wait(db, query: LiteralString, expected):
    for _ in range(200):
        rows = db.execute(query).fetchall()
        if rows == expected:
            return
        await asyncio.sleep(0.05)
    raise AssertionError((query, rows, expected))


STATUS = "SELECT row_key,last_value,valid FROM mw.decision_status ORDER BY row_key"
OUTPUT = "SELECT row_key,value FROM mw.workflow_outputs ORDER BY row_key"


def test_quote(mz):
    async def run():
        calls = []
        async with running(mz, quotes(calls)) as db:
            await wait(db, OUTPUT, [("A17", 12)])
            db.execute("UPDATE app.rates SET price=5 WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", 15)])
            db.execute("UPDATE app.rates SET price=9 WHERE zone='East'")
            db.execute("INSERT INTO app.rates VALUES ('West',5)")
            await wait(db, STATUS, [("A17", 15, False)])
            await wait(db, OUTPUT, [])
            assert [v for _, v, _ in calls] == [4, 5]
            db.execute("DELETE FROM app.rates WHERE zone='West'")
            await wait(db, OUTPUT, [("A17", 0)])
            db.execute("UPDATE app.coverage SET ready=false")
            await wait(db, STATUS, [("A17", 0, False)])
            db.execute("INSERT INTO app.rates VALUES ('West',6)")
            db.execute("UPDATE app.coverage SET ready=true")
            await wait(db, OUTPUT, [("A17", 18)])
            db.execute("DELETE FROM app.orders")
            await wait(db, STATUS, [])
            await wait(db, OUTPUT, [])

    asyncio.run(run())


def test_delayed_fetch(mz, monkeypatch):
    async def run():
        entered = asyncio.Event()
        release = asyncio.Event()
        real = worker.evaluate
        calls = []

        async def delayed(app, invoke, exchange, read_at, batch_size):
            if not entered.is_set():
                entered.set()
                await release.wait()
            return await real(app, invoke, exchange, read_at, batch_size)

        monkeypatch.setattr(worker, "evaluate", delayed)
        async with running(mz, quotes(calls), 2) as db:
            await entered.wait()
            db.execute("UPDATE app.rates SET price=5 WHERE zone='West'")
            db.execute("INSERT INTO app.orders VALUES ('B',2,'West')")
            # B proves that the engine passed the change while A17 held a pin.
            await wait(db, OUTPUT, [("B", 10)])
            release.set()
            await wait(db, OUTPUT, [("A17", 15), ("B", 10)])
            assert [v for _, v, _ in calls] == [5, 4, 5]
            assert calls[1][2] < calls[0][2] <= calls[2][2]
            assert not db.execute("SELECT * FROM mw.obsolete WHERE kind='live' AND encoded='12'").fetchall()

    asyncio.run(run())


def test_idle_timer(mz):
    from datetime import UTC, datetime

    async def run():
        app = App("timer")
        orders = app.view("app.orders", "id", Order)
        pins = []
        due = []

        @app.workflow(over=orders)
        async def wake(ctx: Ctx, order: Order) -> int:
            pins.append(ctx.read_at)
            if not due:
                due.append(ctx.read_at + 500)
            await ctx.sleep_until(datetime.fromtimestamp(due[0] / 1000, UTC))
            return order.boxes

        async with running(mz, app) as db:
            await wait(db, OUTPUT, [("A17", 3)])
            assert len(pins) == 2 and pins[0] < due[0] <= pins[1]

    asyncio.run(run())


def test_closed_source_cuts():
    from mz_workflows.ddir.bridge import cuts
    from mz_workflows.ddir.codec import Update

    async def rows():
        yield 9, True, None, None, None, None
        yield 10, False, 1, "", "", ""
        yield 10, False, 1, "limit", "x", "4"
        yield 10, True, None, None, None, None
        yield 10, False, -1, "limit", "x", "8"
        yield 11, False, -1, "input", "order", "old"
        yield 12, True, None, None, None, None
        yield 12, True, None, None, None, None
        yield 2000, True, None, None, None, None

    async def run():
        async def events():
            async for stamp, progress, diff, source, key, payload in rows():
                yield stamp, progress, diff, "rows", source, key, payload, None, None, None

        stream = cuts(events())
        first = await anext(stream)
        assert first.time == 10
        assert first.rows == [("rows", Update(("limit", "x"), "4")), ("rows", Update(("limit", "x"), "8", -1))]
        second = await anext(stream)
        assert second.time == 11 and second.rows == [("rows", Update(("input", "order"), "old", -1))]
        idle = await anext(stream)
        assert idle.time == 1999 and not idle.rows

    asyncio.run(run())
