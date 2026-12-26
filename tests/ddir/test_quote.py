"""Exercise the bridge, DDIR server and SDK over a real WebSocket."""

import asyncio
from contextlib import asynccontextmanager
from typing import LiteralString

import psycopg
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows.sdk import worker
from mz_workflows_runtime.bridge import Cut, cuts
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.deployment import install, load, registration
from mz_workflows_runtime.engine import listen
from mz_workflows_runtime.identities import RuleFact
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

    @app.workflow(over=orders, uses=[rates])
    async def quote(ctx: Ctx, order: Order) -> int:
        rate = ctx.read(rates, order.zone)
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
        install(db, app.build_artifact())
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with asyncio.timeout(40), listen(url, workers=workers) as addr:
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
        real = worker._job
        calls = []

        async def delayed(*args):
            if not entered.is_set():
                entered.set()
                await release.wait()
            await real(*args)

        monkeypatch.setattr(worker, "_job", delayed)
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
    async def events():
        yield 9, True, None, None, None, None, None, None, None, None
        yield 10, False, 1, "rows", "", "", "", None, None, None
        yield 10, False, 1, "rows", "limit", "x", "4", None, None, None
        yield 10, True, None, None, None, None, None, None, None, None
        yield 10, False, -1, "rows", "limit", "x", "8", None, None, None
        yield 11, False, -1, "facts", "limit", "x", "", "units", 8, None
        yield 11, False, 2, "labels", "votes", "x", "{}", "yes", None, None
        yield 11, False, 1, "members", "page", "a", "x", None, 1, 1
        yield 11, False, -1, "rows", "input", None, "blocked", None, None, None
        yield 12, True, None, None, None, None, None, None, None, None
        yield 12, True, None, None, None, None, None, None, None, None
        yield 2000, True, None, None, None, None, None, None, None, None

    async def run():
        initial = tuple(registration(load(quotes([]).build_artifact())))
        assert initial == (
            ("bindings", Update("app.orders", ("quote", "@quote"))),
            ("constants", Update(RuleFact.UNIT(), 1)),
        )
        stream = cuts(events(), initial)
        first = await anext(stream)
        assert first.time == 10
        assert first.rows == [
            *initial,
            ("rows", Update(("limit", "x"), "4")),
            ("rows", Update(("limit", "x"), "8", -1)),
        ]
        second = await anext(stream)
        assert second.time == 11
        assert second.rows == [
            ("facts", Update(("limit", "x"), ("units", 8), -1)),
            ("labels", Update(("votes", "x"), ("yes", "{}"), 2)),
            ("members", Update(("page", "a"), ("x", 1, 1))),
            ("blocked_sources", Update("input", (), -1)),
        ]
        idle = await anext(stream)
        assert idle.time == 1999 and not idle.rows

    asyncio.run(run())


def test_empty_snapshot_registration():
    async def events():
        yield 50, False, 1, "rows", "", "", "", None, None, None
        yield 80, True, None, None, None, None, None, None, None, None
        yield 82, True, None, None, None, None, None, None, None, None

    async def run():
        initial = tuple(registration(load(quotes([]).build_artifact())))
        stream = cuts(events(), initial)
        assert await anext(stream) == Cut(79, list(initial))
        assert await anext(stream) == Cut(81, [])
        await stream.aclose()

    asyncio.run(run())


def test_disconnect_discards_staged_facts(mz):
    import pytest
    from websockets.asyncio.client import connect
    from websockets.exceptions import ConnectionClosed

    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from mz_workflows_contracts.protocol.session import MAX_BATCH, VERSION, decode, reply

    async def run():
        app = quotes([])
        with scratch(mz) as db:
            setup(db)
            install(db, app.build_artifact())
            url = make_conninfo(mz, dbname=db.info.dbname)
            disconnected = False
            try:
                async with listen(url) as addr:
                    async with connect(addr) as old:
                        await old.send(pb.Frame(hello=pb.Hello(manifest=app.fingerprint)).SerializeToString())
                        with pytest.raises(ConnectionClosed) as error:
                            await old.recv()
                        assert error.value.rcvd and error.value.rcvd.code == 1008
                    async with connect(addr) as socket:
                        hello = pb.Hello(version=VERSION, manifest=app.fingerprint)
                        await socket.send(pb.Frame(hello=hello).SerializeToString())
                        pin = decode(await socket.recv(), "invoke")
                        read = pb.Fact(fetch=pb.Fetch(fn="quote", source="app.rates", key="West"))
                        await socket.send(reply(pin, batch=pb.Batch(first=1, facts=[read])))
                        ref = decode(await socket.recv(), "values", pin=pin).values.read_id
                        batch = pb.Batch(first=2, facts=[pb.Fact(reread=ref)] * (MAX_BATCH - 1) + [read])
                        await socket.send(reply(pin, batch=batch))
                        decode(await socket.recv(), "values", pin=pin)
                    await asyncio.sleep(5)
            except* ConnectionClosed:
                disconnected = True
            assert disconnected
            assert db.execute(OUTPUT).fetchall() == []

    asyncio.run(run())
