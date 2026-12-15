import asyncio

import psycopg
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Ctx
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import install
from mz_workflows.sdk.worker import serve
from tests.reference.db import scratch


class Invoice(BaseModel):
    po: str
    qty: int


class Receipt(BaseModel):
    qty: int


def invoice_app(calls: list[str], *, direct: bool = False) -> App:
    app = App("test")
    invoices = app.view("app.invoices", "id", Invoice)
    receipts = app.view("app.receipts", "po", Receipt)

    @app.compute(reads=[receipts])
    async def fully_received(ctx: Ctx, po: str, qty: int) -> bool:
        receipt = ctx.rows(receipts).get(po)
        calls.append("helper")
        return receipt is not None and receipt.qty >= qty

    @app.workflow(over=invoices, calls=[fully_received], reads=[receipts] if direct else [])
    async def review(ctx: Ctx, invoice: Invoice) -> str:
        ok = await ctx.compute(fully_received, invoice.po, invoice.qty)
        if direct:
            ctx.rows(receipts).get(invoice.po)
        calls.append("review")
        return "matched" if ok else "short"

    @app.workflow(over=invoices, reads=[review])
    async def report(ctx: Ctx, invoice: Invoice) -> str:
        return ctx.rows(review)["i"]

    @app.workflow(over=invoices, reads=[report])
    async def notify(ctx: Ctx, invoice: Invoice) -> str:
        return ctx.rows(report)["i"]

    return app


def setup(db: psycopg.Connection, app: App) -> None:
    db.execute("CREATE SCHEMA app")
    db.execute("CREATE TABLE app.invoices (id text, po text, qty int)")
    db.execute("CREATE TABLE app.events (po text, qty int)")
    db.execute("CREATE VIEW app.receipts AS SELECT po, sum(qty)::int qty FROM app.events GROUP BY po")
    db.execute("INSERT INTO app.invoices VALUES ('i','a',10)")
    db.execute("INSERT INTO app.events VALUES ('a',4)")
    install(db, app)


async def settle(db: psycopg.Connection, worker: asyncio.Task) -> None:
    async with asyncio.timeout(12):
        while db.execute("SELECT * FROM work").fetchall():
            if worker.done():
                worker.result()
                raise AssertionError("worker exited")
            await asyncio.sleep(0.02)


def test_read_path(mz: str) -> None:
    asyncio.run(run_invoice(mz))


async def run_invoice(mz: str) -> None:
    calls: list[str] = []
    app = invoice_app(calls)
    with scratch(mz) as db:
        setup(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with listen(app, url) as ws:
            worker = asyncio.create_task(serve(app, ws))
            await settle(db, worker)
            assert calls == ["helper", "review"]
            assert db.execute("SELECT value FROM workflow_outputs").fetchall() == [("short",)] * 3
            calls.clear()
            db.execute("INSERT INTO app.events VALUES ('a',1)")
            assert db.execute("SELECT valid FROM decision_status").fetchall() == [(False,)] * 3
            await settle(db, worker)
            assert calls == ["helper"]
            calls.clear()
            db.execute("INSERT INTO app.events VALUES ('a',5)")
            await settle(db, worker)
            assert calls == ["helper", "review"]
            assert db.execute("SELECT value FROM workflow_outputs").fetchall() == [("matched",)] * 3
        await worker


def test_restart_with_direct_parent_dependency(mz: str) -> None:
    async def run():
        import pytest
        from websockets.asyncio.client import connect
        from websockets.exceptions import ConnectionClosedError

        from mz_workflows.protocol import runtime_pb2 as pb
        from mz_workflows.protocol.session import decode

        calls: list[str] = []
        app = invoice_app(calls, direct=True)
        with scratch(mz) as db:
            setup(db, app)
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with listen(app, url) as ws:
                async with connect(ws) as socket:
                    await socket.send(pb.Frame(hello=pb.Hello(manifest="old")).SerializeToString())
                    with pytest.raises(ConnectionClosedError, match="manifest mismatch"):
                        await socket.recv()
                async with connect(ws) as socket:
                    await socket.send(pb.Frame(hello=pb.Hello(manifest=app.manifest)).SerializeToString())
                    pin = decode(await asyncio.wait_for(socket.recv(), 10), "invoke")
                    assert pin.read_at and pin.id
                assert not db.execute("SELECT * FROM workflow_outputs").fetchall()
                worker = asyncio.create_task(serve(invoice_app(calls, direct=True), ws))
                await settle(db, worker)
            await worker
            calls.clear()
            db.execute("INSERT INTO app.events VALUES ('a',1)")
            async with listen(app, url) as ws:
                worker = asyncio.create_task(serve(invoice_app(calls, direct=True), ws))
                await settle(db, worker)
                assert calls == ["helper", "review"]
            await worker

    asyncio.run(run())


def test_writes_during_pin_and_before_publication(mz: str, monkeypatch) -> None:
    from mz_workflows.runtime import engine

    async def run():
        app = App("races")
        invoices = app.view("app.invoices", "id", Invoice)
        receipts = app.view("app.receipts", "po", Receipt)
        seen = []
        recorded = []
        with scratch(mz) as db:

            @app.workflow(over=invoices, reads=[receipts])
            async def review(ctx: Ctx, invoice: Invoice) -> int:
                left = ctx.rows(receipts)[invoice.po]
                if not seen:
                    seen.append(left.qty)
                    db.execute("INSERT INTO app.events VALUES ('a',1),('b',1)")
                right = ctx.rows(receipts)["b"]
                assert left.qty == right.qty
                return right.qty

            original = engine.submit

            async def raced(conn, proposal):
                import json

                await original(conn, proposal)
                recorded.append(json.loads(proposal.writes["nodes", proposal.ticket])[-1]["result"])
                if len(recorded) == 2:
                    db.execute("INSERT INTO app.events VALUES ('a',5),('b',5)")
                assert not db.execute("SELECT * FROM workflow_outputs").fetchall()

            monkeypatch.setattr(engine, "submit", raced)
            setup(db, app)
            db.execute("INSERT INTO app.events VALUES ('b',4)")
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with listen(app, url) as ws:
                worker = asyncio.create_task(serve(app, ws))
                await settle(db, worker)
                assert recorded == ["4", "5", "10"]
                assert db.execute("SELECT value FROM workflow_outputs").fetchall() == [(10,)]
            await worker

    asyncio.run(run())


def test_helper_discovers_unavailable_input(mz: str) -> None:
    async def run():
        app = App("partial")
        invoices = app.view("app.invoices", "id", Invoice)
        totals = app.view("app.receipts", "po", Receipt)
        details = app.view("app.details", "po", Receipt, readiness="app.ready")

        @app.compute(reads=[totals, details])
        async def helper(ctx: Ctx, po: str) -> int:
            qty = ctx.rows(totals)[po].qty
            return qty if qty < 5 else ctx.rows(details)[po].qty

        @app.workflow(over=invoices, calls=[helper])
        async def root(ctx: Ctx, invoice: Invoice) -> int:
            return await ctx.compute(helper, invoice.po)

        with scratch(mz) as db:
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.invoices (id text, po text, qty int)")
            db.execute("CREATE TABLE app.events (po text, qty int)")
            db.execute("CREATE VIEW app.receipts AS SELECT po,sum(qty)::int qty FROM app.events GROUP BY po")
            db.execute("CREATE VIEW app.details AS SELECT 'a'::text po, 42 qty")
            db.execute("CREATE TABLE app.ready (ready bool)")
            db.execute("INSERT INTO app.invoices VALUES ('i','a',10)")
            db.execute("INSERT INTO app.events VALUES ('a',4)")
            install(db, app)
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with listen(app, url) as ws:
                worker = asyncio.create_task(serve(app, ws))
                await settle(db, worker)
                db.execute("INSERT INTO app.events VALUES ('a',1)")
                await settle(db, worker)
                assert db.execute("SELECT last_value FROM decision_status").fetchall() == [(4,)]
                assert not db.execute("SELECT value FROM workflow_outputs").fetchall()
                assert db.execute("SELECT valid FROM decision_status").fetchall() == [(False,)]
                db.execute("INSERT INTO app.ready VALUES (true)")
                await settle(db, worker)
                assert db.execute("SELECT value FROM workflow_outputs").fetchall() == [(42,)]
                assert db.execute("SELECT valid FROM decision_status").fetchall() == [(True,)]
            await worker

    asyncio.run(run())


def test_readiness_withdrawal_and_successful_null(mz: str) -> None:
    async def run():
        app = App("null")
        invoices = app.view("app.invoices", "id", Invoice, readiness="app.ready")
        keys = app.view("app.keys", "id", Invoice)

        @app.workflow(over=invoices)
        async def review(ctx: Ctx, invoice: Invoice) -> str | None:
            return None

        @app.workflow(over=keys, reads=[review])
        async def reader(ctx: Ctx, invoice: Invoice) -> str:
            return "null" if ctx.rows(review).get("i", "absent") is None else "absent"

        with scratch(mz) as db:
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.stages (seq int, ready bool, present bool)")
            db.execute("CREATE VIEW app.head AS SELECT * FROM app.stages ORDER BY seq DESC LIMIT 1")
            db.execute("CREATE VIEW app.ready AS SELECT ready FROM app.head")
            db.execute("CREATE VIEW app.keys AS SELECT 'i'::text id, 'a'::text po, 10 qty")
            db.execute("CREATE VIEW app.invoices AS SELECT k.* FROM app.keys k,app.head h WHERE h.present")
            db.execute("INSERT INTO app.stages VALUES (1,true,true)")
            install(db, app)
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with listen(app, url) as ws:
                worker = asyncio.create_task(serve(app, ws))

                def values():
                    return db.execute("SELECT workflow,encoded FROM workflow_outputs ORDER BY workflow").fetchall()

                await settle(db, worker)
                published = [("reader", '"null"'), ("review", "null")]
                assert values() == published
                db.execute("INSERT INTO app.stages VALUES (2,false,false)")
                assert not values()
                assert db.execute("SELECT valid FROM decision_status").fetchall() == [(False,)] * 2
                assert not db.execute("SELECT * FROM work").fetchall()
                db.execute("INSERT INTO app.stages VALUES (3,true,false)")
                await settle(db, worker)
                assert values() == [("reader", '"absent"')]
                db.execute("INSERT INTO app.stages VALUES (4,true,true)")
                await settle(db, worker)
                assert values() == published
            await worker

    asyncio.run(run())
