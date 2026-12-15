"""End-to-end admissions, votes and portfolio updates on the browser subscription."""

import asyncio

from aiohttp.test_utils import TestClient, TestServer
from psycopg.conninfo import make_conninfo

from examples.workflows.trading import app as trading, schema, server
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import Proposal, connect, feed, submit
from tests.engine.test_effects import connection
from tests.engine.test_local_actions import Lab
from tests.reference import cycle
from tests.reference.db import scratch


def test_desk(mz):
    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        symbols = {s for (s,) in db.execute("SELECT symbol FROM sim.quotes")}
        async with (
            asyncio.timeout(120),
            cycle.running(url, trading.app, workers=2),
            TestClient(TestServer(server.application(url, symbols))) as client,
            client.ws_connect("/live") as ws,
        ):
            rows = {}

            async def expect(kind, key, **values):
                # The browser only replaces a row once its timestamp closes.
                while not values.items() <= rows.get((kind, key), {}).items():
                    batch = await ws.receive_json(timeout=45)
                    for scope, k, data in batch["changes"]:
                        if data is None:
                            rows.pop((scope, k), None)
                        else:
                            rows[scope, k] = data
                return rows[kind, key]

            def order(key, quantity, symbol="ACME"):
                return server.Ticket(id=key * 32, symbol=symbol, quantity=quantity)

            await expect("position", "ACME", price=22140)
            # The trader cannot set the price or choose to skip review.
            first = order("a", 1700)
            bad = await client.post("/api/orders", json={**first.model_dump(), "price": 1})
            assert bad.status == 400
            # Reverse physical order within one timestamp. Whichever ACME
            # order goes first fits, but both cannot reserve their full size.
            second = order("b", 700)
            db.execute(
                """
                INSERT INTO sim.orders VALUES
                    (%s, 'ACME', 700, 10), (%s, 'ACME', 1700, 10), ('other', 'ZED', -10, 20)
            """,
                (second.id, first.id),
            )
            pending = await expect("trade", first.id, status="pending", price=22140, requested=10)
            assert pending["deadline"] - pending["admitted"] == 60000
            await expect("trade", second.id, status="insufficient")
            await expect("position", "ZED", shares=-10)
            held = 50000000 - 1700 * 22140
            await expect("position", "ACME", buy=held, sell=50000000, shares=0)
            db.execute("INSERT INTO sim.ticks VALUES ('ACME',1,23000)")
            await expect("position", "ACME", price=23000, buy=held)

            path = "/api/approvals/" + pending["approval"]
            assert (await client.post(path, json={"approved": True})).status == 202
            await expect("trade", first.id, status="booked", price=22140, reviewer="Desk")
            await expect("position", "ACME", shares=1700, buy=10900000, sell=89100000)
            assert (await client.post(path, json={"approved": False})).status == 202

            # Retrying the buy cannot create a second fill. Realized profit
            # uses the original fill price while the remainder marks to market.
            for ticket in (first, order("d", -100)):
                assert (await client.post("/api/orders", json=ticket.model_dump())).status == 202
            await expect("position", "ACME", shares=1600, pnl=1600 * 860)
            await expect("portfolio", "total", realized=100 * 860)
            sale = order("e", -700)
            assert (await client.post("/api/orders", json=sale.model_dump())).status == 202
            review = await expect("trade", sale.id, status="pending")
            rejected = await client.post("/api/approvals/" + review["approval"], json={"approved": False})
            assert rejected.status == 202
            await expect("trade", sale.id, status="rejected")
            await expect("position", "ACME", sell=86800000)
            assert rows["trade", second.id]["status"] == "insufficient"

    def setup(db):
        schema.script(db, "simulation.sql")
        db.execute("""
            INSERT INTO sim.listings VALUES
                ('ACME', 'Acme', 22140, 23000, 50000000, 10000000, 60000),
                ('ZED', 'Zed', 42360, 42800, 50000000, 10000000, 60000)
        """)
        schema.inputs(db)

    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        install(db, trading.app, setup=setup)
        schema.script(db, "outputs.sql")
        asyncio.run(run(db))


def test_delayed_relay(mz):
    """An on-time row can win after the only visible candidate is expiry."""

    def setup(db):
        schema.script(db, "simulation.sql")
        db.execute("""
            INSERT INTO sim.listings VALUES
                ('A', 'Alpha', 1, 1, 100, 40, 6000),
                ('B', 'Beta', 1, 1, 100, 40, 6000)
        """)
        db.execute("INSERT INTO sim.orders VALUES ('a','A',50,1), ('b','B',50,1)")
        schema.inputs(db)

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(90),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(trading.app) as socket,
        ):
            t = Lab(db, trading.app, writer, stream, socket, [])
            await t.advance()
            await t.drain()
            ids = dict(t.rows("SELECT id, admission_id FROM app.pending_trades"))
            # Stop advancing the relay. Application SQL rejects the first
            # vote on B and breaks the same-time tie on A by vote ID.
            db.execute(
                """
                INSERT INTO sim.reviews VALUES
                    (%s, '02', 'second', false, true),
                    (%s, '01', 'first', true, true),
                    (%s, '03', 'unauthorized', true, false)
            """,
                (ids["a"], ids["a"], ids["b"]),
            )
            assert t.rows("SELECT reviewer FROM app.trade_resolutions") == [("first",)]
            while t.rows("SELECT count(*) FROM app.trade_resolutions WHERE outcome='expired'") != [(2,)]:
                await asyncio.sleep(0.1)
            db.execute("INSERT INTO sim.reviews VALUES (%s, '04', 'late', true, true)", (ids["b"],))
            assert not t.rows("SELECT * FROM final_outputs")
            assert t.balances()["A/buy"] == t.balances()["B/buy"] == 50

            await submit(writer, Proposal("barrier", 0, {("test", "end"): "null"}))
            while "barrier" not in dict(await t.advance()):
                pass
            assert t.rows("""
                SELECT id, status, reviewer, completed_at < deadline
                FROM app.trades ORDER BY id
            """) == [("a", "booked", "first", True), ("b", "expired", None, False)]
            assert t.balances() == {"A/buy": 50, "A/sell": 150, "B/buy": 100, "B/sell": 100}

    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        install(db, trading.app, setup=setup)
        schema.script(db, "outputs.sql")
        asyncio.run(run(db))
