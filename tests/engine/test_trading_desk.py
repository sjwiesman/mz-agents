"""End-to-end admissions, votes and portfolio updates on the browser subscription."""

import asyncio
from dataclasses import replace

from aiohttp.test_utils import TestClient, TestServer
from psycopg.conninfo import make_conninfo

from examples.workflows.trading import app as trading, server
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import connect, submit
from tests.reference import cycle
from tests.reference.db import scratch


def test_desk(mz):
    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(120),
            cycle.running(url, trading.app, workers=2),
            await connect(url) as writer,
            TestClient(TestServer(server.application(url))) as client,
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

            def order(key, quantity, symbol="AAPL"):
                return server.Ticket(id=key * 32, symbol=symbol, quantity=quantity)

            await expect("position", "AAPL", price=22140)
            # The trader cannot set the price or choose to skip review.
            first = order("a", 1700)
            bad = await client.post("/api/orders", json={**first.model_dump(), "price": 1})
            assert bad.status == 400
            # Reverse physical order within one timestamp. Whichever AAPL
            # order goes first fits, but both cannot reserve their full size.
            second = order("b", 700)
            await submit(
                writer,
                replace(second.proposal(), ticket="b"),
                replace(first.proposal(), ticket="a"),
                order("c", -10, "MSFT").proposal(),
            )
            pending = await expect("trade", first.id, status="pending", price=22140)
            assert pending["deadline"] - pending["admitted"] == 60000
            await expect("trade", second.id, status="insufficient")
            await expect("position", "MSFT", shares=-10)
            held = 50000000 - 1700 * 22140
            await expect("position", "AAPL", buy=held, sell=50000000, shares=0)
            db.execute("INSERT INTO app.marks VALUES ('AAPL',1,23000)")
            await expect("position", "AAPL", price=23000, buy=held)

            path = "/api/approvals/" + pending["approval"]
            assert (await client.post(path, json={"approved": True})).status == 202
            await expect("trade", first.id, status="booked", price=22140, reviewer="Desk")
            await expect("position", "AAPL", shares=1700, buy=10900000, sell=89100000)
            assert (await client.post(path, json={"approved": False})).status == 409

            # Retrying the buy cannot create a second fill. Realized profit
            # uses the original fill price while the remainder marks to market.
            for ticket in (first, order("d", -100)):
                assert (await client.post("/api/orders", json=ticket.model_dump())).status == 202
            await expect("position", "AAPL", shares=1600, pnl=1600 * 860)
            await expect("portfolio", "total", realized=100 * 860)
            sale = order("e", -700)
            await submit(writer, sale.proposal())
            review = await expect("trade", sale.id, status="pending")
            rejected = await client.post("/api/approvals/" + review["approval"], json={"approved": False})
            assert rejected.status == 202
            await expect("trade", sale.id, status="rejected")
            await expect("position", "AAPL", sell=86800000)
            assert rows["trade", second.id]["status"] == "insufficient"

    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        server.setup(db)
        install(db, trading.app)
        trading.script(db, "outputs.sql")
        asyncio.run(run(db))
