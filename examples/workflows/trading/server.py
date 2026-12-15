"""Local, single-user trading simulation. The browser plays both desk roles."""

import argparse
import asyncio
import random
import time
from collections import defaultdict
from pathlib import Path
from uuid import uuid4

import psycopg
from aiohttp import web
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from examples.sandbox import sandbox
from examples.workflows.trading import app as trading, schema
from mz_workflows.runtime.cycle import checkpoint
from mz_workflows.runtime.maintenance import maintain
from mz_workflows.runtime.prefix import append, connect

WEB = Path(__file__).with_name("web")
INTERVAL = 5


type Quotes = dict[str, tuple[int, int]]


def setup(db: psycopg.Connection) -> None:
    schema.simulate(db, "desk.sql")


class Ticket(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    id: str = Field(pattern="^[0-9a-f]{32}$")
    symbol: str
    quantity: int = Field(ge=-1_000_000, le=1_000_000)


class Vote(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    approved: bool


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def history(quotes: Quotes, end: int):
    """Generate 15 minutes of indicative quotes ending at each opening mark."""
    steps = 900 // INTERVAL
    rng = random.Random(53)
    for symbol, (reference, target) in quotes.items():
        walk = [0.0]
        for _ in range(steps):
            walk.append(walk[-1] + rng.gauss(0, reference * 0.00125))
        correction = target - reference - walk[-1]
        for i, value in enumerate(walk):
            yield symbol, end - (steps - i) * INTERVAL * 1000, round(reference + value + correction * i / steps)


async def start_quotes(url: str) -> Quotes:
    # Read the simulator's reference data once. Keep the reference marks
    # until the live workflow has processed all opening orders.
    async with await connect(url) as db:
        rows = await db.execute("SELECT symbol, reference_price, target_price FROM sim.quotes ORDER BY symbol")
        quotes = {symbol: (reference, target) for symbol, reference, target in await rows.fetchall()}
        async with asyncio.timeout(90):
            while True:
                result = await db.execute("SELECT id FROM app.trades WHERE status='requested' LIMIT 1")
                if not await result.fetchone():
                    break
                await asyncio.sleep(0.2)
        await db.execute("SET search_path=sim")
        await append(db, "ticks", history(quotes, now_ms()))
        return quotes


async def market(url: str, quotes: Quotes):
    rng = random.Random(21)
    prices = {symbol: target for symbol, (_, target) in quotes.items()}
    async with await connect(url) as db:
        await db.execute("SET search_path=sim")
        while True:
            await asyncio.sleep(INTERVAL)
            stamp = now_ms()
            for symbol, price in prices.items():
                anchor = quotes[symbol][1]
                prices[symbol] = max(1, round(price + (anchor - price) * 0.02 + rng.gauss(0, anchor * 0.001)))
            await append(db, "ticks", ((s, stamp, p) for s, p in prices.items()))


async def compact(url: str):
    async with await connect(url) as db:
        while True:
            await asyncio.sleep(60)
            await checkpoint(db)
            while await maintain(db):
                await asyncio.sleep(0)


async def stream(url: str, ws: web.WebSocketResponse):
    """Send replacements together once the frontier closes their timestamp."""
    pending = defaultdict(list)
    async with await connect(url) as db:
        changes = db.cursor().stream("SUBSCRIBE app.feed WITH (SNAPSHOT=true, PROGRESS)")
        async for stamp, progress, diff, kind, key, data in changes:
            if not progress:
                pending[int(stamp)].append((diff, kind, key, data))
                continue
            for epoch in sorted(t for t in pending if t < stamp):
                batch = sorted(pending.pop(epoch), key=lambda row: row[0])
                await ws.send_json({"now": now_ms(), "changes": [(k, i, d if w > 0 else None) for w, k, i, d in batch]})


def application(url: str, symbols: set[str]):
    routes = web.RouteTableDef()

    @routes.get("/")
    @routes.get("/{asset:desk.js|desk.css}")
    async def page(request):
        return web.FileResponse(WEB / request.match_info.get("asset", "index.html"))

    @routes.get("/live")
    async def live(request):
        ws = web.WebSocketResponse(heartbeat=20)
        await ws.prepare(request)
        async with asyncio.TaskGroup() as tasks:
            sender = tasks.create_task(stream(url, ws))
            try:
                async for _ in ws:
                    pass
            finally:
                sender.cancel()
        return ws

    @routes.post("/api/orders")
    async def place(request):
        order = Ticket.model_validate_json(await request.read())
        if order.symbol not in symbols or not order.quantity:
            raise web.HTTPBadRequest(text="Invalid symbol or quantity")
        # This endpoint plays the upstream order service in the local demo.
        # The source supplies the timestamp. Only the workflow can book it.
        async with await connect(url) as db:
            await db.execute(
                "INSERT INTO sim.orders (id, symbol, quantity) VALUES (%s, %s, %s)",
                (order.id, order.symbol, order.quantity),
            )
        return web.json_response({"id": order.id}, status=202)

    @routes.post("/api/approvals/{approval}")
    async def vote(request):
        answer = Vote.model_validate_json(await request.read())
        async with await connect(url) as db:
            # Acknowledgement only confirms the write. The live trade row
            # shows which eligible vote or timeout actually won.
            await db.execute(
                "INSERT INTO sim.reviews VALUES (%s, %s, 'Desk', %s, true)",
                (request.match_info["approval"], uuid4().hex, answer.approved),
            )
        return web.Response(status=202)

    @web.middleware
    async def validate(request, handler):
        if request.headers.get("Origin", str(request.url.origin())) != str(request.url.origin()):
            raise web.HTTPForbidden()
        if request.method == "POST" and request.content_type != "application/json":
            raise web.HTTPUnsupportedMediaType()
        try:
            return await handler(request)
        except (ValidationError, ValueError) as error:
            raise web.HTTPBadRequest(text="Invalid order or review") from error

    app = web.Application(middlewares=[validate], client_max_size=4096)
    app.add_routes(routes)
    return app


async def serve(port: int):
    async with sandbox(trading.app, setup, workers=2) as demo:
        schema.script(demo.db, "outputs.sql")
        url = demo.db.info.dsn
        quotes = await start_quotes(url)
        runner = web.AppRunner(application(url, set(quotes)), shutdown_timeout=1)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", port).start()
            print(f"Trading desk running at http://127.0.0.1:{port}")
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(market(url, quotes))
                tasks.create_task(compact(url))
        finally:
            await runner.cleanup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8088)
    try:
        asyncio.run(serve(parser.parse_args().port))
    except KeyboardInterrupt:
        pass
