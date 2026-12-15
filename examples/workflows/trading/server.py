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
from examples.workflows.trading import app as trading
from mz_workflows.runtime.approvals import respond
from mz_workflows.runtime.cycle import checkpoint
from mz_workflows.runtime.maintenance import maintain
from mz_workflows.runtime.prefix import Proposal, append, connect, submit

WEB = Path(__file__).with_name("web")
INTERVAL = 5


# Reference price, opening inventory and current simulation price.
SYMBOLS = {
    "AAPL": ("Apple Inc.", 22140, 320, 22648),
    "NVDA": ("NVIDIA Corp.", 13892, 540, 14213),
    "MSFT": ("Microsoft Corp.", 42360, 175, 42058),
    "TSLA": ("Tesla Inc.", 25324, -240, 24865),
    "AMZN": ("Amazon.com Inc.", 19850, 225, 20123),
    "META": ("Meta Platforms", 58219, -95, 58641),
}


def setup(db: psycopg.Connection) -> None:
    trading.setup(db)
    with db.transaction():
        for symbol, (company, price, _, _) in SYMBOLS.items():
            db.execute(
                "INSERT INTO app.instruments VALUES (%s,%s,%s,50000000,10000000,60000)", (symbol, company, price)
            )
            db.execute("INSERT INTO app.marks VALUES (%s,0,%s)", (symbol, price))


class Ticket(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    id: str = Field(pattern="^[0-9a-f]{32}$")
    symbol: str
    quantity: int = Field(ge=-1_000_000, le=1_000_000)

    def proposal(self) -> Proposal:
        if self.symbol not in SYMBOLS or not self.quantity:
            raise ValueError("Invalid symbol or quantity")
        return trading.order(self.id, self.symbol, self.quantity)


class Vote(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    approved: bool


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def history(end: int):
    """Generate 15 minutes of indicative quotes ending at each opening mark."""
    steps = 900 // INTERVAL
    rng = random.Random(53)
    for symbol, (_, reference, _, target) in SYMBOLS.items():
        walk = [0.0]
        for _ in range(steps):
            walk.append(walk[-1] + rng.gauss(0, reference * 0.00125))
        correction = target - reference - walk[-1]
        for i, value in enumerate(walk):
            yield symbol, end - (steps - i) * INTERVAL * 1000, round(reference + value + correction * i / steps)


async def seed(url: str):
    # Opening inventory takes the same path through admission as user orders.
    async with await connect(url) as db:
        await submit(
            db, *(Ticket(id=uuid4().hex, symbol=s, quantity=q).proposal() for s, (_, _, q, _) in SYMBOLS.items())
        )
        async with asyncio.timeout(90):
            while True:
                result = await db.execute("SELECT count(*) FROM app.trades WHERE status='booked'")
                if await result.fetchone() == (len(SYMBOLS),):
                    break
                await asyncio.sleep(0.2)
        await db.execute("SET search_path=app,mw")
        await append(db, "marks", history(now_ms()))


async def market(url: str):
    rng = random.Random(21)
    prices = {s: p for s, (_, _, _, p) in SYMBOLS.items()}
    async with await connect(url) as db:
        await db.execute("SET search_path=app,mw")
        while True:
            await asyncio.sleep(INTERVAL)
            stamp = now_ms()
            for symbol, price in prices.items():
                anchor = SYMBOLS[symbol][-1]
                prices[symbol] = max(1, round(price + (anchor - price) * 0.02 + rng.gauss(0, anchor * 0.001)))
            await append(db, "marks", ((s, stamp, p) for s, p in prices.items()))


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


def application(url: str):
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
        proposal = order.proposal()
        async with await connect(url) as db:
            await submit(db, proposal)
        return web.json_response({"id": order.id}, status=202)

    @routes.post("/api/approvals/{approval}")
    async def vote(request):
        answer = Vote.model_validate_json(await request.read())
        async with await connect(url) as db:
            ticket = await respond(db, request.match_info["approval"], approved=answer.approved, reviewer="Desk")
        if not ticket:
            raise web.HTTPConflict(text="Review already closed")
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
        trading.script(demo.db, "outputs.sql")
        url = demo.db.info.dsn
        await seed(url)
        runner = web.AppRunner(application(url), shutdown_timeout=1)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", port).start()
            print(f"Trading desk running at http://127.0.0.1:{port}")
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(market(url))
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
