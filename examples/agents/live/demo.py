"""A synthetic shipment lookup through the OpenAI adapter. No external writes."""

import asyncio
import os
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Budget, Ctx, Retry
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent
from mz_workflows.agents.openai import respond
from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import install
from mz_workflows.sdk.worker import serve

MODEL = "gpt-4.1-mini"
app = App("shipping-1")
usage = []


class Order(BaseModel):
    order_id: str


class Shipment(BaseModel):
    status: str


class Lookup(BaseModel):
    pass


orders = app.view("app.orders", "id", Order)
shipments = app.view("app.shipments", "id", Shipment)


@app.observable(version=MODEL + "-256", calls=Budget("openai", 3, 600000), retry=Retry(timeout_ms=30000))
async def model(request: Request) -> Reply:
    response = await respond(request, model=MODEL, max_output_tokens=256, api_key=os.getenv("OPEN_AI"))
    usage.append(response.units)
    return response


async def lookup(ctx: Ctx, order: Order, args: Lookup) -> Shipment:
    return ctx.rows(shipments)[order.order_id]


agent = Agent(
    "shipping",
    model,
    Order,
    Shipment,
    "Always use lookup once. If history has a result, return that exact status without another tool.",
    (Tool("lookup", Lookup, lookup, "Get the current shipment status."),),
    Limits(turns=3, calls=2),
)


@app.workflow(over=orders, loops=[agent], reads=[shipments], observes=[model])
async def status(ctx: Ctx, row: Order) -> Shipment:
    decision = await run_agent(ctx, agent, "What is the shipment status?", bindings=row)
    return decision.output


async def run(db, url):
    db.execute("CREATE SCHEMA app")
    db.execute("CREATE TABLE app.orders(id text,order_id text)")
    db.execute("CREATE TABLE app.shipments(id text,status text)")
    install(db, app)
    db.execute("INSERT INTO app.shipments VALUES ('shipment','awaiting pickup at bay 42')")
    db.execute("INSERT INTO app.orders VALUES ('case','shipment')")
    async with listen(app, url, timeout=40) as address:
        worker = asyncio.create_task(serve(app, address))
        try:
            async with asyncio.timeout(100):
                while not (
                    result := db.execute("SELECT value FROM workflow_outputs WHERE workflow='status'").fetchone()
                ):
                    if worker.done():
                        worker.result()
                        raise RuntimeError("agent disconnected without a decision")
                    await asyncio.sleep(0.1)
            assert result[0] == {"status": "awaiting pickup at bay 42"}
            assert 2 <= len(usage) <= 3
            print(f"Verified shipment with {len(usage)} model calls and {sum(usage)} tokens.")
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)


async def main():
    if not (os.getenv("OPENAI_API_KEY") or os.getenv("OPEN_AI")):
        raise RuntimeError("Set OPENAI_API_KEY or OPEN_AI")
    url = os.getenv("MZ_URL", DEFAULT_URL)
    name = f"shipping_{uuid4().hex}"
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with psycopg.connect(url, dbname=name, autocommit=True) as db:
                await run(db, make_conninfo(url, dbname=name))
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(sql.Identifier(name)))


if __name__ == "__main__":
    asyncio.run(main())
