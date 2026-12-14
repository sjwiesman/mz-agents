"""A synthetic shipment lookup through the OpenAI adapter. No external writes."""

import asyncio

from pydantic import BaseModel

from examples.agents import provider
from examples.sandbox import sandbox
from mz_workflows import App, Budget, Ctx
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent

app = App("shipping-4")


class Order(BaseModel):
    order_id: str


class Shipment(BaseModel):
    status: str


class Message(BaseModel):
    text: str


class Tracking(BaseModel):
    status: str
    message: str


class Lookup(BaseModel):
    pass


orders = app.view("app.orders", "id", Order)
shipments = app.view("app.shipments", "id", Shipment)


@app.observable(version=provider.VERSION, calls=Budget("openai", 2, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def model(request: Request) -> Reply:
    if request.history:
        request = request.model_copy(update={"tools": {}})
    return await provider.complete(request)


async def lookup(ctx: Ctx, order: Order, args: Lookup) -> Shipment:
    return ctx.rows(shipments)[order.order_id]


agent = Agent(
    "shipping",
    model,
    Order,
    Message,
    "You're a shipping assistant. Give customers a short, accurate update based on their current tracking information.",
    (Tool("lookup", Lookup, lookup, "Get the current shipment status."),),
    Limits(turns=2, calls=1),
)


@app.workflow(over=orders, loops=[agent], reads=[shipments])
async def status(ctx: Ctx, row: Order) -> Tracking:
    decision = await run_agent(ctx, agent, "Is my package ready to pick up? Where should I go?", bindings=row)
    # Downstream consumers need the exact status even when the model paraphrases it.
    shipment = ctx.rows(shipments)[row.order_id]
    return Tracking(status=shipment.status, message=decision.output.text)


def setup(db):
    db.execute("CREATE TABLE app.orders(id text,order_id text)")
    db.execute("CREATE TABLE app.shipments(id text,status text)")
    db.execute("INSERT INTO app.shipments VALUES ('shipment','awaiting pickup at bay 42')")
    db.execute("INSERT INTO app.orders VALUES ('case','shipment')")


async def main():
    async with sandbox(app, setup) as demo:
        result = (await demo.outputs())["status:case"]
        assert result["status"] == "awaiting pickup at bay 42"
        assert "42" in result["message"]
        assert demo.rows("SELECT count(*) FROM answer_heads") == [(2,)]
        print("Recorded status", result["status"])
        print("Customer update", result["message"])


if __name__ == "__main__":
    provider.api_key()
    asyncio.run(main())
