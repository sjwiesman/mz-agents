"""Rescue late orders. A lead agent delegates to two others and tells the customer.

The tracer only reads. It works out what happened to the parcel. The replacer acts. It tries
warehouses until the ledger lets it hold a replacement. The lead sees what each one concludes
and none of their turns.
"""

from typing import Literal

from pydantic import BaseModel, Field

from examples.agents import provider
from examples.agents.rescue.script import reply
from mz_workflows import App, Ctx, HelperCtx, Live, ReadCtx
from mz_workflows.agents import ToolError


class Order(BaseModel):
    id: str
    sku: str
    tracking: str
    warehouses: str


class Scan(BaseModel):
    tracking: str
    note: str


class Stock(BaseModel):
    shelf: str
    units: Live


class Hold(BaseModel):
    order: str
    warehouse: str
    sku: str


class Email(BaseModel):
    order: str
    topic: Literal["on its way", "replacement held"]


# The lead reads this again only if it changes, so it has no free text.
class Trace(BaseModel):
    parcel: Literal["moving", "lost"]


class Replacement(BaseModel):
    warehouse: str | None = Field(description="The warehouse that holds the replacement, or null if none could")


class Rescue(BaseModel):
    outcome: Literal["on its way", "replacement held", "needs a person"]


app = App("rescue-1")
orders = app.view("app.late_orders", "id", Order)
scans = app.view("app.latest_scans", "tracking", Scan)
shelves = app.view("app.stock", "shelf", Stock)
model = app.model("model", provider.adapter(reply))
stock = app.pool("stock", over=shelves, limit="units")
replaced = app.pool("replaced", limit=1)


@app.allocation(key=lambda hold: f"{hold.order}/{hold.warehouse}")
def reserve(hold: Hold):
    yield stock.take(f"{hold.warehouse}/{hold.sku}", 1)
    yield replaced.take(hold.order, 1)  # one replacement for each order


@app.action(key=lambda email: f"{email.order}/{email.topic}")
async def send(email: Email) -> str:
    print("Tell the customer of", email.order, "that it is", email.topic)
    return email.topic


# The specialists. Each has its own instructions, tools and limits.
@app.tool(uses=[scans])
def latest_scan(ctx: ReadCtx, case: Order) -> str | None:
    """Look up the carrier's latest note about this parcel. Null means it was never scanned."""
    scan = ctx.read(scans, case.tracking)
    return scan.note if scan else None


tracer = app.agent(
    "tracer",
    case=Order,
    model=model,
    output=Trace,
    instructions="Decide whether this parcel is lost or still moving. Look up the latest scan first. A parcel that "
    "was never scanned, or that the carrier cannot find, is lost.",
    tools=[latest_scan],
)


@app.tool(maintain=[reserve])
async def hold_unit(ctx: Ctx, case: Order, warehouse: str) -> str:
    """Hold one unit for this order in a warehouse. If one is refused, try another."""
    await ctx.maintain(reserve, Hold(order=case.id, warehouse=warehouse, sku=case.sku))
    return f"Held in {warehouse}."


replacer = app.agent(
    "replacer",
    case=Order,
    model=model,
    output=Replacement,
    instructions="Hold one replacement. Try the warehouses in the order given and stop at the first that has it.",
    tools=[hold_unit],
)


# A specialist is a tool of the lead. The tool lists the agent in uses=, and its actions if it acts.
@app.tool(uses=[tracer])
async def trace_parcel(ctx: HelperCtx, case: Order) -> Trace:
    """Ask the tracer what happened to this parcel."""
    run = await ctx.call(tracer, case, f"Parcel {case.tracking}")
    if run.stopped:
        raise ToolError(f"The tracer gave no answer: {run.stopped}")
    return run.output


@app.tool(uses=[replacer], maintain=[reserve])
async def find_replacement(ctx: Ctx, case: Order) -> Replacement:
    """Ask the replacer to hold a replacement. Do this only for a lost parcel."""
    run = await ctx.call(replacer, case, f"Item {case.sku}. Warehouses: {case.warehouses}")
    if run.stopped:
        raise ToolError(f"The replacer gave no answer: {run.stopped}")
    return run.output


@app.tool(commit=[send])
async def tell_customer(ctx: Ctx, case: Order, topic: Literal["on its way", "replacement held"]) -> str:
    """Email the customer. This is final, so do it only once you know it is true."""
    return await ctx.commit(send, Email(order=case.id, topic=topic))


lead = app.agent(
    "lead",
    over=orders,
    prompt=lambda order: f"Order {order.id} is late.",
    model=model,
    output=Rescue,
    instructions="Trace the parcel. If it is moving, tell the customer it is on its way. If it is lost, find a "
    "replacement and tell the customer once it is held. If no warehouse has one, tell the customer nothing and "
    "report that the order needs a person.",
    tools=[trace_parcel, find_replacement, tell_customer],
    maintain=[reserve],
    commit=[send],
)
