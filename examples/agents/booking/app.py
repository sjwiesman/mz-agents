"""An agent can ask for the exact holds a traveler authorized, without selecting targets."""

from typing import Literal

from pydantic import BaseModel

from examples.agents import provider
from mz_workflows import App, Budget, Ctx, EffectFailed, Operation
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent


class Trip(BaseModel):
    trip: str
    hotel: str
    train: str
    authorized: bool


class Hold(BaseModel):
    leg: Literal["room", "rail"]
    item: str


class Reserve(BaseModel):
    pass


class Advice(BaseModel):
    recommendation: Literal["review", "ready"]


app = App("booking-1")
trips = app.view("app.trips", "trip", Trip)


@app.action("maintain", key=lambda hold: hold.leg)
async def reserve(op: Operation[Hold, str]) -> str:
    if op.target is None:
        return "released"
    if op.target.item == "sold-out":
        raise EffectFailed("no rooms")
    return f"held/{op.target.item}"


async def hold_bundle(ctx: Ctx, trip: Trip, args: Reserve):
    try:
        rail, room = await ctx.all(
            ctx.maintain(reserve, Hold(leg="rail", item=trip.train)),
            ctx.maintain(reserve, Hold(leg="room", item=trip.hotel)),
        )
    except EffectFailed:
        # The successful leg remains declared for review. A later decision
        # omitting both requests releases any outstanding reservations.
        return {"complete": False}
    return {"complete": True, "rail": rail, "room": room}


@app.observable(version=provider.VERSION, calls=Budget("travel", 4, 600_000), retry=provider.RETRY)
async def coordinator(request: Request) -> Reply:
    if request.history:
        request = request.model_copy(update={"tools": {}})
    return await provider.complete(request)


concierge = Agent(
    "concierge",
    coordinator,
    Trip,
    Advice,
    "Call hold_bundle once. If its result has complete=true recommend 'ready'. "
    "If complete=false recommend 'review'. Never retry.",
    (Tool("hold_bundle", Reserve, hold_bundle, "Place the two authorized, reversible travel holds."),),
    limits=Limits(turns=2, calls=1),
)


@app.workflow(over=trips, actions=[reserve], loops=[concierge], observes=[coordinator])
async def advise(ctx: Ctx, trip: Trip) -> str:
    if not trip.authorized:
        return "withdrawn"
    decision = await run_agent(ctx, concierge, "Check the itinerary.", bindings=trip)
    # Advice is informational. Only provider receipts establish actual holdings.
    return decision.output.recommendation
