"""An agent can ask for the exact holds a traveler authorized, without selecting targets."""

from typing import Literal

from pydantic import BaseModel

from examples.agents import provider
from mz_workflows import App, Budget, Ctx, EffectFailed
from mz_workflows.agents import Agent, Limits, Reply, Request, Tool, run_agent


class Trip(BaseModel):
    trip: str
    hotel: str
    train: str
    authorized: bool


class Hold(BaseModel):
    trip: str
    leg: Literal["room", "rail"]
    item: str


class Reserve(BaseModel):
    pass


class Advice(BaseModel):
    recommendation: Literal["review", "ready"]


app = App("booking-2")
trips = app.view("app.trips", "trip", Trip)


@app.action(key=lambda hold: f"{hold.trip}/{hold.leg}")
async def reserve(target: Hold) -> str:
    return available(target)


def available(target: Hold) -> str:
    if target.item == "sold-out":
        raise EffectFailed("no rooms")
    return f"held/{target.item}"


@reserve.update
async def replace(receipt: str, target: Hold) -> str:
    return available(target)


@reserve.undo
async def remove(receipt: str) -> None:
    print("Removed", receipt)


async def hold_bundle(ctx: Ctx, trip: Trip, args: Reserve):
    try:
        rail, room = await ctx.all(
            ctx.maintain(reserve, Hold(trip=trip.trip, leg="rail", item=trip.train)),
            ctx.maintain(reserve, Hold(trip=trip.trip, leg="room", item=trip.hotel)),
        )
    except EffectFailed:
        # The successful leg remains declared for review. A later decision
        # omitting both requests releases any outstanding reservations.
        return {"complete": False}
    return {"complete": True, "rail": rail, "room": room}


@app.observable(version=provider.VERSION, calls=Budget("travel", 4, 600_000), timeout_ms=provider.TIMEOUT_MS)
async def coordinator(request: Request) -> Reply:
    if request.history:
        request = request.model_copy(update={"tools": {}})
    return await provider.complete(request)


concierge = Agent(
    "concierge",
    coordinator,
    Trip,
    Advice,
    "You're a travel concierge. An itinerary is ready when both the train and hotel are on hold. "
    "A partial reservation needs review.",
    (
        Tool(
            "hold_bundle",
            Reserve,
            hold_bundle,
            "Put the selected train and hotel on temporary hold without purchasing either.",
        ),
    ),
    limits=Limits(turns=2, calls=1),
)


@app.workflow(over=trips, maintain=[reserve], loops=[concierge])
async def advise(ctx: Ctx, trip: Trip) -> str:
    if not trip.authorized:
        return "withdrawn"
    prompt = "Could you hold the train and hotel I picked for the weekend and let me know if I'm all set?"
    decision = await run_agent(ctx, concierge, prompt, bindings=trip)
    # Advice is informational. Only provider receipts establish actual holdings.
    return decision.output.recommendation
