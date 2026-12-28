"""Add up the legs of a trip in a loop, and book it as a saga.

mz-workflows-sdk build examples.workflows.trips.app --out trips.pb
mz-workflows-sdk serve examples.workflows.trips.app
"""

from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Continue, Ctx, EffectFailed, Iteration, Saga, Stop


class Trip(BaseModel):
    id: str
    nights: int


class Leg(BaseModel):
    # The trip and the position, as in t1/0.
    id: str
    fare: int


app = App("trips-1")
trips = app.view("app.trips", "id", Trip)
legs = app.view("app.legs", "id", Leg)


@app.loop(uses=[legs])
async def fare(ctx: Ctx, position: int, total: int, trip: str) -> Iteration[int]:
    leg = ctx.rows(legs).get(f"{trip}/{position}")
    return Stop(total) if leg is None else Continue(total + leg.fare)


@app.workflow(over=trips, uses=[fare])
async def quote(ctx: Ctx, trip: Trip) -> int:
    return await ctx.loop(fare, init=0, inputs=trip.id)


@app.action(key="id")
async def flight(ctx: ActionCtx, trip: Trip) -> str:
    return f"flight-{ctx.key}"


@app.action(key="id")
async def hotel(ctx: ActionCtx, trip: Trip) -> str:
    if trip.nights > 5:
        raise EffectFailed("no room for that long")
    return f"hotel-{ctx.key}"


@flight.compensate
@hotel.compensate
async def cancel(receipt: str) -> None:
    print(f"cancelled {receipt}", flush=True)


@app.saga(over=trips, actions=[flight, hotel])
async def book(saga: Saga, trip: Trip) -> str:
    outbound = await saga.commit(flight, trip)
    # If the hotel refuses, the flight is cancelled and nothing below this line runs.
    room = await saga.commit(hotel, trip)
    return f"{outbound} and {room}"
