"""Add up the legs of a trip in a loop, and book it as a saga.

launch.sh trips <artifact-path>                       writes the artifact
launch.sh trips <artifact-path> <websocket-address>   serves it
"""

import sys
from pathlib import Path

from mz_sdk_python import ActionContext, Context, Continue, EffectRefused, SagaContext, Stop, Worker
from mz_sdk_python.declarations import Action, Application, Loop, Saga, View, Workflow, build
from pydantic import BaseModel


class Trip(BaseModel, frozen=True):
    id: str
    nights: int


class Leg(BaseModel, frozen=True):
    # The trip and the position, as in t1/0.
    id: str
    fare: int


TRIPS = View("app.trips", Trip, "id")
LEGS = View("app.legs", Leg, "id")

# The state is the fare so far, and the input is the ID of the trip.
FARE = Loop("fare", int, str, reads=(LEGS,))
QUOTE = Workflow("quote", TRIPS, int, calls=(FARE,))

FLIGHT = Action("flight", Trip, str, key="id", compensate=True)
HOTEL = Action("hotel", Trip, str, key="id", compensate=True)
BOOK = Saga("book", TRIPS, str, actions=(FLIGHT, HOTEL))

APPLICATION = Application("trips-1", (QUOTE, BOOK))


def trips() -> Worker:
    worker = Worker()

    @worker.loop(FARE)
    def fare(ctx: Context, position: int, total: int, trip: str) -> Continue[int] | Stop[int]:
        leg = ctx.read(LEGS, f"{trip}/{position}")
        return Stop(total) if leg is None else Continue(total + leg.fare)

    @worker.workflow
    def quote(ctx: Context, trip: Trip) -> int:
        return ctx.loop(FARE, 0, trip.id)

    @worker.saga(BOOK)
    def book(saga: SagaContext, trip: Trip) -> str:
        flight = saga.commit(FLIGHT, trip)
        # If the hotel refuses, the flight is cancelled and nothing below this line runs.
        hotel = saga.commit(HOTEL, trip)
        return f"{flight} and {hotel}"

    def reserve_flight(request: ActionContext, trip: Trip) -> str:
        return f"flight-{request.key}"

    def reserve_hotel(request: ActionContext, trip: Trip) -> str:
        if trip.nights > 5:
            raise EffectRefused("no room for that long")
        return f"hotel-{request.key}"

    def cancel(request: ActionContext, receipt: str) -> None:
        print(f"cancelled {receipt}", flush=True)

    worker.action(FLIGHT, apply=reserve_flight, compensate=cancel)
    worker.action(HOTEL, apply=reserve_hotel, compensate=cancel)
    return worker


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if len(sys.argv) == 2:
        path.write_bytes(build(APPLICATION).data)
    else:
        trips().serve(path.read_bytes(), sys.argv[2])
