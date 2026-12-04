"""A trip-planning agent whose bookings are a saga the engine compensates, with `mz_workflows.agents`.

    cases: travel.open_trips (a trip the traveller is still planning)
    body:  run_agent  ->  flights, hotels (reads of this trip's options)
                      ->  book_flight, book_hotel (maintained, undo= cancels by confirmation number)
           both confirmed?    ->  mail the itinerary (committed, once per itinerary)

The use case is Temporal's: its durable travel agent picks flights and a hotel
with an LLM, books them as activities, waits on a signal for a person to
confirm, and on a failure cancels what it booked in reverse, a saga. Written
there, the compensation is code: a list of what was booked, and a `try/except`
that walks it backwards. Here it is no code at all. The model's bookings are
maintained effects with `undo=`, so whatever the model no longer chooses, the
engine cancels.

Each open trip is a case. The model is offered:

- `Read(trip_flights, key=ctx.key, fields=("listed",))` and the same for `trip_hotels`. Each
  is one row per trip, a view that joins the trip with the fares and hotels
  that still have seats and rooms. The model cannot list a table, so the
  options a trip has are a view. A fare that sells out leaves the row, the
  body re-runs, and the model is asked again from the turn that read it.
- `Maintain(book_flight, bind={"trip_id": ...})`. The model chooses the fare
  and states its price. `check=` refuses a fare that is not one of the
  trip's, or a price that is not the fare's: a model can invent a flight.
- `Approval("travel-desk", when=...)` on the flight. A fare above the
  traveller's cap waits for the travel desk, which sees the fare and its
  price. While it waits, the run is pending, so the bookings the trip already
  holds stand: nothing is cancelled until a new itinerary is agreed.
- `Maintain(book_hotel, bind={"trip_id", "check_in", "check_out"})`. The model
  chooses the hotel. The nights are the trip's, not the model's.

The fare and the hotel are what a booking is, and the providers cannot amend
one (the actions have no `update=`): another fare is another booking, and
the engine cancels the old one and books the new. That is the saga's
compensation, and it is per leg: a hotel that sells out rebooks the hotel and
leaves the flight alone.

The model never learns whether a booking went through: it is told the request
is queued. The body reads the handles in `result.effects` and mails the
itinerary only once both are confirmed. It does not wait for them: a run that
waits holds what earlier runs booked, so a hotel that takes a sold-out one's
place would never be booked. The mail is committed, keyed by the itinerary's
text, so each itinerary the traveller holds is mailed once.

For each effect, ask: if the reason for this goes away, should it be taken back?

- A booking: yes. Maintained, and cancelled by its confirmation number when the
  model chooses another, the dates change, or the traveller cancels the trip.
- The itinerary mail: no. Once read, it is a fact. Committed, once per itinerary.

The model is a deterministic stand-in, `planner_moves`. Settle windows are a second.
"""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Any

from pydantic import BaseModel, Field

from examples.models import model
from mz_workflows import Ctx, Endpoint, Idempotent, Retry, Workflow, action, view
from mz_workflows.agents import Approval, Maintain, Read, run_agent
from mz_workflows.agents.testing import Turn

MAX_TURNS = 6
SYSTEM = (
    "You are a travel agent. Plan the traveller's trip: read the round-trip fares and the hotels that are "
    "available for it, book one fare and one hotel, then give the itinerary. Prefer the cheapest fare and "
    "the cheapest hotel. State the fare's price exactly as listed when you book it. A fare above the "
    "traveller's fare cap is sent to the travel desk for approval, so book it only when no other fare fits."
)


class Trip(BaseModel):
    traveller: str
    origin: str
    city: str
    depart_on: str
    return_on: str
    nights: int
    fare_cap_cents: int


class Options(BaseModel):
    listed: list[dict[str, Any]]


class Itinerary(BaseModel):
    """The trip as booked."""

    flight_no: str
    hotel_id: str
    total_cents: int = Field(description="The fare plus the hotel for all nights, in cents.")
    summary: str


class FlightBooking(BaseModel):
    trip_id: str
    flight_no: str = Field(description="The fare to book, from the flights list.")
    fare_cents: int = Field(description="The fare's price in cents, as listed.")


class HotelBooking(BaseModel):
    trip_id: str
    hotel_id: str = Field(description="The hotel to book, from the hotels list.")
    check_in: str
    check_out: str


class Cancellation(BaseModel):
    trip_id: str
    confirmation: str


class Mail(BaseModel):
    trip_id: str
    traveller: str
    itinerary: str


trips = view("travel.open_trips", key="trip_id", row=Trip)
trip_flights = view(
    "travel.trip_flights",
    key="trip_id",
    row=Options,
    description="The round-trip fares for this trip's route and dates that still have seats, with their prices.",
)
trip_hotels = view(
    "travel.trip_hotels",
    key="trip_id",
    row=Options,
    description="The hotels in this trip's city that still have rooms, with the price for all the trip's nights.",
)

wf = Workflow("trip_plan", cases=trips, grace=timedelta(0))

# Stand-ins for the outside world, so the demo can steer and inspect them.
BOOKED: dict[str, dict] = {}  # confirmation -> booking args, as the providers hold them
LOG: list[str] = []  # Every provider call, in order.
MAILS: list[dict] = []
PROMPTS: list[dict] = []  # Every request the model was asked, so the demo can count what was paid for.


def cheapest(options: Any, price: str) -> dict | None:
    return min(options, key=lambda o: o[price]) if isinstance(options, list) and options else None


def planner_moves(turn: Turn) -> list[tuple[str, Any]] | str:
    """A stand-in model: reads the options, books the cheapest fare and hotel, then gives the
    itinerary. For Porto it misbehaves as a real model might: it first books a fare it remembers
    from an advert, and changes its mind about the fare after booking one. With three or more
    hotels to compare it re-reads the list and never decides."""
    facts = dict(re.findall(r"(\w+)=(\S+)", turn.brief))
    if "flights" not in turn.seen:
        return [("flights", {}), ("hotels", {})]
    if isinstance(turn.seen["hotels"], list) and len(turn.seen["hotels"]) >= 3:
        return [("hotels", {})]  # Compares hotels for ever.
    fare, hotel = cheapest(turn.seen["flights"], "fare_cents"), cheapest(turn.seen["hotels"], "total_cents")
    if fare is None or hotel is None:
        return "Nothing to book: no fares or no hotels."
    booked = [args for name, args in turn.calls if name == "book_flight"]
    if facts["city"] == "OPO" and not booked:
        return [
            ("book_flight", {"flight_no": "TP-999", "fare_cents": 99}),
            ("book_hotel", {"hotel_id": hotel["hotel_id"]}),
        ]
    if facts["city"] == "OPO" and len(booked) == 1:
        priciest = max(turn.seen["flights"], key=lambda o: o["fare_cents"])
        return [("book_flight", {"flight_no": priciest["flight_no"], "fare_cents": priciest["fare_cents"]})]
    if "book_flight" not in turn.ok or ("book_flight" in turn.ok and booked[-1]["flight_no"] != fare["flight_no"]):
        calls = [("book_flight", {"flight_no": fare["flight_no"], "fare_cents": fare["fare_cents"]})]
        if "book_hotel" not in turn.ok:
            calls.append(("book_hotel", {"hotel_id": hotel["hotel_id"]}))
        return calls
    total = fare["fare_cents"] + hotel["total_cents"]
    summary = f"{fare['flight_no']} {facts['out']} to {facts['back']}, {hotel['hotel_id']} for {facts['nights']} nights"
    itinerary = {
        "flight_no": fare["flight_no"],
        "hotel_id": hotel["hotel_id"],
        "total_cents": total,
        "summary": summary,
    }
    return [("final_result", itinerary)]


LLM = model("llm.trip_planner", planner_moves, version="planner-stand-in-1", asked=PROMPTS)

SETTLE = timedelta(seconds=1)
IDEMPOTENT = Idempotent(ttl=timedelta(days=1))
RETRY = Retry(max_attempts=5, backoff=timedelta(seconds=1))


def confirm(prefix: str, args: BaseModel, idempotency_key: str) -> str:
    """Books with a provider that deduplicates by idempotency key, and returns the confirmation."""
    for ref, held in BOOKED.items():
        if held["key"] == idempotency_key:
            return ref
    ref = f"{prefix}-{100 + len(BOOKED)}"
    BOOKED[ref] = {"key": idempotency_key, **args.model_dump()}
    return ref


@action("travel.cancel_flight", key=("confirmation",), idempotency=IDEMPOTENT, retry=RETRY)
async def cancel_flight(args: Cancellation, idempotency_key: str) -> None:
    held = BOOKED.pop(args.confirmation, None)
    LOG.append(f"cancel flight {held['flight_no'] if held else args.confirmation}")


@action(
    "travel.book_flight",
    key=("trip_id",),
    settle=SETTLE,
    idempotency=IDEMPOTENT,
    retry=RETRY,
    undo=cancel_flight,
    undo_args=lambda b, confirmation: Cancellation(trip_id=b.trip_id, confirmation=confirmation),
    description="Book a round-trip fare for this trip. Booking another fare cancels the one booked before.",
)
async def book_flight(args: FlightBooking, idempotency_key: str) -> str:
    LOG.append(f"book flight {args.flight_no}")
    return confirm("FL", args, idempotency_key)


@action("travel.cancel_hotel", key=("confirmation",), idempotency=IDEMPOTENT, retry=RETRY)
async def cancel_hotel(args: Cancellation, idempotency_key: str) -> None:
    held = BOOKED.pop(args.confirmation, None)
    LOG.append(f"cancel hotel {held['hotel_id'] if held else args.confirmation}")


@action(
    "travel.book_hotel",
    key=("trip_id",),
    settle=SETTLE,
    idempotency=IDEMPOTENT,
    retry=RETRY,
    undo=cancel_hotel,
    undo_args=lambda b, confirmation: Cancellation(trip_id=b.trip_id, confirmation=confirmation),
    description="Book a hotel for all of this trip's nights. Booking another hotel cancels the one booked before.",
)
async def book_hotel(args: HotelBooking, idempotency_key: str) -> str:
    LOG.append(f"book hotel {args.hotel_id} {args.check_in}")
    return confirm("HT", args, idempotency_key)


@action("mail.itinerary", key=("trip_id", "itinerary"), settle=SETTLE, idempotency=Idempotent(ttl=timedelta(days=1)))
async def send_itinerary(args: Mail, idempotency_key: str) -> None:
    MAILS.append(args.model_dump())


def brief(trip_id: str, t: Trip) -> str:
    """What the model is asked: only what the plan depends on. The traveller's name is left out."""
    return (
        f"Plan trip={trip_id} from={t.origin} city={t.city} out={t.depart_on} back={t.return_on} "
        f"nights={t.nights} fare_cap_cents={t.fare_cap_cents}"
    )


@wf.run
async def plan(ctx: Ctx, t: Trip) -> Itinerary | None:
    # The fares as listed, to hold the model to them. The model's own read of the row is the same read.
    offered = ctx.rows(trip_flights).get(ctx.key)
    fares = {o["flight_no"]: o["fare_cents"] for o in (offered.listed if offered else [])}
    rooms = ctx.rows(trip_hotels).get(ctx.key)
    hotels = {o["hotel_id"] for o in (rooms.listed if rooms else [])}

    def fare_listed(ctx: Ctx, b: FlightBooking) -> str | None:
        if b.flight_no not in fares:
            return f"{b.flight_no} is not one of this trip's fares with seats left: {', '.join(sorted(fares))}"
        if fares[b.flight_no] != b.fare_cents:
            return f"{b.flight_no} is listed at {fares[b.flight_no]} cents, not {b.fare_cents}"
        return None

    def hotel_listed(ctx: Ctx, b: HotelBooking) -> str | None:
        return None if b.hotel_id in hotels else f"{b.hotel_id} is not one of this trip's hotels with rooms left"

    result = await run_agent(
        ctx,
        LLM,
        brief(ctx.key, t),
        instructions=SYSTEM,
        output=Itinerary,
        max_turns=MAX_TURNS,
        tools=[
            Read(
                trip_flights,
                key=ctx.key,
                fields=("listed",),
                name="flights",
                missing="no fares with seats left",
                result=lambda row: sorted(row.listed, key=lambda o: o["flight_no"]),
            ),
            Read(
                trip_hotels,
                key=ctx.key,
                fields=("listed",),
                name="hotels",
                missing="no hotels with rooms left",
                result=lambda row: sorted(row.listed, key=lambda o: o["hotel_id"]),
            ),
            Maintain(
                book_flight,
                bind={"trip_id": ctx.key},
                check=fare_listed,
                approval=Approval("travel-desk", when=lambda b: b.fare_cents > t.fare_cap_cents),
            ),
            Maintain(
                book_hotel,
                bind={"trip_id": ctx.key, "check_in": t.depart_on, "check_out": t.return_on},
                check=hotel_listed,
            ),
        ],
    )
    itinerary = result.output
    # The traveller is told once both bookings are confirmed. The body does not wait for them: a
    # run that waits holds what earlier runs booked, and a hotel that replaces another would then
    # never be booked, because the one it replaces would never be cancelled. It returns, and
    # runs again when the bookings confirm.
    if itinerary is not None and result.effects and all(booking.confirmed for booking in result.effects):
        ctx.commit(send_itinerary, Mail(trip_id=ctx.key, traveller=t.traveller, itinerary=itinerary.summary))
    return itinerary


ENDPOINT = Endpoint(
    [wf],
    actions=[book_flight, cancel_flight, book_hotel, cancel_hotel, send_itinerary],
    observables=[LLM],
    views=[trips, trip_flights, trip_hotels],
    code_version="agent-trip-1",
)
