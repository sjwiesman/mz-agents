"""Trip booking: a saga of flight, hotel and car, held until departure.

    cases: booked_trips (a trip leaves when the traveller cancels it)
    body:  maintain flight -> maintain hotel -> maintain car -> commit itinerary
           -> at departure, ctx.end

Each booked trip is a case. The body books the flight, the hotel and the car
in order, mails the itinerary, and ends the case once the trip departs.

Why the bookings are maintained. Ask of each effect: if the reason for this
goes away, should it be taken back? The reason for a booking is the trip as
the traveller has it now. If they cancel the trip, every booking should be
cancelled; if they change the hotel, the old hotel should be cancelled. So
each booking is maintained, and declares its cancellation as `undo=`, with
`undo_args=` building the cancellation from the confirmation number the
booking returned. Then the body needs no code for either change:

- The traveller cancels: the trip's row leaves the cases view, the case ends,
  and the engine cancels every booking, newest first.
- The traveller changes hotel: the next run maintains a booking of the new
  hotel and no longer the old one. A booking's business key is the trip and
  the item booked, so the new hotel is booked first, and the old one is
  cancelled once the run that dropped it is done. The flight and the car are
  untouched.

Until departure, that is. Once the trip departs, cancelling it should cancel
nothing. `departed_trips` is a view with a temporal filter: a trip's row
appears in it at `departs_at`, which re-runs the body, and the body commits
every booking and returns `ctx.end`: "reversible for a while, then not".
Ending keeps nothing by itself, so the commits are what make the bookings
stay. Awaiting `ctx.sleep_until(departs_at)` would do too: a run that waits
only for time is accepted as the decision, so a dropped hotel is cancelled
while it sleeps.

Why the mails are committed. A mail, once read, cannot be unsent. Each
itinerary the traveller holds is mailed once (its business key is the
itinerary itself), so a hotel change mails the new one.

When a provider refuses (the car is sold out), awaiting the booking raises
EffectFailedError. The body awaits `ctx.undo()`, which cancels what the case
booked, newest first, then mails the apology and ends.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from pydantic import BaseModel

from mz_agents.sdk import Action, Ctx, EffectFailedError, Endpoint, Idempotent, Retry, Workflow, action, view


class Trip(BaseModel):
    traveller_id: str
    flight: str
    hotel: str
    car: str
    departs_at: datetime


class Booking(BaseModel):
    trip_id: str
    item: str  # The flight number, the hotel, the car class.


class Cancellation(BaseModel):
    trip_id: str
    confirmation: str


class Departure(BaseModel):
    departs_at: datetime


class Mail(BaseModel):
    trip_id: str
    traveller_id: str
    itinerary: str


class SoldOut(Exception):
    """The provider has nothing left: retrying cannot help."""


trips = view("travel.booked_trips", key="trip_id", row=Trip)
departures = view("travel.departed_trips", key="trip_id", row=Departure)  # Rows appear at departs_at.
wf = Workflow("trip", cases=trips, grace=timedelta(0))

# Stand-ins for the providers and the mailer, so the demo can steer and inspect them.
SOLD_OUT: set[str] = set()  # Items the providers refuse.
BOOKED: dict[str, tuple[str, dict]] = {}  # idempotency key -> (confirmation, args)
CANCELLED: list[dict] = []  # Cancellations, in the order they were made.
MAILS: list[dict] = []

IDEMPOTENT = Idempotent(ttl=timedelta(days=1))
RETRY = Retry(max_attempts=5, backoff=timedelta(seconds=1))


def booking(kind: str, prefix: str) -> Action[Booking, str]:
    """The booking action for `kind`, whose undo is its cancellation by confirmation number."""

    @action(f"travel.cancel_{kind}", key=("confirmation",), idempotency=IDEMPOTENT, retry=RETRY)
    async def cancel(args: Cancellation, idempotency_key: str) -> None:
        CANCELLED.append({"kind": kind, **args.model_dump()})

    @action(
        f"travel.book_{kind}",
        key=("trip_id", "item"),
        settle=timedelta(seconds=2),
        idempotency=IDEMPOTENT,
        retry=RETRY,
        permanent=(SoldOut,),
        undo=cancel,
        undo_args=lambda b, confirmation: Cancellation(trip_id=b.trip_id, confirmation=confirmation),
    )
    async def book(args: Booking, idempotency_key: str) -> str:
        """Returns the confirmation number. The provider deduplicates by idempotency key."""
        if args.item in SOLD_OUT:
            raise SoldOut(args.item)
        if idempotency_key not in BOOKED:
            BOOKED[idempotency_key] = (f"{prefix}{100 + len(BOOKED)}", {"kind": kind, **args.model_dump()})
        return BOOKED[idempotency_key][0]

    return book


BOOK = {"flight": booking("flight", "FL"), "hotel": booking("hotel", "HT"), "car": booking("car", "CR")}


@action(
    "email.send",
    key=("trip_id", "itinerary"),
    settle=timedelta(seconds=1),
    idempotency=Idempotent(ttl=timedelta(days=1)),
)
async def send_mail(args: Mail, idempotency_key: str) -> None:
    MAILS.append(args.model_dump())


@wf.run
async def plan(ctx: Ctx, t: Trip) -> dict[str, str]:
    refs: dict[str, str] = {}
    try:
        for kind, book in BOOK.items():
            # Awaited one at a time: the hotel is booked only once the flight is confirmed.
            refs[kind] = await ctx.maintain(book, Booking(trip_id=ctx.key, item=getattr(t, kind)))
    except EffectFailedError as e:
        await ctx.undo()  # Cancels what this case booked, newest first.
        ctx.commit(send_mail, Mail(trip_id=ctx.key, traveller_id=t.traveller_id, itinerary="not booked"))
        return ctx.end({"not_booked": str(e)})
    itinerary = ", ".join(f"{kind} {getattr(t, kind)} ({ref})" for kind, ref in refs.items())
    ctx.commit(send_mail, Mail(trip_id=ctx.key, traveller_id=t.traveller_id, itinerary=itinerary))
    if ctx.key in ctx.rows(departures):
        for kind, book in BOOK.items():  # From here on, nothing is cancelled.
            ctx.commit(book, Booking(trip_id=ctx.key, item=getattr(t, kind)))
        return ctx.end(refs)
    return refs


ENDPOINT = Endpoint(
    [wf],
    actions=[*BOOK.values(), *(b.undo for b in BOOK.values() if b.undo is not None), send_mail],
    views=[trips, departures],
    code_version="trip-booking-1",
)
