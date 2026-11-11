"""S7. Book flight, hotel and car in order, and unwind on a permanent failure.

Each booking action declares its cancellation as `undo=`. The body books one at
a time, awaiting each for its reference. On a failure, `ctx.undo()` cancels
every booking this case made, newest first, one at a time, and the body mails
the traveller.

A cancelled booking is `compensated`, and awaiting it raises EffectUndoneError,
an EffectFailedError. So every later run reaches `ctx.undo()` again and finds
nothing left to undo.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta

from pydantic import BaseModel

from comparisons.common.services import PermanentFailure, travel
from comparisons.mz_agents.s1_refund import DAY, Email, send_mail
from mz_agents.sdk import Action, Ctx, EffectFailedError, Idempotent, Retry, Workflow, action


class Trip(BaseModel):
    trip_id: str
    traveller_id: str


class Booking(BaseModel):
    trip_id: str


class Cancellation(BaseModel):
    trip_id: str
    ref: str


def booking(
    kind: str, book: Callable[[str, str], Awaitable[str]], cancel: Callable[[str, str], Awaitable[None]]
) -> Action[Booking, str]:
    """The booking action for `kind`, whose undo is its cancellation."""
    options: dict = {
        "key": ("trip_id",),
        "settle": timedelta(seconds=5),
        "idempotency": Idempotent(ttl=DAY),
        "retry": Retry(max_attempts=5, backoff=timedelta(seconds=2)),
    }

    @action(f"travel.cancel_{kind}", **options)
    async def undo(args: Cancellation, idempotency_key: str) -> None:
        await cancel(args.ref, idempotency_key)

    @action(
        f"travel.book_{kind}",
        **options,
        permanent=(PermanentFailure,),
        undo=undo,
        undo_args=lambda b, ref: Cancellation(trip_id=b.trip_id, ref=ref),
    )
    async def do(args: Booking, idempotency_key: str) -> str:
        return await book(args.trip_id, idempotency_key)

    return do


BOOK = {
    "flight": booking("flight", travel.book_flight, travel.cancel_flight),
    "hotel": booking("hotel", travel.book_hotel, travel.cancel_hotel),
    "car": booking("car", travel.book_car, travel.cancel_car),
}

wf = Workflow("s7_trip_saga")


@wf.run
async def trip(ctx: Ctx, t: Trip) -> dict[str, str] | None:
    refs: dict[str, str] = {}
    try:
        for kind, book in BOOK.items():
            refs[kind] = await ctx.act(book, Booking(trip_id=t.trip_id))
    except EffectFailedError:
        await ctx.undo()  # A cancellation that fails raises here, and the case waits for an operator.
        ctx.act(
            send_mail,
            Email(
                ref=t.trip_id,
                purpose="not-booked",
                customer_id=t.traveller_id,
                subject="We could not book your trip",
                body="One of the bookings failed.",
            ),
        )
        return None
    itinerary = ", ".join(f"{kind} {ref}" for kind, ref in refs.items())
    ctx.act(
        send_mail,
        Email(
            ref=t.trip_id,
            purpose="itinerary",
            customer_id=t.traveller_id,
            subject="Your trip is booked",
            body=itinerary,
        ),
    )
    return refs
