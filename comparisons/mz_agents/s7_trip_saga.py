"""S7. Book flight, hotel and car in order, and unwind on a permanent failure.

    book  ->  settle_trip

`book` declares one booking at a time and waits for each to be confirmed
before declaring the next. If one fails, `settle_trip` cancels the bookings
already made, newest first, one at a time, then mails the traveller.

A revisit handler is the framework's compensation hook, but it does not fit a
saga: it fires when a step stops declaring an effect, and a booking that
failed later does not make the step stop declaring the earlier ones. It also
receives the effects unordered. So compensation is ordinary step code.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from comparisons.common.services import PermanentFailure, travel
from comparisons.mz_agents.s1_refund import Email, send_mail
from mz_agents.sdk import (
    Action,
    Ctx,
    EffectFailedError,
    Idempotent,
    PermanentError,
    Retry,
    Workflow,
    action,
    tool,
)

Kind = Literal["flight", "hotel", "car"]
ORDER: tuple[Kind, ...] = ("flight", "hotel", "car")

wf = Workflow("s7_trip_saga")


class Trip(BaseModel):
    trip_id: str
    traveller_id: str


class Booking(BaseModel):
    trip_id: str


class Cancellation(BaseModel):
    trip_id: str
    ref: str


class Booked(BaseModel):
    trip_id: str
    traveller_id: str
    refs: dict[str, str]  # kind -> booking reference. Unordered: outputs are stored as jsonb, which sorts keys.
    failed: Kind | None = None


async def _book(fn: Callable[[str, str], Awaitable[str]], args: Booking, idempotency_key: str) -> str:
    try:
        return await fn(args.trip_id, idempotency_key)
    except PermanentFailure as e:
        raise PermanentError(str(e)) from e


BOOKING: dict = {"key": ("trip_id",), "settle": timedelta(seconds=5),
                 "idempotency": Idempotent(ttl=timedelta(hours=24)),
                 "retry": Retry(max_attempts=5, backoff=timedelta(seconds=2))}


@action("travel.book_flight", **BOOKING)
async def book_flight(args: Booking, idempotency_key: str) -> str:
    return await _book(travel.book_flight, args, idempotency_key)


@action("travel.book_hotel", **BOOKING)
async def book_hotel(args: Booking, idempotency_key: str) -> str:
    return await _book(travel.book_hotel, args, idempotency_key)


@action("travel.book_car", **BOOKING)
async def book_car(args: Booking, idempotency_key: str) -> str:
    return await _book(travel.book_car, args, idempotency_key)


@action("travel.cancel_flight", **BOOKING)
async def cancel_flight(args: Cancellation, idempotency_key: str) -> None:
    await travel.cancel_flight(args.ref, idempotency_key)


@action("travel.cancel_hotel", **BOOKING)
async def cancel_hotel(args: Cancellation, idempotency_key: str) -> None:
    await travel.cancel_hotel(args.ref, idempotency_key)


@action("travel.cancel_car", **BOOKING)
async def cancel_car(args: Cancellation, idempotency_key: str) -> None:
    await travel.cancel_car(args.ref, idempotency_key)


BOOK: dict[Kind, Action[Booking]] = {"flight": book_flight, "hotel": book_hotel, "car": book_car}
CANCEL: dict[Kind, Action[Cancellation]] = {"flight": cancel_flight, "hotel": cancel_hotel, "car": cancel_car}


# Missing feature: the runtime discards an action's return value, so the booking
# reference a cancellation needs never reaches the step. It is recovered by
# replaying the booking with the effect's idempotency key, which the provider
# answers from its deduplication record (assumed to last 24 hours). Its answer is
# kept for the life of the case.
@tool("travel.booking_ref", version="1", retry=Retry(max_attempts=3, backoff=timedelta(seconds=1)))
async def booking_ref(kind: Kind, trip_id: str, idempotency_key: str) -> str:
    book = {"flight": travel.book_flight, "hotel": travel.book_hotel, "car": travel.book_car}[kind]
    return await book(trip_id, idempotency_key)


@wf.step
async def book(ctx: Ctx, trip: Trip) -> Booked:
    refs: dict[str, str] = {}
    for kind in ORDER:
        handle = ctx.act(BOOK[kind], Booking(trip_id=trip.trip_id))
        try:
            await ctx.confirmed(handle)
        except EffectFailedError:
            return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs=refs, failed=kind)
        refs[kind] = await ctx.tool(booking_ref, kind, trip.trip_id, handle.effect_id)
    return Booked(trip_id=trip.trip_id, traveller_id=trip.traveller_id, refs=refs)


@wf.step(after=book)
async def settle_trip(ctx: Ctx, b: Booked) -> str:
    if b.failed is None:
        itinerary = ", ".join(f"{kind} {b.refs[kind]}" for kind in ORDER)
        mail = Email(ref=b.trip_id, purpose="itinerary", customer_id=b.traveller_id,
                     subject="Your trip is booked", body=itinerary)
    else:
        for kind in reversed([k for k in ORDER if k in b.refs]):
            # One at a time, newest first. A cancellation that fails fails the run,
            # which leaves the case for an operator.
            await ctx.confirmed(ctx.act(CANCEL[kind], Cancellation(trip_id=b.trip_id, ref=b.refs[kind])))
        mail = Email(ref=b.trip_id, purpose="not-booked", customer_id=b.traveller_id,
                     subject="We could not book your trip", body=f"The {b.failed} could not be booked.")
    ctx.act(send_mail, mail)
    ctx.finish()
    return mail.purpose
