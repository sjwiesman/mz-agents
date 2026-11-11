"""S7. Book flight, hotel and car, compensating in reverse on permanent failure.

The saga is ordinary Python control flow. Bookings retry transient errors and
stop on `PermanentFailure`. A step that exhausts its retries is also treated
as a permanent failure. Each completed booking pushes its compensation on a
stack, and the workflow's replay restores that stack after a crash.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from dbos import DBOS, SetWorkflowID, error

from comparisons.common.services import PermanentFailure, travel
from comparisons.dbos.s1_refund import send_mail, transient


def _booking_step(name: str, book: Callable[[str, str], Awaitable[str]]):
    @DBOS.step(name=f"s7.{name}", retries_allowed=True, max_attempts=6, should_retry=transient)
    async def step(trip_id: str) -> str:
        return await book(trip_id, f"{trip_id}-{name}")

    return step


def _cancel_step(name: str, cancel: Callable[[str, str], Awaitable[None]]):
    # Compensations must eventually succeed, so they retry for a long time.
    @DBOS.step(name=f"s7.{name}", retries_allowed=True, max_attempts=20, backoff_rate=2.0)
    async def step(trip_id: str, ref: str) -> None:
        await cancel(ref, f"{trip_id}-{name}")

    return step


book_flight = _booking_step("book_flight", travel.book_flight)
book_hotel = _booking_step("book_hotel", travel.book_hotel)
book_car = _booking_step("book_car", travel.book_car)
cancel_flight = _cancel_step("cancel_flight", travel.cancel_flight)
cancel_hotel = _cancel_step("cancel_hotel", travel.cancel_hotel)
cancel_car = _cancel_step("cancel_car", travel.cancel_car)


@DBOS.workflow(name="s7.book_trip")
async def book_trip(trip_id: str, traveller_id: str) -> bool:
    plan = [(book_flight, cancel_flight), (book_hotel, cancel_hotel), (book_car, cancel_car)]
    booked: list[tuple[str, Callable[[str, str], Awaitable[None]]]] = []
    try:
        for book, cancel in plan:
            booked.append((await book(trip_id), cancel))
    except (PermanentFailure, error.DBOSMaxStepRetriesExceeded):
        for ref, cancel in reversed(booked):
            await cancel(trip_id, ref)
        await send_mail(traveller_id, f"Trip {trip_id}", "We could not book your trip. Nothing was charged.")
        return False
    refs = ", ".join(ref for ref, _ in booked)
    await send_mail(traveller_id, f"Trip {trip_id}", f"Your trip is booked: {refs}.")
    return True


async def start_trip(trip_id: str, traveller_id: str) -> None:
    with SetWorkflowID(f"trip-{trip_id}"):
        await DBOS.start_workflow_async(book_trip, trip_id, traveller_id)
