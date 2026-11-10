"""S7. Book flight, hotel and car, compensating in reverse on permanent failure.

Restate's saga pattern is plain code: push an undo step after each booking
succeeds, and on a TerminalError run the stack in reverse. Transient failures
never reach the except block because ctx.run retries them. Cancelling the
invocation from the admin API also raises TerminalError at the next await,
so an operator cancel runs the same compensations.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import restate
from restate import TerminalError, WorkflowContext

from comparisons.common.services import PermanentFailure, mail, travel


def terminal_on_refusal(book: Callable[[str, str], Awaitable[str]]) -> Callable[[str, str], Awaitable[str]]:
    async def call(trip_id: str, idempotency_key: str) -> str:
        try:
            return await book(trip_id, idempotency_key)
        except PermanentFailure as e:
            raise TerminalError(str(e)) from e

    return call


STEPS = [
    ("flight", travel.book_flight, travel.cancel_flight),
    ("hotel", travel.book_hotel, travel.cancel_hotel),
    ("car", travel.book_car, travel.cancel_car),
]

trip_booking = restate.Workflow("TripBooking")


@trip_booking.main()
async def run(ctx: WorkflowContext, traveller_id: str) -> dict[str, str]:
    trip_id = ctx.key()
    refs: dict[str, str] = {}
    compensations: list[tuple[str, Callable[[str, str], Awaitable[None]], str]] = []
    try:
        for name, book, cancel in STEPS:
            ref = await ctx.run_typed(
                f"book {name}",
                terminal_on_refusal(book),
                restate.RunOptions(type_hint=str),
                trip_id,
                f"{trip_id}:book:{name}",
            )
            refs[name] = ref
            compensations.append((name, cancel, ref))
    except TerminalError:
        for name, cancel, ref in reversed(compensations):
            await ctx.run_typed(
                f"cancel {name}", cancel, restate.RunOptions(), ref, f"{trip_id}:cancel:{name}"
            )
        await ctx.run_typed(
            "email failure",
            mail.send,
            to_customer_id=traveller_id,
            subject="We could not book your trip",
            body="One of the bookings failed, so we cancelled the others. You have not been charged.",
        )
        raise

    itinerary = "\n".join(f"{name}: {ref}" for name, ref in refs.items())
    await ctx.run_typed(
        "email itinerary", mail.send, to_customer_id=traveller_id, subject="Your trip is booked", body=itinerary
    )
    return refs
