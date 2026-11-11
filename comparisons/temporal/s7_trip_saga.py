"""S7. Book flight, hotel and car, compensating in reverse on failure.

Start with id ``trip:{trip_id}``. Transient errors are retried by the activity
retry policy. ``PermanentFailure`` is non-retryable, so it surfaces at once as
an ActivityError and triggers compensation. Cancellations retry until they
succeed, because a half-cancelled trip is worse than a slow one.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from comparisons.common.services import travel
    from comparisons.temporal import activities as acts
    from comparisons.temporal.activities import DEFAULT_RETRY, SHORT

# The overall deadline turns a provider that never answers into a failure too.
# A booking that timed out may still have gone through, and with no reference
# there is nothing to cancel. The idempotency key lets support find it.
BOOKING = dict(
    start_to_close_timeout=timedelta(minutes=1),
    schedule_to_close_timeout=timedelta(minutes=15),
    retry_policy=DEFAULT_RETRY,
)
CANCEL = dict(
    start_to_close_timeout=timedelta(minutes=1),
    retry_policy=RetryPolicy(maximum_interval=timedelta(minutes=10)),
)


@activity.defn
async def book_flight(trip_id: str, idempotency_key: str) -> str:
    return await travel.book_flight(trip_id, idempotency_key)


@activity.defn
async def book_hotel(trip_id: str, idempotency_key: str) -> str:
    return await travel.book_hotel(trip_id, idempotency_key)


@activity.defn
async def book_car(trip_id: str, idempotency_key: str) -> str:
    return await travel.book_car(trip_id, idempotency_key)


@activity.defn
async def cancel_flight(ref: str, idempotency_key: str) -> None:
    await travel.cancel_flight(ref, idempotency_key)


@activity.defn
async def cancel_hotel(ref: str, idempotency_key: str) -> None:
    await travel.cancel_hotel(ref, idempotency_key)


@activity.defn
async def cancel_car(ref: str, idempotency_key: str) -> None:
    await travel.cancel_car(ref, idempotency_key)


STEPS: list[tuple[str, Callable[..., Awaitable[str]], Callable[..., Awaitable[None]]]] = [
    ("flight", book_flight, cancel_flight),
    ("hotel", book_hotel, cancel_hotel),
    ("car", book_car, cancel_car),
]


@workflow.defn
class TripSagaWorkflow:
    @workflow.run
    async def run(self, trip_id: str, traveller_id: str) -> dict[str, str] | None:
        wf_id = workflow.info().workflow_id
        booked: list[tuple[str, str, Callable[..., Awaitable[None]]]] = []
        try:
            for name, book, cancel in STEPS:
                ref = await workflow.execute_activity(book, args=[trip_id, f"{wf_id}:book:{name}"], **BOOKING)
                booked.append((name, ref, cancel))
        except ActivityError:
            for name, ref, cancel in reversed(booked):
                await workflow.execute_activity(cancel, args=[ref, f"{wf_id}:cancel:{name}"], **CANCEL)
            await workflow.execute_activity(
                acts.send_email,
                args=[traveller_id, "We could not book your trip", "Nothing was charged. Please try other dates."],
                **SHORT,
            )
            return None

        itinerary = {name: ref for name, ref, _ in booked}
        body = "\n".join(f"{name}: {ref}" for name, ref in itinerary.items())
        await workflow.execute_activity(acts.send_email, args=[traveller_id, "Your trip is booked", body], **SHORT)
        return itinerary


ACTIVITIES = [book_flight, book_hotel, book_car, cancel_flight, cancel_hotel, cancel_car]
