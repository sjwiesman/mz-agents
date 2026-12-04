# A saga with explicit undo

This recipe books a flight, a hotel and a car in order and, if any booking fails, cancels the ones already made, newest first. It is for developers who coordinate several external systems that offer no shared transaction.

## The problem

A trip needs three bookings. Each provider returns a booking reference and offers a cancellation by reference. If the hotel refuses, the flight must be cancelled and the car never attempted. The traveller gets either the itinerary or a "could not book" mail. A traveller who cancels before departure gets every booking cancelled. Once the trip departs, the bookings are final.

## The code

```python
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta

from pydantic import BaseModel

from mz_workflows import Action, Ctx, EffectFailedError, Endpoint, Idempotent, Retry, Workflow, action, view
from support.clients import SoldOut, travel
from support.common import DAY, Email, send_mail


class Trip(BaseModel):
    trip_id: str
    traveller_id: str
    departs_at: datetime


trips = view("travel.trips", key="trip_id", row=Trip)  # A trip leaves when the traveller cancels it.


class Booking(BaseModel):
    trip_id: str


class Cancellation(BaseModel):
    trip_id: str
    ref: str


def booking(
    kind: str,
    book: Callable[[str, str], Awaitable[str]],
    cancel: Callable[[str, str], Awaitable[None]],
) -> Action[Booking, str]:
    """The booking action for `kind`, whose undo is its cancellation."""
    options = dict(
        key=("trip_id",),
        settle=timedelta(seconds=5),
        idempotency=Idempotent(ttl=DAY),
        retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)),
    )

    @action(f"travel.cancel_{kind}", **options)
    async def undo(args: Cancellation, idempotency_key: str) -> None:
        await cancel(args.ref, idempotency_key)

    @action(
        f"travel.book_{kind}",
        **options,
        permanent=(SoldOut,),
        undo=undo,
        undo_args=lambda b, ref: Cancellation(trip_id=b.trip_id, ref=ref),
    )
    async def do(args: Booking, idempotency_key: str) -> str:
        return await book(args.trip_id, idempotency_key)  # The booking reference.

    return do


BOOK = {
    "flight": booking("flight", travel.book_flight, travel.cancel_flight),
    "hotel": booking("hotel", travel.book_hotel, travel.cancel_hotel),
    "car": booking("car", travel.book_car, travel.cancel_car),
}

wf = Workflow("trip", cases=trips, grace=timedelta(0))


@wf.run
async def trip(ctx: Ctx, t: Trip) -> dict[str, str] | None:
    refs: dict[str, str] = {}
    try:
        for kind, book in BOOK.items():
            refs[kind] = await ctx.maintain(book, Booking(trip_id=t.trip_id))
    except EffectFailedError:
        await ctx.undo()
        ctx.commit(send_mail, Email(ref=t.trip_id, purpose="not-booked", customer_id=t.traveller_id,
                                    subject="We could not book your trip", body="One of the bookings failed."))
        return ctx.end(None)
    itinerary = ", ".join(f"{kind} {ref}" for kind, ref in refs.items())
    ctx.commit(send_mail, Email(ref=t.trip_id, purpose="itinerary", customer_id=t.traveller_id,
                                subject="Your trip is booked", body=itinerary))
    await ctx.sleep_until(t.departs_at, name="departure")
    for book in BOOK.values():  # Departed: every booking stays.
        ctx.commit(book, Booking(trip_id=t.trip_id))
    return ctx.end(refs)


ENDPOINT = Endpoint(
    [wf],
    actions=[*BOOK.values(), *(b.undo for b in BOOK.values()), send_mail],
    views=[trips],
    code_version="trips-1",
)
```

How it works:

- **Each booking declares its cancellation as `undo=`.** `undo_args` builds the cancellation from the booking's arguments and the reference the booking returned. The undo is an action like any other, with its own retries and idempotency.
- **The bookings are maintained.** A booking is reversible until departure, then final: the "reversible for a while, then not" row of [Choosing maintain or commit](../programming/maintain-or-commit.md). The mails are committed.
- **The body books in order and awaits each booking.** `await ctx.maintain(...)` returns the reference, or raises `EffectFailedError` if the provider refused.
- **`await ctx.undo()`** first waits for what the case has in flight: bookings that are `attempting`, and bookings this run declared that the gate has not sent yet. It then undoes the case's maintained effects that are confirmed and not committed, newest confirmed first, one at a time, and returns once every undo is confirmed. The body then returns `ctx.end(None)`, and the case is over. See [Undo](../concepts/undo.md).
- **An undone booking stays undone for this case.** The case asked for the undo, so it keeps the undone issue of each booking. Awaiting a booking that the case's own `ctx.undo()` compensated raises `EffectUndoneError`, a subclass of `EffectFailedError`. So every later run lands in the `except` branch again, calls `ctx.undo()`, and finds nothing left to undo. To book again, pass the error as `reissue=`.

- **The traveller cancelling ends the case.** Deleting the trip's row from `travel.trips` ends the case, and the engine undoes every booking the case maintains and did not commit. `client.stop("trip", trip_id)` and `mz-workflows stop trip <trip_id>` do the same. No code in the workflow is involved. See [Operations](../operations/index.md).
- **Departure commits the bookings.** The body sleeps until `departs_at`, then returns `ctx.end(refs)`. The sleeping run is the case's decision until departure: it waits only for time, so the engine accepts it and the bookings it maintains stand. The run after departure commits every booking before it ends, so cancelling the trip afterwards undoes nothing.

## When things happen

| Situation | What happens |
|---|---|
| All three bookings succeed | The itinerary mail goes out with three references. |
| The hotel refuses | The flight is cancelled. The car is never attempted. The traveller gets "could not book". |
| The car refuses | The hotel is cancelled, then the flight. |
| A cancellation fails after its retries | `ctx.undo()` raises an `EffectFailedError` for it and the run fails. The case waits for an operator, and the booking appears in the stuck compensations list. |
| A booking ends `unknown` | Awaiting it raises `EffectUnknownError`, which is not an `EffectFailedError`, so the run fails and the case waits for an operator. See [Report an unknown effect](unknown-effects.md). |
| A booking is `unknown` when the saga unwinds | `ctx.undo()` leaves that booking in place. If it exists at the provider, an operator cancels it by hand. |
| Another trip shares a booking with this one | Effects are shared by content. The undo waits until every case that owns the booking asks for it, or stops owning it. |
| The traveller cancels after the trip was booked, before departure | The case ends because its row left. Car, hotel and flight are cancelled. The itinerary mail stays sent. |
| The traveller cancels while the hotel booking is in its settle window | The hotel booking is withdrawn and never sent. The flight is cancelled. |
| The trip departs | The case ends with `ctx.end(refs)`, and the three bookings are committed. Deleting the row afterwards cancels nothing. |

## Pitfalls

- **Only maintained effects are undone.** A committed mail stays sent. An effect the case committed, or that `ctx.end` committed, is left in place. An effect that ends `unknown` is not undone. An operator who finds it at the target reverses it by hand. See [unknown effects in a saga](../operations/unknown-effects.md#unknown-effects-in-a-saga).
- **Keep the undo's attempts generous.** An undo that ends `failed` after one transient refusal leaves the booking in place for an operator. Give undo actions a `Retry` with several attempts.
- **Await each booking.** A booking declared without `await` is fire and forget. The loop would declare all three at once, and the gate would send them in parallel.
- **Let the provider decide availability.** Raise a type listed in `permanent=` for a refusal that retrying cannot fix, such as a sold-out hotel. An unclassified exception from an action body is treated as `unknown`, because the SDK cannot tell whether the request was sent.
- **The cases view carries the cancellation.** The only reaction is the row leaving. Without a cases view, start the case with `client.start` and stop it with `client.stop` to cancel. Apart from that, a saga is about as long here as in other engines.

## See also

- [Undo](../concepts/undo.md), [Effects](../concepts/effects.md), [Ownership](../concepts/ownership.md)
- [Report an unknown effect](unknown-effects.md), for a booking whose outcome is unknown
- [Choosing maintain or commit](../programming/maintain-or-commit.md)
- [Reference](../reference/index.md) for `ctx.maintain`, `ctx.undo`, `ctx.end`, `@action(undo=, undo_args=)` and `Client.stop`
