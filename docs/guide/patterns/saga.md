# A saga with explicit undo

This recipe books a flight, a hotel and a car in order and, if any booking fails, cancels the ones already made, newest first. It is for developers who coordinate several external systems that offer no shared transaction.

## The problem

A trip needs three bookings. Each provider returns a booking reference and offers a cancellation by reference. If the hotel refuses, the flight must be cancelled and the car never attempted. The traveller gets either the itinerary or a "could not book" mail. An operator must be able to cancel a booked trip later.

## The code

```python
from collections.abc import Awaitable, Callable
from datetime import timedelta

from pydantic import BaseModel

from mz_agents.sdk import Action, Ctx, EffectFailedError, Endpoint, Idempotent, Retry, Workflow, action
from support.clients import SoldOut, travel
from support.common import DAY, Email, send_mail


class Trip(BaseModel):
    trip_id: str
    traveller_id: str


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

wf = Workflow("trip")


@wf.run
async def trip(ctx: Ctx, t: Trip) -> dict[str, str] | None:
    refs: dict[str, str] = {}
    try:
        for kind, book in BOOK.items():
            refs[kind] = await ctx.act(book, Booking(trip_id=t.trip_id))
    except EffectFailedError:
        await ctx.undo()
        ctx.act(send_mail, Email(ref=t.trip_id, purpose="not-booked", customer_id=t.traveller_id,
                                 subject="We could not book your trip", body="One of the bookings failed."))
        return None
    itinerary = ", ".join(f"{kind} {ref}" for kind, ref in refs.items())
    ctx.act(send_mail, Email(ref=t.trip_id, purpose="itinerary", customer_id=t.traveller_id,
                             subject="Your trip is booked", body=itinerary))
    return refs


ENDPOINT = Endpoint(
    [wf],
    actions=[*BOOK.values(), *(b.undo for b in BOOK.values()), send_mail],
    code_version="trips-1",
)
```

How it works:

- **Each booking declares its cancellation as `undo=`.** `undo_args` builds the cancellation from the booking's arguments and the reference the booking returned. The undo is an action like any other, with its own retries and idempotency.
- **The body books in order and awaits each booking.** `await ctx.act(...)` returns the reference, or raises `EffectFailedError` if the provider refused.
- **`await ctx.undo()`** first waits for what the case has in flight: bookings that are `attempting`, bookings this run declared that the gate has not sent yet, and an operator's decision on any booking that is `unknown`. It then undoes the case's confirmed effects that declare an undo, newest confirmed first, one at a time, and returns once every undo is confirmed. See [Undo](../concepts/undo.md).
- **An undone booking stays undone for this case.** The case asked for the undo, so it keeps the undone issue of each booking. Awaiting a booking that the case's own `ctx.undo()` compensated raises `EffectUndoneError`, a subclass of `EffectFailedError`. So every later run lands in the `except` branch again, calls `ctx.undo()`, and finds nothing left to undo. To book again, pass the error as `reissue=`.

To cancel a booked trip, an operator or your application calls `client.cancel("trip", trip_id)`, or runs `mz-agents cancel`. The case is removed even if it finished. Its bookings become orphans, and each one's declared cancellation runs, newest booking first. No code in the workflow is involved. See [Operations](../operations/index.md).

## When things happen

| Situation | What happens |
|---|---|
| All three bookings succeed | The itinerary mail goes out with three references. |
| The hotel refuses | The flight is cancelled. The car is never attempted. The traveller gets "could not book". |
| The car refuses | The hotel is cancelled, then the flight. |
| A cancellation fails after its retries | `ctx.undo()` raises an `EffectFailedError` for it and the run fails. The case waits for an operator, and the booking appears in the stuck compensations list. |
| A booking ends `unknown` | Awaiting it waits for an operator's decision. On `abandon` the await raises `EffectAbandonedError`, an `EffectFailedError`, and the saga unwinds the rest. On `done` or `reissue` it carries on. |
| A booking is `unknown` when the saga unwinds | `ctx.undo()` waits for the operator's decision, then leaves that booking in place whatever the choice. After `done`, the booking exists at the provider, and the operator cancels it by hand. |
| Another trip shares a booking with this one | Effects are shared by content. The undo waits until every case that owns the booking asks for it, or stops owning it. |
| The trip is cancelled with `client.cancel` after it was booked | Car, hotel and flight are cancelled in that order. |

## Pitfalls

- **Only confirmed effects with an undo are undone.** A mail that already went out stays sent, and an effect whose action declares no `undo=` is left in place. An effect the case owns that ends `unknown` makes `ctx.undo()` wait for the operator's decision, and is not undone after it. An operator who decides `done` reverses the write by hand. See [unknown effects in a saga](../operations/unknown-effects.md#unknown-effects-in-a-saga).
- **Hand-written undos are not ordered for you.** A body that declares cancellations itself with `ctx.act(..., compensates=)` instead of calling `ctx.undo()` sends them in the order it declares and awaits them.
- **Keep the undo's attempts generous.** An undo that ends `failed` after one transient refusal leaves the booking in place for an operator. Give undo actions a `Retry` with several attempts.
- **Await each booking.** A booking declared without `await` is fire and forget. The loop would declare all three at once, and the gate would send them in parallel.
- **Let the provider decide availability.** Raise a type listed in `permanent=` for a refusal that retrying cannot fix, such as a sold-out hotel. An unclassified exception from an action body is treated as `unknown`, because the SDK cannot tell whether the request was sent.
- **No reaction is involved.** A saga reads nothing that changes. It is about as long here as in other engines.

## See also

- [Undo](../concepts/undo.md), [Effects](../concepts/effects.md), [Ownership](../concepts/ownership.md)
- [Report an unknown effect](unknown-effects.md), for a booking whose outcome is unknown
- [Reference](../reference/index.md) for `ctx.undo`, `@action(undo=, undo_args=)` and `Client.cancel`
