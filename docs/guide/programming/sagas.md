# Sagas and `ctx.undo()`

This page shows how to undo maintained work, either automatically when a run withdraws an effect or the case's row leaves, or explicitly with `ctx.undo()` when a sequence of bookings must be unwound. It is for anyone whose effects can be reversed: refunds, reservations, holds.

Only maintained effects are undone, and both ways use the undo action you declare with `@action(undo=...)`.

- **Automatically.** When an accepted run omits a maintained effect that has already been confirmed, and no other case wants it, the effect is an **orphan**, and the engine runs its undo. The same happens to every maintained effect of a case whose row leaves the cases view, or that is stopped. You write no code for this. See [Undo](../concepts/undo.md).
- **Explicitly.** A body calls `await ctx.undo()` to unwind what the case maintains and has not committed, newest confirmed first. This is the saga pattern.

Both forms produce the same undo effect, with the same ID and business key, so a target is undone at most once whichever form asked first.

## Declare the undo actions

Each booking declares its cancellation as `undo=`, and `undo_args=` builds the cancellation's arguments from the booking's arguments and result.

```python
from datetime import datetime, timedelta
from pydantic import BaseModel
from mz_workflows import Ctx, EffectFailedError, Idempotent, Retry, Workflow, action


class Trip(BaseModel):
    trip_id: str
    traveller_id: str
    departs_at: datetime


class Booking(BaseModel):
    trip_id: str


class Cancellation(BaseModel):
    trip_id: str
    ref: str


DAY = timedelta(days=1)


@action("travel.cancel_flight", key=("trip_id",), idempotency=Idempotent(ttl=DAY),
        retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)))
async def cancel_flight(args: Cancellation, idempotency_key: str) -> None:
    await airline.cancel(args.ref, idempotency_key=idempotency_key)


@action("travel.book_flight", key=("trip_id",), settle=timedelta(seconds=5), idempotency=Idempotent(ttl=DAY),
        retry=Retry(max_attempts=5, backoff=timedelta(seconds=2)), permanent=(SoldOut,),
        undo=cancel_flight, undo_args=lambda b, ref: Cancellation(trip_id=b.trip_id, ref=ref))
async def book_flight(args: Booking, idempotency_key: str) -> str:
    return await airline.book(args.trip_id, idempotency_key=idempotency_key)

# book_hotel and book_car are declared the same way.
```

Give undo actions a real retry budget. An undo that ends `failed` or `unknown` leaves its target in place, and the engine does not start it again: an operator takes over.

## Unwind with `ctx.undo()`

The cases view holds the trips a traveller has booked and not cancelled. The body maintains each booking, so a booking holds while the trip does.

```python
trips = view("travel.booked_trips", key="trip_id", row=Trip)
trip = Workflow("trip", cases=trips, grace=timedelta(0))
BOOK = {"flight": book_flight, "hotel": book_hotel, "car": book_car}


@trip.run
async def plan(ctx: Ctx, t: Trip) -> dict[str, str]:
    refs: dict[str, str] = {}
    try:
        for kind, book in BOOK.items():
            refs[kind] = await ctx.maintain(book, Booking(trip_id=t.trip_id))
    except EffectFailedError:
        await ctx.undo()
        ctx.commit(send_email, Email(case_id=ctx.case_id, purpose="not-booked", customer_id=t.traveller_id,
                                     body="One of the bookings failed. Nothing was charged."))
        return ctx.end({})
    ctx.commit(send_email, Email(case_id=ctx.case_id, purpose="itinerary", customer_id=t.traveller_id,
                                 body=", ".join(f"{k} {r}" for k, r in refs.items())))
    await ctx.sleep_until(t.departs_at, name="departure")
    for book in BOOK.values():
        ctx.commit(book, Booking(trip_id=t.trip_id))
    return ctx.end(refs)
```

The case ends in one of three ways:

- **A booking fails.** `ctx.undo()` cancels the bookings that confirmed, the body commits the apology, and `ctx.end` ends the case. The ending run maintains no booking, so nothing is left to commit.
- **The traveller cancels the trip.** The row leaves the cases view, and the engine cancels every booking. The itinerary email was committed and stays sent.
- **The trip departs.** The body commits every booking and returns `ctx.end`. A cancellation after departure changes nothing.

`await ctx.undo()`:

1. Waits for what the case still has open: every effect it owns that is `attempting`, every idle effect this run declared, and an operator's decision on every effect it owns that is `unknown`. So nothing it booked can confirm after the saga ends.
2. Undoes the confirmed effects the case maintains and has not committed, newest confirmed first, one at a time. Committed effects stay.
3. Returns `None` once every undo has confirmed.

If an undo ends `failed`, the await raises `EffectFailedError`, and the case waits there for an operator.

An effect that ended `unknown` is never undone. `ctx.undo()` waits for the operator's decision and then leaves the effect in place, whatever the choice. If the operator decided `done`, the booking exists at the provider, and the operator cancels it by hand if the trip is off. See [Unknown effects](../operations/unknown-effects.md).

### Why the saga reaches `ctx.undo()` again and finds nothing

An undone effect is `compensated`. The saga asked for that undo, so its case keeps the undone issue of the booking, and awaiting it raises `EffectUndoneError`, which is an `EffectFailedError`. So after the hotel fails and the flight is cancelled, every later run of the case awaits the flight booking, gets `EffectUndoneError`, enters the same `except`, calls `ctx.undo()` again, and finds nothing left to undo. The body needs no flag to remember that it already unwound.

To book again after unwinding, pass the error as `reissue=`. Another case that declares the same booking is not bound by this saga's undo: it gets the next issue. See [An undone effect declared again](effect-outcomes.md#an-undone-effect-declared-again).

### Shared effects

Effects are shared across cases by their ID. If another case also owns the flight booking, `ctx.undo()` waits until every owner asks for the undo, or stops owning the booking. A saga never cancels a booking another case still relies on.

## Undo without a saga

Most workflows never call `ctx.undo()`. They maintain what the data justifies, and the engine undoes what a later accepted run omits:

```python
refunds = Workflow("refunds", cases=refund_requests, grace=timedelta(0))


@refunds.run
async def handle(ctx: Ctx, req: RefundRequest) -> Remedy:
    order = ctx.rows(orders)[req.order_id]
    if ctx.rows(payments, fields=("open_chargeback",))[req.order_id].open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    remedy = await ctx.step(choose, await ctx.step(triage, req))
    if remedy.kind == "refund":
        ctx.maintain(refund, Refund(order_id=req.order_id, amount_cents=remedy.amount_cents))
    await ctx.sleep_until(order.paid_at + timedelta(days=120), name="window")
    if remedy.kind == "refund":
        ctx.commit(refund, Refund(order_id=req.order_id, amount_cents=remedy.amount_cents))
    return ctx.end(remedy)
```

When a chargeback opens a month later, the next run returns `reply_only` and omits the refund. Once that run is accepted, the refund is an orphan, and the engine runs `reverse`. If the chargeback clears before the reversal is sent, nothing is undone. If it clears after the reversal confirmed, the next run maintains the refund again under its next issue, and the refund is paid again. See [An undone effect declared again](effect-outcomes.md#an-undone-effect-declared-again). Once the 120-day window closes, the body commits the refund and ends, and no later chargeback reverses it through this case.

The engine undoes an orphan only once every case that declared the effect has **decided**: its latest run is accepted. A case that waits on anything, even an unrelated approval, delays the undo. See [Ownership](../concepts/ownership.md) and [Undo](../concepts/undo.md).

## Choose between them

| Situation | Use |
|---|---|
| The data says the effect is unwanted | Omit it from the run, and let the engine undo it |
| The reason for the whole case is gone | Let the row leave the cases view, or call `Client.stop` |
| A sequence of effects must all succeed or all be reversed | `ctx.undo()` in the failure path, then `ctx.end` |
| The effect must never be taken back, such as an email | `ctx.commit`. See [Choosing maintain or commit](maintain-or-commit.md) |

## Related

- [Undo](../concepts/undo.md)
- [Ownership](../concepts/ownership.md)
- [Reference: `ctx.undo`](../reference/ctx.md#ctxundo), [`@action(undo=)`](../reference/declarations.md#action-decorator)
