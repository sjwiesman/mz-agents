# Choices and parallel waits

This page shows how to wait for whichever of several things happens first with `ctx.first`, and for several things at once with `ctx.all`. It is for anyone whose workflow races an approval against a deadline, a reply against an expiry, or issues independent calls together.

Both take **waits**: the `Pending` values that `ctx.observe`, `ctx.approval`, `ctx.child`, `ctx.sleep`, `ctx.signal`, `rows.until`, `ctx.step`, `ctx.maintain` and `ctx.commit` return. Pass them unawaited. `ctx.first` and `ctx.all` await them for you.

## Take the first of several waits

```python
i, value = await ctx.first(
    ctx.approval("refund", show=offer, queue="refunds"),
    ctx.sleep(timedelta(days=2), name="expiry"),
    name="refund_or_expiry",
)
if i == 1:
    return Remedy(kind="reply_only", rationale="the offer expired")
decision = value
```

`ctx.first(*waits, name)` returns `(index, value)`: the position of the wait that resolved and its value.

The choice is a sealed scope of the case, named `name`. Once the engine seals it, every later run gets the same index and value, and a wait that resolves later changes nothing. The approval that lost leaves the queue. A child that lost keeps running while this case declares it.

Until the choice is sealed, when several waits have resolved by the time a run looks, the earliest in argument order wins. Put the outcome you prefer first.

A wait that raises while no earlier one has resolved makes the await raise that error, and nothing is sealed.

### A deadline race versus `ctx.first`

Many calls take `timeout=` directly: `ctx.approval` returns a `"timed_out"` decision, `ctx.observe` raises `ObservableTimeoutError`, `ctx.signal` raises `SignalTimeoutError`, `ctx.child` raises `ChildTimeoutError`. Prefer `timeout=` when the alternative is only a deadline. Use `ctx.first` when the alternatives are two real events, or when you want the choice fixed as a sealed scope.

## Wait for several at once

`ctx.all(*waits)` awaits every item and returns their values as a tuple, in order. Every unanswered call is issued in the same round, so independent calls run in parallel.

```python
intent, tracking, verdict = await ctx.all(
    ctx.observe(classify, classify_prompt(ticket)),
    ctx.observe(track, order.tracking_no) if order.tracking_no else None,
    ctx.child(fraud_review, ticket.customer_id, FraudInput(customer_id=ticket.customer_id), output=FraudVerdict),
)
```

- `None` items pass through as `None`, which suits optional calls.
- Every item is looked up before anything is raised. If any item waits, the whole waits. Otherwise the first error, in item order, is raised.
- Typed overloads give precise tuple types for up to four items.

Awaiting the same calls one after another issues them one round at a time, each a pass through the engine. Use `ctx.all` whenever the calls do not depend on each other.

## Rules

- `ctx.first` needs at least one wait, and raises `UsageError` with none.
- `name` must be unique within the step or iteration the body is in. Reaching one name twice in a run raises `UsageError`.
- If a sealed choice's index is out of range for the waits a later run passes, the await raises `UsageError`. Keep the order and number of waits stable for a given name.
- A check (`@action.hold_while`) may only read, so `ctx.first` raises `UsageError` there.

## Related

- [Time](../concepts/time.md)
- [Reference: `ctx.first`](../reference/ctx.md#ctxfirst), [`ctx.all`](../reference/ctx.md#ctxall)
