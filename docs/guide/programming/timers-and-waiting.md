# Timers and waiting on data

This page shows how a workflow waits: for a duration, until a time, until a row satisfies a condition, for an event, or for a window in which it stays reactive. It is for anyone whose process spans hours or days.

Every wait is a read. A timer is a key the clock writes once its deadline passes. The run that waits ends **pending** and costs nothing while it waits: no process, no poll. When the key appears, the body runs again and the wait returns. See [Time](../concepts/time.md).

## Deadlines are fixed by the first run

A duration is counted from the first run that reached the wait. Later runs read the stored deadline, so a re-run never pushes a deadline back. A deadline computed from data, with `sleep_until` or `keep_open(until=)`, moves when the data does.

## Sleep for a duration

```python
await ctx.sleep(timedelta(days=3), name="follow-up")
ctx.act(send_email, Email(case_id=ctx.key, purpose="follow-up", customer_id=t.customer_id, body=FOLLOW_UP))
```

`name` identifies the timer and must be unique within the case, or within the step or iteration that sleeps.

## Sleep until a time

```python
await ctx.sleep_until(order.promised_at, name="promised")
```

`when` must be a timezone-aware `datetime`. A naive one raises `UsageError`, because it would be read in each host's local zone. Use it for deadlines taken from data, such as a promised delivery date.

## Wait until a row satisfies a condition

`ctx.until(view, key, predicate, *, timeout=None, name=None)` waits until the row exists and `predicate(row)` holds, then returns the row. With `timeout=`, it returns `None` once the deadline passes first.

```python
shipped = await ctx.until(shipments, o.order_id, lambda r: r.tracking_no is not None,
                          timeout=timedelta(days=2))
if shipped is None:
    return Remedy(kind="escalate", rationale="the order did not ship in two days")
```

The row is read on every run, so a later run returns the row as soon as the predicate holds, even after a timeout returned `None`. Write the code after the timeout so that both paths are acceptable, or move the decision into a [step](steps.md) to fix whichever came first.

## Wait for an event

Your application sends events with `Client.send(workflow, case_id, name, payload)`. `ctx.signal(name, *, timeout=None)` waits for the first event of that name and returns its payload.

```python
try:
    answer = await ctx.signal("customer_reply", timeout=timedelta(days=3))
except SignalTimeoutError:
    return Remedy(kind="reply_only", rationale="closed without a reply")
```

The deadline is fixed when the body first waits. An event sent after it is ignored, so a timed-out signal stays timed out. To see every event of a name, use [`ctx.events`](reading-data.md#read-events).

## Keep a case open

`ctx.keep_open(duration=None, *, until=None, name="watch")` keeps the case reactive after the body returns. Returning does not end the case until the deadline: a change to anything the body read re-runs it, and each accepted run withdraws or undoes what it omits. When the timer fires, the body runs once more, and that run ends the case.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ctx.keep_open(timedelta(days=120))               # track chargebacks for 120 days
    if ctx.get(payments, ticket.order_id, fields=("open_chargeback",)).open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    ...
```

Pass exactly one of `duration` and `until`. Call it only from the workflow body, not from a step, an iteration, a check or a handler. A body that changes its mind should return rather than wait: a pending run holds everything earlier runs declared, while a returning run lets the engine withdraw.

To end a case early on a signal, call `keep_open` conditionally:

```python
if not ctx.events("closed"):
    ctx.keep_open(timedelta(days=30))
```

## Timeouts on other waits

| Call | With `timeout=` |
|---|---|
| `ctx.approval` | returns a `Decision` with outcome `"timed_out"` |
| `ctx.tool` | raises `ToolTimeoutError` |
| `ctx.signal` | raises `SignalTimeoutError` |
| `ctx.child` | raises `ChildTimeoutError` |
| `ctx.step` | raises `ChildTimeoutError` |
| `ctx.until` | returns `None` |
| `ctx.act` | raises `EffectTimeoutError` |

Each deadline is fixed when the body first waits. An answer stamped before the deadline wins, including one that becomes visible just after it. See [Time](../concepts/time.md).

## Testing timers

A `Simulation` compresses time: every duration the SDK uses is divided by `time_scale`, and `sim.advance(by)` lets a duration pass. `run_step` fires a timer only when its deadline is at or before the `now=` you pass. See [Testing workflows](testing.md).

## Related

- [Time](../concepts/time.md)
- [Reference: `ctx.sleep`](../reference/ctx.md#ctxsleep), [`ctx.sleep_until`](../reference/ctx.md#ctxsleep_until), [`ctx.until`](../reference/ctx.md#ctxuntil), [`ctx.signal`](../reference/ctx.md#ctxsignal), [`ctx.keep_open`](../reference/ctx.md#ctxkeep_open)
