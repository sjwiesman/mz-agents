# Timers and waiting on data

This page shows how a workflow waits: for a duration, until a time, until a row satisfies a condition, or for an event, and how a wait sets when a case ends. It is for anyone whose process spans hours or days.

Every wait is a read. A timer is a key the clock writes once its deadline passes. The run that waits ends **pending** and costs nothing while it waits: no process, no poll. When the key appears, the body runs again and the wait returns. See [Time](../concepts/time.md).

## Deadlines are fixed by the first run

A duration is counted from the first run that reached the wait. Later runs read the stored deadline, so a re-run never pushes a deadline back. A deadline computed from data, with `sleep_until`, moves when the data does.

## Sleep for a duration

```python
await ctx.sleep(timedelta(days=3), name="follow-up")
ctx.commit(send_email, Email(case_id=ctx.case_id, purpose="follow-up", customer_id=t.customer_id, body=FOLLOW_UP))
```

`name` identifies the timer and must be unique within the case, or within the step or iteration that sleeps.

## Sleep until a time

```python
await ctx.sleep_until(order.promised_at, name="promised")
```

`when` must be a timezone-aware `datetime`. A naive one raises `UsageError`, because it would be read in each host's local zone. Use it for deadlines taken from data, such as a promised delivery date.

## Act on a timer without waiting

`ctx.sleep` and `ctx.sleep_until` return a `Timer`. Await it to wait, or read its `fired` to go on either way:

```python
if ctx.sleep_until(inv.due_at + p.suspend_after, name="suspend").fired:
    ctx.maintain(suspend, Suspension(customer_id=inv.customer_id, invoice_id=ctx.key))
    return "suspended"
return "dunning"
```

Reading `fired` records the timer as a read of the run and does not wait. The run finishes, and the engine runs the body again when the timer fires, as for any read that changes. It counts as awaiting the timer.

A run that awaits only timers not yet due is a *timed wait*. Nothing but the clock can end it before its deadline, so the engine accepts it as the case's decision until then: what it declared stands, and what earlier runs declared that it has not reached is withdrawn. If the policy moves the suspension's deadline out after the suspension was sent, the awaited body's next run waits for the new deadline and the engine lifts the suspension, as it does for the body that reads `fired`. A wait on anything an answer can end (an approval, an observation, a row, an event, a race with `timeout=`) holds what earlier runs declared until it is answered.

The two forms differ in three ways. `fired` gives an else-branch: act while the deadline is ahead. It gives a current outcome: the run is done and returns `"dunning"`, while an awaited body returns nothing until it finishes and the case's outcome stays that of its newest done run. And it lets deadlines act independently: awaits in sequence make each step wait for the one before, so a reminder moved later also postpones the suspension behind it, while one `fired` test per deadline lets each act by itself. Inside a step or an iteration, await: a `fired` read that is false lets the scope end, and its seal fixes "not fired" for good. `EffectHandle.confirmed`, `PendingApproval.answered` and `rows.get` are the same kind of read for an effect, an approval and a row. `mz-workflows why` and `Client.held_by_wait` show what a waiting case holds.

## Wait until a row satisfies a condition

`ctx.rows(view).until(key, predicate=None, *, timeout=None, name=None)` waits until the row exists and `predicate(row)` holds, then returns the row. With `timeout=`, it returns `None` once the deadline passes first, so its result is `T | None`. Without one it is just `T`.

```python
shipped = await ctx.rows(shipments).until(
    o.order_id, lambda r: r.tracking_no is not None, timeout=timedelta(days=2)
)
if shipped is None:
    return Remedy(kind="escalate", rationale="the order did not ship in two days")
```

Bind the rows with `fields=` to wait on only the columns the predicate needs. A wait on `status` alone does not wake each time the carrier updates another column of the shipment:

```python
delivered = await ctx.rows(shipments, fields=("status",)).until(
    tracking_no, lambda s: s.status == "delivered", timeout=timedelta(days=7)
)
```

Without a predicate, `until` waits for the row to exist. It is `rows[key]` with a deadline:

```python
order = await ctx.rows(orders).until(ticket.order_id, timeout=timedelta(hours=1))
if order is None:
    return Remedy(kind="escalate", rationale="the order never arrived")
```

The row is read on every run, so a later run returns the row as soon as the predicate holds, even after a timeout returned `None`. Write the code after the timeout so that both paths are acceptable, or move the decision into a [step](steps.md) to fix whichever came first.

## Wait for an event

Your application sends events with `Client.send(workflow, case_id, name, payload)`. `ctx.signal(name, *, timeout=None)` waits for the first event of that name and returns its payload. An event counts from when the runtime publishes it, a moment after `send` returns: one published after the deadline does not win, even if it was sent before.

```python
try:
    answer = await ctx.signal("customer_reply", timeout=timedelta(days=3))
except SignalTimeoutError:
    return Remedy(kind="reply_only", rationale="closed without a reply")
```

The deadline is fixed when the body first waits. An event sent after it is ignored, so a timed-out signal stays timed out. To see every event of a name, use [`ctx.events`](reading-data.md#read-events).

## End a case at a time

A case lives until its row leaves the cases view, it is stopped, or its body returns `ctx.end`. To keep a case tracking the data for a window and then make what it maintains permanent, sleep until the window closes and end:

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    order = ctx.rows(orders)[ticket.order_id]
    if ctx.rows(payments, fields=("open_chargeback",))[ticket.order_id].open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    remedy = await ctx.step(choose, await ctx.step(triage, ticket))
    if remedy.kind == "refund":
        ctx.maintain(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    await ctx.sleep_until(order.paid_at + timedelta(days=120), name="window")
    if remedy.kind == "refund":
        ctx.commit(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    return ctx.end(remedy)
```

Until the timer fires, a change to anything the body read re-runs it, and each accepted run withdraws or undoes what it omits. A run that returns early, as the chargeback branch does, returns the case's current outcome and keeps the case live. When the timer fires, the run that reaches the end commits the refund and ends the case.

To make one effect permanent at a time while the case goes on, pass `commit_after=` or `commit_at=` to `ctx.maintain`. To end a case on an event, end when the event is there:

```python
if ctx.events("closed"):
    return ctx.end(turns.state)
```

A body that changes its mind should return, or wait only for time, rather than wait on an answer: a run pending on an approval, an observation or a row holds everything earlier runs declared, while a returning run, and a run that waits only on timers not yet due, lets the engine withdraw.

## Timeouts on other waits

| Call | With `timeout=` |
|---|---|
| `ctx.approval` | returns a `Decision` with outcome `"timed_out"` |
| `ctx.observe` | raises `ObservableTimeoutError` |
| `ctx.signal` | raises `SignalTimeoutError` |
| `ctx.child` | raises `ChildTimeoutError` |
| `ctx.step` | raises `ChildTimeoutError` |
| `rows.until` | returns `None` |
| `ctx.maintain`, `ctx.commit` | awaiting the handle raises `EffectTimeoutError` |

Each deadline is fixed when the body first waits. An answer stamped before the deadline wins, including one that becomes visible just after it. See [Time](../concepts/time.md).

## Testing timers

A `Simulation` compresses time: every duration the SDK uses is divided by `time_scale`, and `sim.advance(by)` lets a duration pass. `run_step` fires a timer only when its deadline is at or before the `now=` you pass. See [Testing workflows](testing.md).

## Related

- [Time](../concepts/time.md)
- [Reference: `ctx.sleep`](../reference/ctx.md#ctxsleep), [`ctx.sleep_until`](../reference/ctx.md#ctxsleep_until), [`rows.until`](../reference/ctx.md#rowsuntil), [`ctx.signal`](../reference/ctx.md#ctxsignal), [`ctx.end`](../reference/ctx.md#ctxend)
