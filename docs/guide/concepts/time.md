# Time

This page explains how time works in a workflow: the clock a body reads, timers as reads, deadlines fixed by the first run, timeouts, `ctx.until`, and what happens to time while the runtime is down. It is for workflow authors who write waits and timeouts.

## The clock: `ctx.now`

`ctx.now` is the instant of the run's snapshot, `read_at`, as a datetime. It is the only clock a body may read. Do not call `datetime.now()` or `time.time()` in a body. A body that reads the wall clock decides differently on each run with the same inputs, and the engine reads that as a change of mind.

Every time the engine compares, such as a timer's deadline, a settle window, a budget window or an idempotency window, is a time on the database's **logical clock**, the clock that stamps every write. No part of the engine compares a process clock with it.

## Timers are reads

A timer is a key whose writer is the clock. Before its deadline the key is absent. At its deadline the key becomes present. A run that awaited it is rolled back like any other run whose read changed, and the body runs again past the wait.

```python
await ctx.sleep(timedelta(days=3), name="customer_grace")
```

No scheduler process holds the timer. The timer is a row that appears at its instant.

## Deadlines are fixed by the first run

The first run that reaches a timed wait fixes its deadline. Later runs get the same deadline, so a re-run cannot push it back:

| Wait | Deadline |
|---|---|
| `ctx.sleep(duration, name=)` | `duration` after the first run that reached it |
| `ctx.approval(..., timeout=)`, `ctx.tool(..., timeout=)`, `ctx.signal(..., timeout=)`, `ctx.child(..., timeout=)`, `ctx.step(..., timeout=)`, `ctx.act(..., timeout=)` | `timeout` after the first run that reached the wait |
| `ctx.keep_open(duration)` | `duration` after the first run that called it |
| `ctx.sleep_until(when, name=)`, `ctx.keep_open(until=)` | `when`, computed from data. A run that computes a different `when` moves it |

Name your timers. The `name=` is what makes the deadline the same timer across runs.

Without this rule, a ticket that re-runs every hour because its order row keeps changing would never reach its four-hour approval timeout.

## Timeouts are races

A wait with `timeout=` is a race between the answer and the deadline. The body reads one key, the race, which resolves once:

- to the answer, if the answer is stamped before the deadline
- to a timeout otherwise.

```python
decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                              queue="refunds", timeout=timedelta(hours=4))
if decision.outcome == "timed_out":
    return Remedy(kind="escalate", rationale="no reviewer answered in four hours")
```

The race is decided by stamps, not by arrival. An answer stamped just before the deadline wins, even if it becomes visible shortly after. A run that read the timeout in between is rolled back, and the next run sees the answer.

Once a race resolves to a timeout it stays that way. An approval answered after the deadline does not count. A signal sent after the deadline is ignored.

## `ctx.until`: wait for a row to satisfy a condition

`ctx.until(view, key, predicate, timeout=)` waits until a row exists and the predicate holds:

```python
shipped = await ctx.until(orders, ticket.order_id, lambda r: r.tracking_no is not None,
                          timeout=timedelta(days=2))
if shipped is None:
    return Remedy(kind="reship", rationale="the order did not ship in two days")
```

It is a read of the row plus a named timer, not a race. That has two consequences:

- **It is level-triggered.** Each run reports the row as it is at that run's snapshot. A predicate that held briefly between two runs is not seen.
- **A late row still counts.** After the timeout returned `None`, a later run returns the row as soon as the predicate holds. If your body must not change its mind after a timeout, record the decision in a step.

## While the runtime is down

The clock keeps running during an outage. Timers keep becoming due and settle windows keep elapsing. Nothing is invoked or sent while the runtime is down, and no deadline is lost. When it restarts, it meets every timer that fired in the meantime and runs those cases.

## Next

Read [Guarantees](guarantees.md) for what the engine promises.
