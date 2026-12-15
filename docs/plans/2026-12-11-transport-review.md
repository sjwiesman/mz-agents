# Simplifying protocol v2 after review

The [transport design](2026-12-06-endpoint-transport.md) put workers on persistent connections.
The runtime can now spend a long time waiting for a worker. During that wait a case can move,
a grant can be withdrawn, a prior attempt can succeed, or its retry window can close.

Two decisions account for most of the fixes. **One task owns the outcome of an admitted
effect.** It receives late answers and resumes from the outbox after a restart. **The
dispatcher chooses who gets a free credit.** Work waiting for a credit describes what it
needs. It need not remember which limit happened to block it.

Keep the existing SDK, wire messages and outbox states. Assume one runtime per engine as
in [H2 and DD8](https://github.com/sjwiesman/mz-agents/blob/78c90ebb25b1fda406d5b9c1105fc1f590215cb7/formal/MODEL.md). Follow the current [protocol](../protocol.md)
for retries, including the window from the first attempt. Changing how clean refusals
return to the gate is separate work described in the [architecture guide](../guide/operations/architecture.md#not-yet-in-the-engine).

## Implementation order

| Change | Review findings | Code to remove or consolidate |
| --- | --- | --- |
| 1. Scope test cleanup to its creator | 1 | Session-wide database scan and drop |
| 2. Share execution after admission | 2, 3, 6 | Two retry loops, separate recovery decisions and late writes |
| 3. Recheck ddir grants | 4 | Competing interpretations of whether a grant stands |
| 4. Follow the current assignment | 5 | Version cache, guesses and cache invalidation |
| 5. Schedule from current capacity | 8, 9 | Per-pool subtraction and transient throttle queues |
| 6. Preserve worker outcomes and track running bodies | 7, 10 | Lossy error conversion and premature watchdog removal |

Start with cleanup so subsequent verification is safe. Keep the retry work and scheduling
work in separate changes. The two worker fixes can land independently.

## 1. Let each test clean up its own database

Delete `drop_scratch`, `SCRATCH` and the call from the `mz` fixture in `tests/conftest.py`.
Keep the connection check, skip behavior and existing fixture teardown. Drop only the exact
database created by a successful create in that fixture or simulation. Update `CLAUDE.md`.
A killed process can leave a database behind. Clean that up explicitly on the disposable
test instance. There is no need for a new database ownership registry.

**Check** with a fake connection that session startup issues no destructive SQL. Keep the
existing start and stop failure tests in `tests/sim/test_cleanup.py`.

## 2. Give each admitted effect one execution path

Keep admission in `runtime/effects.py` and `ddir/runtime.py`. Materialize reserves and
rechecks a key. ddir consumes a grant. After the first durable `attempting` row, both
engines need the same behavior.

    new admission ── first attempt already recorded ─┐
                                                    ├── one execution task per effect
    restart or sweep ── load recorded attempts ─────┘          │
                                                              ├── get a lease and send
    late success ───────────── signal the same task ───────────┤
                                                              └── write one final outcome

### First consolidate the decisions

Use a small record for the facts needed to resume an effect. Include the effect ID, the
recorded worker version, first attempt time, attempt count, and the original update or
compensation inputs. Distinguish a freshly recorded attempt awaiting handoff from a
recovered attempt whose answer is unknown. They can have identical outbox rows.

- Resolve the action declaration once from the recorded version. Remove the unversioned
  idempotency check in Materialize's `_recover_one`. Keep release of an abandoned
  `admitted` reservation local to Materialize. Feed startup recovery and the sweep through
  the same loader. In ddir, retain the selected version with the existing logged effect
  so replay uses it. This does not require adding rollouts to ddir.
- Use one function for decisions after an answer, with a table of tests. Keep the
  difference between a refusal before handoff, a body answer and a lost answer explicit.
  Once any attempt may have written, that uncertainty survives later refusals.

| Event | Next step |
| --- | --- |
| Success, including a late success while still attempting | Confirm once, including the existing atomic compensation if applicable |
| `NotSent` or `Throttled` | Reuse the recorded attempt, respecting any delay and earlier uncertainty |
| Lost answer or recovered attempt | Retry only if idempotent and within the window. A loss alone does not exhaust the answer budget |
| Body reports `unknown` | Mark uncertain and apply both the answer budget and the window |
| Body reports `retryable` | Apply the answer budget and any existing uncertainty |
| Permanent failure or exhausted retries | Finish `unknown` if uncertain, otherwise `failed` |

### Then move the loop into one place

Extract one async function in `runtime/` for leasing, delay, dispatch and the decisions above.
Give it narrow engine operations for reading current state and time, appending an attempt,
and finishing the effect. Keep SQL, connection handling, ddir ticks, WAL writes and
compensation transactions in the engine modules. Avoid a shared engine superclass.

1. Let the execution task own all writes for its effect through finalization. Keep the
   existing protection against simultaneous adoption. The dispatcher's late callback
   delivers a successful result to a future owned by this task. Delete the independent
   late-confirmation tasks. An answer after finalization cannot change a final state.
2. Let a late success interrupt backoff, a lease wait or a later answer wait. If success
   and a lease arrive together, take the success and release the unused lease. A request
   already handed off keeps its credit until the dispatcher receives its terminal message
   or the connection closes. Cancel and collect any abandoned waiters.
3. Compute the absolute cutoff once from the recorded first attempt and the applicable
   TTL when an effect becomes uncertain. Bound sleeps and lease waits by the remaining
   window. Recheck finality, pending success and engine time after waiting, before
   logging another attempt. Refresh ddir's frontier after idle time. A zero remaining
   window ends the retry even if a worker is immediately available.
4. The attempt must be durable before handoff. After any awaited write, check again
   for a late success and expiry before the synchronous send. Release unused leases
   on every exit. Hold no database connection or key lock while waiting for a worker.

**Check** with controlled futures and an injected clock. Cover expiry during throttling,
an immediate free lease at expiry, and a late success that frees the only credit. Assert
the sequence of sends and outbox rows, including no attempt after confirmation. Run the
same scenarios against both engines. In Materialize, restart with two deployed versions
that disagree on idempotency in both directions. Verify the original version, key,
attempt count and cutoff survive. Include an update whose confirmation compensates once.

## 3. Check the grant under the ddir lock

In `ddir/runtime.py`, make the last check before recording the first attempt require the
exact grant in `admitted`, no matching `(effect_id,)` in `revocable`, no prior attempt or
release, and a live lease. Read both mirrors under the existing per-effect lock. Keep
the check and the call that records the attempt together, with no intervening await.
Leave release to `revoke` and return unused credit. No new dataflow output is needed.

**Check** by making a grant revocable while its action waits for capacity. Run `handle`
before `revoke` and then in the opposite order. Both schedules must produce zero sends
and zero attempts. A later valid grant should run once.

## 4. Make the assignment part of the work row

Change the Materialize runtime's private subscription in `runtime/runtime.py` to left
join `due` to `assigned_version` by workflow and case ID. Keep the public `due` view and
the queue key unchanged. A rollout now changes the subscribed row even when its reason
stays the same. A missing assignment still goes through `Registry.version_for`.

In `runtime/invoker.py`, take the initial version from that row. Delete `_guess`,
`_versions`, `_remember` and the invoker's single-version shortcut. Keep the assignment
check inside the read transaction and the version read recorded with the run. If the
assignment changed during handoff, release the lease and retry using the observed
assignment. Ensure a replacement row arriving during a handler cannot be put back to
sleep on the old pool. Compare the offered row with the queue's current row before
registering a wait. Update direct invoker callers in the engine tests.

**Check** a previously run case and a never-run case waiting with v1 offline. Move
each to connected v2 without changing the reason in `due`. Both must run on v2
without a v1 reconnect. Also move one between lease acquisition and the snapshot read.

## 5. Make the dispatcher the only place that assigns capacity

Use the dispatcher's existing lease waiters for queued work and background retries.
A request carries the pool, kind, optional target and suspect key. The queue keeps the
row and a cancellable wait per row key. A waiter holds no handler slot, transaction or
outbox reservation. A change or removal of the row cancels its wait and returns any
lease granted concurrently. Reuse the existing cancellation handling in `Dispatcher.lease`.

Keep the first change local to the dispatcher. Exercise the allocation rule with
background waiters, then move the three worker queues onto it. Leave sealing, stays,
commitments and other handlers that need no worker alone.

- **Grant a real lease on wake.** Pass it back to the handler and revalidate the row
  before use. For example, if the gate now offers a different action version, release
  the stale lease and schedule from the new row. Keep immediate acquisition for fresh
  work when no older eligible request
  has priority. Use the same eligibility checks for both paths. Keep the fast path for
  inline observations, which can fall back to the watched call when capacity is full.
- **Allocate actual free credits.** For invokes, choose the oldest eligible waiter from
  a pool holding no invoke credit first, then the oldest eligible waiter overall. Charge
  each grant before selecting the next. With one credit and two waiting pools, exactly
  one wins. Remove `_cap_room`'s reservation arithmetic. Skip disconnected, draining,
  overdue or otherwise ineligible connections without blocking other work.
- **Keep the target on the request.** Evaluate its current limit whenever a lease is
  offered. Reconsider pending requests on connect, release, disconnect and limit changes.
  Lifting a throttle while every worker is busy requires no migration between queues.
  Remove `waits_for`, the special wake on limit removal and the queue's duplicate
  arrival-order and demand bookkeeping. Retain pool connection events for ddir.

Keep row cancellation, backoff, frontier checks and `busy()` in `WorkQueue`. The
dispatcher needs no knowledge of engine rows. Bound work on each grant to the
relevant queues and avoid waking all cases to compete for one credit.

**Check** in `tests/runtime/test_dispatch.py` and `test_limits.py` with a cap of one,
two backlogged versions, a disconnected pool, a suspect blocked by an action, and
a throttle lifted at zero capacity. Verify eventual progress, no double grant and no
leaked credit when a queued row disappears as its lease arrives. Compare before and
after with `scripts/worker_scale.py` for dispatcher throughput and `scripts/scale.py`
for memory and progress with many queued cases.

## 6. Keep worker bookkeeping faithful to what ran

These fixes belong in separate small changes in `sdk/worker.py` and `sdk/invoke.py`.

**Oversized answers.** Preserve an action failure's class in a compact `BodyFailure`.
Drop the traceback and bound diagnostic text by encoded size. Keep the existing null
result and warning for oversized successes. Check the final serialized size. If the
minimum truthful answer cannot fit, close the connection so the runtime treats the
answer as lost. Reserve pre-execution refusals for requests that never ran.

**Synchronous observations.** Separate answering a request from tracking a running
thread. Keep a handle to the executor's actual completion through timeout, cancellation
and reconnect. Let the worker watchdog see overdue threads until they finish, including
those belonging to a closed connection. Remove tracking on actual completion. Keep
async cancellation and the existing supervisor restart policy.

**Check** in `tests/sdk/test_worker.py` with oversized failures of every class and a
blocked synchronous observation. Require one deadline answer, no second answer on
completion, no restart if the thread finishes during grace, and a watchdog restart
if it remains blocked. Use a barrier and a fake exit callback.

## Completion criteria

Cover all ten review findings with regression tests. Each effect should have one writer
and one retry policy. Each queued request should have one place in line. Reading either
engine should show exactly where admission ends and execution starts. Update protocol and
operations docs alongside the relevant changes, including fairness when the cap is
smaller than the number of waiting versions. Revisit queue indexing only if the
backlog measurement warrants it.
