# Restarts and recovery

This page explains what happens when the runtime stops and starts again, whether by a crash, a deploy or a planned restart. It is for operators deciding how to supervise the runtime and what to check after an outage.

## There is no recovery procedure

A restart recovers what the last process left in flight, as below, and runs the loops. There is no recovery mode, no replay, no log to repair and no command to run. The runtime keeps nothing in memory that the tables do not also say, so when it starts, the views tell it what is due, which calls are open, which effects may be sent, which runs may be sealed and which stays changed, exactly as they would have told the process before it.

Restart it whenever you need to: after a crash, after a deploy or a retire, or to change its configuration. Workers need no restart with it: their connections close, and they connect again once it listens.

## What a start does

1. Connects. It does not set strict serializable isolation yet. See [Not yet in the engine](architecture.md#not-yet-in-the-engine).
2. Reads the deployed set, and exits with an error when no engine is deployed.
3. Starts listening for workers.
4. Pins the rollout of each workflow that exactly one deployed version serves to that code version.
5. Recovers the seals it left reserved.
6. Starts the loops.
7. Recovers the effects left admitted or attempting, beside the loops. An effect that waits for a worker of its code version holds nothing else up.

## What happens to work that was in flight

| In flight when the runtime stopped | After the restart |
|---|---|
| A body being run | Nothing was recorded, so the case is still in `due`, and it runs again once a worker of its code version has connected. |
| An observation | No result was recorded, so the call is still in `open_calls`, and it is made again. Observables may be called more than once, which is why an observable must tolerate repeats. |
| A run that returned `ctx.end(value)` whose seal was not written | The start recovers reserved seals. The run is still in `sealing`, and the Sealer rechecks it again. |
| An effect with an `admitted` row and no `attempting` row | Nothing was sent. The start releases the reservation, and the gate offers the effect again. |
| A row that left or came back in a cases view | Its stay event is still in `stay_changes`, and the runtime writes it once the loops start. `grace` counts from the time it is written. |
| An effect with an `attempting` row | It is *uncertain*: the request may or may not have left. The start hands it to the attempt step. Inside its idempotency window it is sent again with the same idempotency key, to a worker of the code version that sent it, and the target deduplicates. Outside the window, or when the window closes with no worker of that version connected, it becomes `unknown`. |
| A `NotIdempotent` effect with an `attempting` row | Its window is 0, so it becomes `unknown`, even if the crash came before the request left. An operator [decides it](unknown-effects.md). |
| A timer that came due during the outage | Its value appears in `current` the moment the subscriptions start, and the waiting case is due. |
| A settle window that ended during the outage | The effect is admissible at once. |

No deadline or decision lives in a process, so none is lost.

## During an outage

While the runtime is down:

- No body runs, so no case reacts to changes in its data.
- No effect is sent and no undo runs.
- No seal is written, so no case ends with `ctx.end`.
- No stay event is written, so a row that leaves the cases view does not end its case until the runtime is back, and nothing maintained is undone for it.
- Clients still write: cases start, events arrive, approvals are answered, decisions are recorded. Each is acted on after the restart.

Materialize keeps the views current throughout, so `mz-workflows why` and the operator views stay accurate, and show the work queuing up.

## When workers stop instead

The runtime can run with no worker of a code version connected. That version's work then waits, and the rest goes on: see [when no worker is connected](deploying.md#when-no-worker-is-connected) and [when a worker dies](deploying.md#when-a-worker-dies).

## One runtime, no failover

mz-workflows is a proof of concept. It runs one runtime per engine schema, with no standby, no failover and no fencing. Availability is the availability of that one process. Two rules follow:

- **Never run two at once.** The guarantees assume one runtime. Make sure the old process is dead before a new one starts. See [one runtime at a time](setup.md#one-runtime-at-a-time).
- **Restart promptly.** A supervisor that restarts the process on exit is enough. Nothing is lost by waiting, but nothing moves either.

## After a restart

Check that work is moving again:

1. The runtime log shows `runtime started`, then `worker ... connected` for each worker.
2. `SELECT count(*) FROM agents.due` falls.
3. `SELECT count(*) FROM agents.stuck_effects WHERE state = 'attempting'` falls after the first sweep.
4. Look for new `unknown` effects: a crash during sends of a `NotIdempotent` action leaves one per effect in flight. [Decide them](unknown-effects.md).
