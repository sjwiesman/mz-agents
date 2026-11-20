# The ddir engine

mz-agents can also run on **ddir**, the interpreted dataflow language and server on differential dataflow's `master-next` branch, in place of Materialize. The engine's views are written once more as a ddir program (`src/mz_agents/ddir/engine.ddp`), and a ddir runtime drives it with the same endpoints, protocol and workflow code. It is an experiment for tests and development, and covers part of the engine.

## What it covers

The ddir engine decides cases from a case relation and from code, child cases, runs and their reads, steps, loops (`ctx.each`, `ctx.loop`), events and signals, `ctx.first`, approvals with or without a deadline, tool calls with `expire_after` and failures, sleeps and other timers, effects with settle windows, shared effects, conflicting versions and their resolution by an operator, `on_conflict="first"`, pauses, rate and value budgets, `hold_while` checks, undo of orphaned effects and `ctx.undo()`, revisit handlers, voided steps and iterations, cancellation, and case, step and iteration seals.

It does not cover rollouts, retained child results, maintenance or audit export. A workflow that uses one of them does not run on it.

## Durability

The server keeps everything in memory. The runtime is the engine's only writer, and with `DdirConfig(wal=path)` it appends every write to a write-ahead log before sending it, one JSON line with its logical time, and fsyncs it. On start it replays the log into a fresh server: each write at its own logical time, so a deadline that passed while it was down fires at once and newer rows stay newer. Then, as the Materialize runtime does, it resumes each effect left `attempting`: an idempotent one is sent again with the same key while its window is open and attempts remain, and any other goes to `unknown`.

`DdirSimulation` always keeps a log, and `restart()` stops the runtime and the server and starts both again from it. Nothing is ever compacted out of the log, so it grows with every write.

## How it differs from the Materialize engine

- **No SQL.** The program holds integers: every name and JSON value is hashed, and the runtime keeps the text. There are no source tables to connect: the runtime feeds every row, and tests write user relations through `DdirSimulation.table`.
- **The runtime builds the JSON the program cannot.** The value of an `events:`, `events_since:` or `checkpoint:` key is an aggregate of rows only the runtime writes, so the runtime computes it with each such write. The inputs of undo, hold and revisit cases and the `undoable:` keys depend on what the program decides: the program outputs which cases and effects they cover, and the runtime builds their JSON and feeds it back, one epoch later. Every decision is still the program's.
- **Admission and sealing are decided in the dataflow.** The runtime writes a request to admit an effect, or to seal a case or step, and the program grants, per key, the first request whose effect or run still holds in the epoch it lands. The runtime then writes the outcome and withdraws the request together. Nothing is reserved, rechecked or released. An action with a budget admits one request per epoch, so each admission's spend counts against the next.
- **Operators act through the simulation.** `DdirSimulation.client` offers `pause`, `resume` and `resolve_conflict`.
- **Time is the server's epoch, and the runtime moves it.** One epoch stands for ten milliseconds. The runtime feeds every write at the open epoch and closes epochs as the wall clock passes them, never ahead of it, by sealing every input of the program past them and waiting for the outputs to catch up. A write is visible once the next epoch closes. Closing many epochs at once costs the same as closing one. Every 64 closes the runtime trims each output to the newest closed epoch, which releases older snapshots.

## Build the server

```sh
scripts/build_ddir.sh            # clones and builds ddir_server, then prints:
export MZ_AGENTS_DDIR_SERVER=~/.cache/mz-agents/differential-dataflow/target/release/ddir_server
```

The script pins the revision of `master-next` the engine program and runtime are written against. ddir's language and server protocol are still changing, so a newer revision may not load the program or speak the same commands.

## Run workflows on it

`DdirSimulation` has `Simulation`'s interface: tables, starts, scripts, `settle`, `advance`, results, approvals and responses. It starts its own `ddir_server` and needs no database:

```python
from mz_agents.ddir.testing import DdirSimulation

with DdirSimulation(wf, fraud_review, actions=[refund, send_email], tools=[classify, decide], views=[orders]) as sim:
    sim.table(orders).insert({"order_id": "o-1", "total_cents": 4000, "tracking_no": None})
    ...
```

`tests/ddir/` runs the same scenarios on both engines, and skips the ddir runs when `MZ_AGENTS_DDIR_SERVER` is unset.
