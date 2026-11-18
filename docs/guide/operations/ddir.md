# The ddir engine

mz-agents can also run on **ddir**, the interpreted dataflow language and server on differential dataflow's `master-next` branch, in place of Materialize. The engine's views are written once more as a ddir program (`src/mz_agents/ddir/engine.ddp`), and a ddir runtime drives it with the same endpoints, protocol and workflow code. It is an experiment for tests and development, and covers part of the engine.

## What it covers

The ddir engine decides cases from a case relation and from code, child cases, runs and their reads, steps, loops (`ctx.each`, `ctx.loop`), events and signals, `ctx.first`, approvals with or without a deadline, tool calls with `fresh_for` and failures, sleeps and other timers, effects with settle windows, shared effects, conflicting versions and their resolution by an operator, `on_conflict="first"`, pauses, rate and value budgets, `hold_while` checks, undo of orphaned effects and `ctx.undo()`, revisit handlers, voided steps and iterations, cancellation, and case, step and iteration seals.

It does not cover rollouts, retained child results, maintenance or audit export. A workflow that uses one of them does not run on it.

It keeps everything in memory. Stopping the server or the runtime loses every case.

## How it differs from the Materialize engine

- **No SQL.** The program holds integers: every name and JSON value is hashed, and the runtime keeps the text. There are no source tables to connect: the runtime feeds every row, and tests write user relations through `DdirSimulation.table`.
- **The runtime builds the JSON the program cannot.** The value of an `events:`, `events_since:` or `checkpoint:` key is an aggregate of rows only the runtime writes, so the runtime computes it with each such write. The inputs of undo, hold and revisit cases and the `undoable:` keys depend on what the program decides: the program outputs which cases and effects they cover, and the runtime builds their JSON and feeds it back, one epoch later. Every decision is still the program's.
- **Admission and sealing are decided in the dataflow.** The runtime writes a request to admit an effect, or to seal a case or step, and the program grants, per key, the first request whose effect or run still holds in the epoch it lands. The runtime then writes the outcome and withdraws the request together. Nothing is reserved, rechecked or released. An action with a budget admits one request per epoch, so each admission's spend counts against the next.
- **Operators act through the simulation.** `DdirSimulation.client` offers `pause`, `resume` and `resolve_conflict`.
- **Time is the server's epoch.** One epoch stands for ten milliseconds, and the runtime closes epochs as the wall clock passes them, never ahead of it. A write is visible once the next epoch closes. Closing an epoch costs the server about a millisecond however little changed, which is why an epoch is not one millisecond.

## Build the server

```sh
scripts/build_ddir.sh            # clones and builds ddir_server, then prints:
export MZ_AGENTS_DDIR_SERVER=~/.cache/mz-agents/differential-dataflow/target/release/ddir_server
```

The script pins the revision of `master-next` the engine program is written against. ddir's language is still changing, so a newer revision may not load the program.

## Run workflows on it

`DdirSimulation` has `Simulation`'s interface: tables, starts, scripts, `settle`, `advance`, results, approvals and responses. It starts its own `ddir_server` and needs no database:

```python
from mz_agents.ddir.testing import DdirSimulation

with DdirSimulation(wf, fraud_review, actions=[refund, send_email], tools=[classify, decide], views=[orders]) as sim:
    sim.table(orders).insert({"order_id": "o-1", "total_cents": 4000, "tracking_no": None})
    ...
```

`tests/ddir/` runs the same scenarios on both engines, and skips the ddir runs when `MZ_AGENTS_DDIR_SERVER` is unset.
