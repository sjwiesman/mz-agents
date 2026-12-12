# The ddir engine

mz-workflows can also run on **ddir**, the interpreted dataflow language and server on differential dataflow's `master-next` branch, in place of Materialize. The engine's views are written once more as a ddir program (`src/mz_workflows/ddir/engine.ddp`), and a ddir runtime drives it with the same workers, protocol and workflow code. It is an experiment for tests and development, and covers part of the engine.

## What it covers

The ddir engine does not yet serve the `standing:` key, so `ctx.standing()` reads nothing there and `ctx.keep()` keeps nothing, and it does not yet treat effects that differ only in an action's `detail=` fields as one version.

The ddir engine decides cases from a case relation and from code, child cases, runs and their reads, steps, loops (`ctx.each`, `ctx.loop`), events and signals, `ctx.first`, approvals with or without a deadline, observations with `expire_after` and failures, sleeps and other timers, the stays of rows of a cases view with `grace`, `ctx.maintain` and `ctx.commit` with their commit times, updates through `update=`, redo after undo, `ctx.end`, notices, effects with settle windows, shared effects, conflicting versions and their resolution by an operator, `on_conflict="first"`, pauses, rate and value budgets (several per action, partitioned with `per=`, refusing with `on_exceed="fail"`), `hold_while` checks, undo of orphaned effects and `ctx.undo()`, `stop`, and case, step and iteration seals.

It does not cover rollouts, retained child results, maintenance or audit export. A workflow that uses one of them does not run on it.

## Durability

The server keeps everything in memory. The runtime is the engine's only writer, and with `DdirConfig(wal=path)` it appends every write to a write-ahead log before sending it, one record with its logical time, and fsyncs it. The program grants seals itself, so the runtime logs each seal as it appears, before it sends any later write. On start it replays the whole log into a fresh server in one write, and the seals in it are restored as they were, not granted again. A seal granted but not yet logged when the runtime stopped is granted again from the same runs. Admissions are not logged: the `attempting` row the runtime logs before calling an action is the record of one, so an admission the runtime had not acted on when it stopped is granted again. Each row carries its logical times in its columns, so a deadline that passed while it was down fires at once and newer rows stay newer. Then, as the Materialize runtime does, it resumes each effect left `attempting`: an idempotent one is sent again with the same key while its window is open and attempts remain, and any other goes to `unknown`.

`DdirSimulation` always keeps a log, and `restart()` stops the runtime and the server and starts both again from it. Nothing is ever compacted out of the log, so it grows with every write.

## How it differs from the Materialize engine

- **No SQL.** The program holds integers: every name and JSON value is hashed, and the runtime keeps the text. There are no source tables to connect: the runtime feeds every row, and tests write user relations through `DdirSimulation.table`.
- **Rows travel as binary frames.** The runtime feeds rows as Corgi column frames at each input's declared shape, and follows outputs and reads keys as frames too, never as text.
- **The runtime builds the JSON the program cannot.** The value of an `event_count:`, `event_page:` or `checkpoint:` key is an aggregate of rows only the runtime writes, so the runtime computes it with each such write. The inputs of undo and hold cases and the `undoable:` keys depend on what the program decides: the program outputs which cases and effects they cover, and the runtime builds their JSON and feeds it back, one epoch later. Every decision is still the program's.
- **Admission and sealing are decided in the dataflow, with no request from the runtime.** The program keeps its grants in variables. It grants each eligible effect in the epoch it becomes eligible, and the grant holds the effect's key from the next epoch until the runtime's `attempting` row for it lands; the runtime writes that row for each grant (the `admitted` output) and calls the action once it is logged. An action with a budget admits one effect per epoch, the one whose settle window ended first, and a grant counts as spend from the next epoch, before its attempt, so each admission counts against the next. Spend is counted per budget and partition. An effect over a budget declared with `on_exceed="fail"` is refused the same way: the program keeps the refusal in a variable and holds its key until the runtime's `failed` row for it lands (the `refused` output). Seals work the same way: the program grants each case, step or iteration as soon as it is sealable and holds the seal from the next epoch on, so a loop's iterations seal one epoch apart with nothing written between. Nothing is reserved, rechecked or released.
- **Operators act through the simulation.** `DdirSimulation.client` offers `pause`, `resume` and `resolve_conflict`.
- **Time is the server's epoch, and the runtime moves it.** One epoch stands for one millisecond. A tick is one request to the server: the writes waiting, fed at the open epoch, then a seal of every input of the program to the wall clock's epoch, then a wait for the outputs to catch up. A tick never closes an epoch before the wall clock has passed it, and closing many epochs costs the same as closing one. A write goes in the next tick, sent as soon as the open epoch's time has passed, so it commits in about a millisecond and a round trip; writes made meanwhile share it. With nothing written the runtime sends no ticks until the program's earliest pending deadline (its `next_deadline` output) passes, or, while a seal or admission granted in the last closed epoch waits to land (its `feedback` output), until the open epoch's time passes.
- **Reads go to the server.** An invocation pins the newest closed epoch and reads each key of `current` from the server as of that epoch, however many fetches it takes. The runtime keeps no copy of `current`. Every 64 ticks it trims each output, but never past the oldest pinned epoch, so a pinned snapshot stays readable until it is released.

## Build the server

```sh
scripts/build_ddir.sh            # clones and builds ddir_server, then prints:
export MZ_WORKFLOWS_DDIR_SERVER=~/.cache/mz-workflows/differential-dataflow/target/release/ddir_server
```

The script pins the revision of `master-next` the engine program and runtime are written against. ddir's language and server protocol are still changing, so a newer revision may not load the program or speak the same commands.

## Run workflows on it

`DdirSimulation` has `Simulation`'s interface: tables, starts, scripts, `settle`, `advance`, `stop`, results, outcomes, stays, notices, approvals and responses. It starts its own `ddir_server` and needs no database:

```python
from mz_workflows.ddir.testing import DdirSimulation

with DdirSimulation(wf, fraud_review, actions=[refund, send_email], observables=[classify, decide], views=[orders]) as sim:
    sim.table(orders).insert({"order_id": "o-1", "total_cents": 4000, "tracking_no": None})
    ...
```

`tests/ddir/` runs the same scenarios on both engines, and skips the ddir runs when `MZ_WORKFLOWS_DDIR_SERVER` is unset.
