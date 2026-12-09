# Architecture for operators

This page describes the processes of a deployment, the tables and views the engine keeps in Materialize, and the loops the runtime runs. Read it before you deploy, so the setup and the runbooks make sense.

## The processes

```
  source systems ──CDC──▶ ┌──────────────────────────────────────────┐
  (orders, payments, ...) │ Materialize                              │
                          │   tables: runs intents stays seals       │
  Client (SQL) ──────────▶│           outbox facts requests ...      │
  (apps, operators)       │   views:  cases current rollback due     │
                          │           eligible sealing held ...      │
                          └───┬─────────────────────────────┬────────┘
                   SUBSCRIBE  │ due, open_calls, eligible,  │ INSERT
                              │ sealing, stay_changes       │
                          ┌───▼─────────────────────────────┴────────┐
                          │ runtime (one per engine schema)          │
                          │   Invoker  Caller  gate  Sealer  stays   │
                          │   sweep    maintenance                   │
                          │   listens for workers (WebSocket)        │
                          └───▲──────────────────────────────────────┘
                     workers  │ Invoke, Observe, Act and their answers,
                     dial     │ on one connection per worker
                          ┌───┴──────────────────────────────────────┐
                          │ workers (stateless, a pool per code      │
                          │ version): workflow, observable and       │
                          │ action code                              │
                          └──────────────────────────────────────────┘
```

**Materialize** holds every row the engine writes, plus the relations your workflows read, which arrive from your source systems by change data capture (CDC). The engine is a set of tables and SQL views in one schema, `agents` by default, called the *engine schema*. The views decide everything. Materialize keeps them up to date incrementally: when a row changes, only the work that the change affects is redone.

**The runtime** is a Python process, started with `mz-workflows run`. It is the only process besides clients that connects to Materialize. It subscribes to five views, reads a few others at a point in time, and inserts rows. It decides nothing that a view does not decide first. It also listens for workers, and hands them the bodies and actions to run. Run exactly one runtime per engine schema (see [one runtime at a time](setup.md#one-runtime-at-a-time)).

**Workers** host your code, started with `mz-workflows serve`, which runs one worker process per core, each with its own connection. A worker serves an `Endpoint`, the object that lists one code version of a set of workflows with their observables and actions. It dials the runtime, holds no state between items, and never connects to Materialize. One runtime serves many workers: several of one code version for throughput, and those of the current version and a new one during a rollout.

**Clients** are your applications and operators. They talk to Materialize with SQL, usually through `mz_workflows.client.Client` or the CLI. Every client write is one inserted row, which the runtime sees as soon as Materialize ingests it.

**Models** are called from observables, so they run in the worker, with the worker's credentials. The runtime sends the observable to a worker as an `Observe` item and records each answer, so a body that runs again reads the recorded answer instead of calling the model again.

For development, `mz-workflows dev` runs the runtime and one worker in one process. They still talk over a WebSocket, on a local port.

## The worker connection

The runtime listens on a WebSocket at `/connect`, and each worker dials it and keeps one connection open. A worker needs no inbound port and no address the runtime can reach. You do not send these messages yourself, but you see their names in logs and traces.

| Message | Direction | Purpose |
|---|---|---|
| `Hello` | worker to runtime | The first message: the worker's manifest (its declarations, code version and build) and how many items of each kind it takes at once. |
| `Welcome` | runtime to worker | Admits the worker. The runtime admits only a worker whose manifest is in the [deployed set](deploying.md#installing-the-engine), and closes the connection of any other with the reason `not deployed`. |
| `Invoke` | runtime to worker | Runs one case's body against a snapshot of values. |
| `Fetch`, `Values` | worker to runtime, and back | Asks for keys the body read that the snapshot lacks, and answers with their values at the same `read_at`. |
| `Observe` | runtime to worker | Runs an observable body. |
| `Act` | runtime to worker | Runs an action body: the request that changes an external system. |
| `Draining` | worker to runtime | The worker is stopping: it takes no new items and answers the ones it has. |

Each `Invoke`, `Observe` and `Act` is one *item*, answered by one result message. Items share the connection and are answered in any order. The workers of one code version form a *pool*, and an item goes to the connection of its pool with the most free capacity. The runtime takes a place on a worker before it does anything else for an item, so with no worker of a code version connected it reads nothing, reserves nothing and sends nothing for that version: the work waits.

The connection is authenticated by a shared bearer token and encrypted with TLS outside the local machine. [Connecting workers to the runtime](setup.md#connecting-workers-to-the-runtime) explains both. `docs/protocol.md` in the repository specifies the messages in full.

## The tables

All engine tables are insert-only. Rows are never updated. Views read the newest row for each identity. Maintenance deletes only rows that no view needs, and moves the rows of an archived case to `archive_` tables. Every row carries a stamp `at` from Materialize's logical clock.

### The tables the engine's rules read

| Table | One row per | What it tells you |
|---|---|---|
| `runs` | Recorded run of a case | `workflow`, `case_id`, `version` (1, 2, ... per case), `status` (`done`, `pending` or `failed`), `finished` (the run returned `ctx.end(value)`), `output` (its return value: the case's current outcome, or its result once sealed), `error`, `reason` (why it ran), `suspended_on` (what a pending run waits for), `read_at`, `code_version`. |
| `intents` | Thing a run read or declared | Kind `read` (a key and the value seen), `effect` (action, business key, args, issue, mode `maintain` or `commit`, and a commit time, with `ready_at`), `child` (workflow, case, input), `scope` (a step or iteration that ended in the run, with its output). |
| `stays` | Stay event of a row of a cases view | `(workflow, row_key, n, event, at)`. `event` is `arrive`, `leave`, or `back` when the row returns within `grace`. Stay `n` is case `row_key` for `n = 0` and `row_key~n` after. |
| `seals` | Seal of a case, step, iteration or deadline | Scope `''` is the case seal: written once a run that returned `ctx.end(value)` still holds, with its output, after which the case is over. A `step:` or `each:` scope fixes that step's or iteration's result. A `timer:` scope fixes a deadline. |
| `outbox` | Effect transition | `admitted`, `released`, `attempting`, `confirmed`, `failed`, `unknown` or `compensated`, with `result`, `error`, `compensates` (the effect an undo reverses), `replaces` (the effect an update replaces), `ended` (the ended effects of its key that its admission passed) and `retired`. |
| `commitments` | Committed effect | `(effect_id, at)`. Written when the gate admits an effect a run declares with `ctx.commit`, and by the runtime for a conversion or a passed commit time. Nothing else makes an effect committed. |
| `facts` | Client write | `start` (a case and its input), `event` (a named payload sent to a case), `stop` (end the case as if its row left). |
| `conflict_resolutions` | Operator's choice for a contested business key | `(action, key, effect_id, resolver, at)`. |

The words in this table are defined in the [glossary](../concepts/glossary.md). In short: a *run* is one execution of a body from the top, an *effect* is one external write a run declares, its *action* is the code that performs it, and its *business key* is the part of its arguments that identifies "the same write", such as the order a refund is for.

### Other tables

| Table | Holds |
|---|---|
| `requests`, `results` | Observable and approval requests by fingerprint, and their answers, with `expires_at` for answers that expire. |
| `approval_responses` | Reviewers' answers. |
| `pauses` | Active pauses at the gate, from `Client.pause`. |
| `rollout` | Which code version each workflow runs, with an optional canary. |
| `logs` | `ctx.log` entries, written with their run. |
| `archive_runs`, `archive_intents`, `archive_outbox`, `archive_seals` | Rows of archived cases, with `archived_at`. No view reads them. |

## The views

The views are organized in layers. Each layer reads only the layers before it. You never write to a view. The ones an operator queries are marked **ops**. [Observability](observability.md) shows how to use them.

**Generated from the manifests.** `workflows`, `case_rows`, `graces`, `budgets`, `undo_actions`, `update_actions`, `checked_actions`, `first_actions`, and `world_rows`, which turns every relation your workflows read into keys.

**Stays, cases and ownership.**

| View | Holds |
|---|---|
| `latest_stays` **ops** | Each row's newest stay and its case ID. |
| `stay_changes` | The stay events the runtime writes next: arrivals, departures and returns within `grace`. |
| `committed` **ops** | The effects recorded in `commitments`. A committed effect is never undone. |
| `commit_due` | Effects to record in `commitments` next: an effect past the gate that the latest run of a standing case declares with `ctx.commit`, or a maintained effect whose `commit_after=` or `commit_at=` time passed. None while an undo or update of it has started. |
| `cases` | Every case that exists: one per open stay of a row of a cases view, one per `start` fact, the children live cases declare, the `undo:` and `hold:` cases the engine derives, and every case that ended with `ctx.end`. A stopped case that did not end with `ctx.end` is not in it. |
| `finished` | Cases that ended with `ctx.end`, with their result. They exist whatever their sources say, and what they maintained stays. |
| `latest` | Per live case, its newest run. |
| `owning_runs`, `declarations`, `owned` | The runs whose declarations a case owns (its newest run, and while that one waits, every run back to its newest done run), and what they declare. A live case owns those effects and children. |
| `seal_state`, `reached` | Per case and scope, the newest seal, and the sealed steps and iterations each case reaches. |

**Current values and validity.**

| View | Holds |
|---|---|
| `current` | Every key's current value: rows of your relations, events, results, approvals, timers, effect outcomes, child results, seals. |
| `rollback` | Runs with a read whose value no longer matches `current`. Such a run is out of date and its case runs again. |
| `valid_intents` | The declarations of runs that still hold. |
| `unsettled` | Children no settled owner declares. They run, but nothing of theirs is admitted. |
| `ended_effects` | Effects of ended cases that stay. They no longer claim their business key, so a later case may act on the same key. One that an admission of its key passed stays ended whatever the cases declare later. |
| `updates` **ops** | Maintained effects being updated in place through `update=`. |

**The gate.**

| View | Holds |
|---|---|
| `effect_state` **ops** | Each effect's state: `admitted`, `released`, `attempting`, `confirmed`, `failed`, `unknown` or `compensated`. |
| `key_holders`, `claims` | The effects that hold each business key, among live cases. |
| `versions`, `candidates` | The versions of each business key that valid runs declare, and the ones that may take the key. |
| `held_effects` | Effects every owner of which holds them, because its newest run waits or failed. |
| `blocked_admissions` | Effects blocked by a conflict, a pause, a `hold_while` check (`gate_blocks`) or a budget (`over_budget`). |
| `budget_spend`, `over_budget` | What admitted effects spend in each budget partition, and the candidates that would exceed a budget, alone or behind the contenders admitted first. |
| `refusable` | Candidates over a budget declared with `on_exceed="fail"`. The runtime records each as `failed`. |
| `budget_usage` **ops** | Per budget partition: what is used against each limit, and how many effects are over it. |
| `admissible`, `eligible` | Effects that may be sent now, and those whose key is free: the gate's queue. |
| `conflicts` **ops** | Business keys with more than one wanted version and no operator choice. |
| `held` **ops** | Every wanted business key with no holder, and the first reason it waits. |

**Agenda.** `sealable` and `sealing` hold the seals the runtime may write. `due` holds the cases that must run, each with one reason.

**Operations.**

| View | Holds |
|---|---|
| `case_outputs` **ops** | Each case's current outcome, or the value it ended with. |
| `case_results` **ops** | How each case ended: `done` with the value of `ctx.end`, or `failed` with the error of its latest run. |
| `orphans` **ops** | Maintained effects past the gate that no live case declares, awaiting their undo. |
| `notices` **ops** | Commits a live run declares again with other args than the ones sent. |
| `stuck_effects` **ops** | Effects `admitted` or `attempting` for more than five minutes, and every `unknown` effect with its decision. |
| `resumable_effects` | Effects `admitted` or `attempting` for more than five minutes: the sweep's work. Never an `unknown` effect. |
| `stuck_compensations` **ops** | Undos that ended `failed` or `unknown`. |
| `open_calls`, `approvals` **ops** | Observations and approvals a live run waits for. |
| `stale_runs`, `retired_runs` | Runs maintenance may delete, and runs of ended cases whose reads it may delete. |

## The runtime loops

The runtime runs five subscription loops, an effect sweep and a maintenance timer.

| Loop | Watches | Does |
|---|---|---|
| Invoker | `due` | Runs a due case's body on a worker of its code version and records the run. |
| Caller | `open_calls` | Answers an observation and records the result. |
| Gate | `eligible` | Admits and sends an effect and records outbox rows. |
| Sealer | `sealing` | Rechecks a run and writes the seal of its case, step or iteration. |
| Stays | `stay_changes` | Writes each row's arrival, departure or return into `stays`. |
| Commits | `commit_due` | Rechecks under the effect's key lock and records it in `commitments`. |
| Sweep | `attempting` effects this process is not working on | Passes each to the gate. Runs at start and every `RuntimeConfig.sweep`. |
| Maintenance | a timer | Deletes stale rows and archives ended cases every `RuntimeConfig.maintenance_every`. |

**Watching.** Each loop holds a `SUBSCRIBE` on its view and keeps the view's rows in memory. A work queue hands each row to a handler, at most one in flight per row key, with bounded concurrency per loop (`RuntimeConfig.invoke_concurrency`, `call_concurrency`, `effect_concurrency`, `seal_concurrency`) and backoff on failure. A handler whose work goes to a worker first takes a place on a connected worker of the right code version, and leaves the queue to wait when none is free. Every handler takes its decision from a fresh read of its own, so a stale row in memory never causes a wrong write.

**Invoking.** For a due case, the Invoker opens a read transaction and fixes a logical time `read_at`. It sends the body a snapshot of the keys it expects the body to read. If the body touches a key not in the snapshot, the worker asks for it with `Fetch`, the Invoker reads it in the same transaction, at the same `read_at`, and answers with `Values`, and the worker runs the body again from the top. When the body returns, waits or fails, the Invoker records the run, its reads and its declarations in one write transaction. If the run waits only on observations it asked for the first time, the Invoker answers them at once and runs the case again, up to `RuntimeConfig.eager_calls` calls and `eager_time` per invocation.

**The gate** has one handler per action and business key. It first takes a place on a worker of the effect's code version, so nothing is reserved for an effect no worker can run. It reserves the key with an `admitted` row and rechecks in one read: whether the effect is admissible, who holds its key, the effect it updates, the ended effects of its key, and whether a valid run commits it. If the recheck passes it records the commitment, then writes `attempting` with what it read, or `released` if it does not. Then it sends `Act` to the worker and writes the answer: `confirmed`, `failed` or `unknown`, or nothing for a lost response, which includes a worker that died with the action in flight. An `attempting` effect that this process is not already sending is *uncertain*: a request may have reached the target. It is sent again if its [idempotency window](../concepts/effects.md) is still open, and marked `unknown` if the window has closed.

**Sealing.** The Sealer handles one case and scope at a time. It writes a `reserved` seal, rechecks that the run still holds, then writes `sealed` or `released`. A sealed case seal ends the case: what its ending run declared stays (commits only), and what a child of it maintains stays while the child's newest done run declares it. A sealed step or iteration keeps its result. See [acceptance and seals](../concepts/acceptance-and-seals.md).

**What the runtime keeps in memory.** The snapshot of an invocation in flight, the verdict of a Sealer recheck, and the effects its tasks are sending. A crash loses all three, and nothing is lost by losing them. See [restarts and recovery](recovery.md).

## Not yet in the engine

The guide describes the execution model in `formal/MODEL.md`. The engine differs from it in the ways below. Each is tracked in `docs/plans/2026-11-13-implementation-gaps.md`, and pages that describe one of these behaviours link here.

- **A clean retryable refusal is retried inside one execution.** The runtime retries a `retryable` answer in the same task, after its backoff, and the effect keeps its key between attempts. The model makes the effect idle again and admits it afresh, through the gate, settle window and budgets included (K5.1, DD19). The idempotency window runs from the effect's first `attempting` row, not from the first request after the newest clean refusal.
- **The gate reserves with an `admitted` row.** Admission writes an `admitted` reservation, rechecks, and writes `released` when the recheck fails. The model has no reservation row: it reads admissibility and writes the first `attempting` row under the key's lock (DD18).
- **Acceptance is read from seals and done runs.** Which run a case stands on is derived from `seals`, the done runs, and the `accepted` table, which holds only the acceptances of timed waits. The model records every acceptance in `accepted` (K3, K7).
- **The undo wait covers orphans only.** An undo case's undo waits while an asker of its effect is not decided (`undo_waits`). An undo a case asks for with `ctx.undo()` is not checked against the model's `asked_undo` rule (K4.3).
- **Connections do not ask for strict serializability.** The runtime and `Client` rely on Materialize's defaults: they do not set `transaction_isolation = 'strict serializable'`, and the runtime does not refuse to start without it (K8).
- **`Client.resolve_conflict` checks nothing.** It inserts the operator's choice as given. The model accepts a key whose holder is `failed` and refuses one whose holder is `unknown` (DD24).
- **A start has a recovery pass.** A starting runtime adopts the seals left `reserved` before it starts its loops, and the effects left `admitted` or `attempting` beside them. The model has no recovery pass: the loops alone pick the work up (K5.7, K7).
- **The runtime keeps no set of fresh effects.** An effect this process is sending is tracked by the task sending it, not by a set the gate's `attempt` reads (K5.4).
- **No `issue:` key.** The SDK finds the next issue of an effect the engine undid by reading `outcome:` keys. The model serves it as `issue:<workflow>/<case>/<effect_id>` (DD30).

## Code versions

Each worker serves one code version, named by its `Endpoint(code_version=...)`, and the engine records which versions are deployed. The `rollout` table says which version each workflow runs, optionally with a canary share. Every run records which version it ran on as a read, so changing the rollout re-runs the moved cases on the other version. See [rolling out code](deploying.md#rolling-out-a-new-code-version).
