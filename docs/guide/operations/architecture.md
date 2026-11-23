# Architecture for operators

This page describes the processes of a deployment, the tables and views the engine keeps in Materialize, and the loops the runtime runs. Read it before you deploy, so the setup and the runbooks make sense.

## The processes

```
  source systems ──CDC──▶ ┌──────────────────────────────────────────┐
  (orders, payments, ...) │ Materialize                              │
                          │   tables: runs intents accepted declared │
  Client (SQL) ──────────▶│           outbox conflict_resolutions    │
  (apps, operators)       │           decisions facts requests ...   │
                          │   views:  cases current rollback due     │
                          │           admissible acceptable held ... │
                          └───┬─────────────────────────────┬────────┘
                   SUBSCRIBE  │ due, open_calls,            │ INSERT
                              │ admissible, acceptable      │
                          ┌───▼─────────────────────────────┴────────┐
                          │ runtime (one per engine schema)          │
                          │   Invoker  Caller  gate  Settler         │
                          │   sweep    maintenance                   │
                          └───┬───────────┬──────────┬───────────────┘
                 POST /invoke │ POST /tool│          │ POST /act
                          ┌───▼───────────▼──────────▼───────────────┐
                          │ endpoints (stateless HTTP, one per code  │
                          │ version): workflow, tool and action code │
                          └──────────────────────────────────────────┘
```

**Materialize** holds every row the engine writes, plus the relations your workflows read, which arrive from your source systems by change data capture (CDC). The engine is a set of tables and SQL views in one schema, `agents` by default, called the *engine schema*. The views decide everything. Materialize keeps them up to date incrementally: when a row changes, only the work that the change affects is redone.

**The runtime** is a Python process, started with `mz-agents run`. It is the only process besides clients that connects to Materialize. It subscribes to four views, reads a few others at a point in time, and inserts rows. It decides nothing that a view does not decide first. Run exactly one runtime per engine schema (see [one runtime at a time](setup.md#one-runtime-at-a-time)).

**Endpoints** host your code behind HTTP, started with `mz-agents serve`. An endpoint holds no state between requests and never connects to Materialize. Each serves one code version of a set of workflows, with their tools and actions. One runtime can talk to many endpoints, for example the current version and a new one during a rollout.

**Clients** are your applications and operators. They talk to Materialize with SQL, usually through `mz_agents.client.Client` or the CLI. Every client write is one inserted row, which the runtime sees as soon as Materialize ingests it.

**Models** are called from tools, so they run in the endpoint, with the endpoint's credentials. The runtime calls the tool through `POST /tool` and records each answer, so a body that runs again reads the recorded answer instead of calling the model again.

For development, `mz-agents dev` runs one endpoint and the runtime in one process. They still talk HTTP.

## The endpoint protocol

The runtime calls endpoints over HTTP. You do not call these routes yourself, but you see them in logs and load balancer configuration.

| Route | Purpose |
|---|---|
| `GET /manifest` | Returns the endpoint's declarations: workflows, the relations they read, actions, tools, and its code version. |
| `POST /invoke` | Runs one round of one case's body against a snapshot of values. |
| `POST /tool` | Runs a tool body. |
| `POST /act` | Runs an action body: the request that changes an external system. |
| `GET /healthz` | Answers liveness. Use it for health checks. |

Every route but `/healthz` requires the header `Mz-Agents-Protocol: 1`. When the environment variable `MZ_AGENTS_SECRET` is set, every route but `/healthz` also requires `Authorization: Bearer <secret>`, and the runtime and CLI send it. An endpoint refuses an invocation for a code version it does not serve.

## The tables

All engine tables are insert-only. Rows are never updated. Views read the newest row for each identity. Maintenance deletes only rows that no view needs, and moves the rows of an archived case to `archive_` tables. Every row carries a stamp `at` from Materialize's logical clock.

### The six tables the engine's rules read

| Table | One row per | What it tells you |
|---|---|---|
| `runs` | Recorded run of a case | `workflow`, `case_id`, `version` (1, 2, ... per case), `status` (`done`, `pending` or `failed`), `finished` (the run asked to end its case), `output`, `error`, `reason` (why it ran), `suspended_on` (what a pending run waits for), `read_at`, `code_version`. |
| `intents` | Thing a run read or declared | Kind `read` (a key and the value seen), `effect` (action, business key, args, issue, `reissue_of`, `ready_at`), `child` (workflow, case, input), `scope` (a step or iteration that ended in the run, with its output). |
| `accepted` | Acceptance | `(run_id, scope, at)`. Scope `''` accepts a run's body. Any other scope is the seal of a step or iteration. The acceptance of a run that asked to end its case is the case's final result. |
| `declared` | Effect or child a case ever declared | `(workflow, case_id, kind, ref)`. Written with the run, and kept until the case is archived. The undo order and the undo wait read it. |
| `outbox` | Effect transition | `attempting`, `retryable`, `confirmed`, `failed` or `unknown`, with `result`, `error`, `compensates` (the effect an undo reverses) and `retired`. |
| `conflict_resolutions` | Operator's choice for a contested business key | `(action, key, effect_id, resolver, at)`. |

The words in this table are defined in the [glossary](../concepts/glossary.md). In short: a *run* is one execution of a body from the top, an *effect* is one external write a run declares, its *action* is the code that performs it, and its *business key* is the part of its arguments that identifies "the same write", such as the order a refund is for.

### Other tables

| Table | Holds |
|---|---|
| `decisions` | Operator decisions on `unknown` effects: `(effect_id, choice, result, decided_by, note, at)`, with `choice` one of `reissue`, `done`, `abandon`. At most one row per effect. Bodies read it. No engine rule does. |
| `facts` | Client writes: `start` (a case and its input), `event` (a named payload sent to a case), `cancel`. |
| `requests`, `results` | Model, tool and approval requests by fingerprint, and their answers, with `expires_at` for answers that expire. |
| `seals` | Fixed deadlines of timed reads (`timer:` rows), and when a retained child's result expires. |
| `approval_responses` | Reviewers' answers. |
| `pauses` | Active pauses at the gate, from `Client.pause`. |
| `rollout` | Which code version each workflow runs, with an optional canary. |
| `logs` | `ctx.log` entries, written with their run. |
| `archive_runs`, `archive_intents`, `archive_outbox`, `archive_seals` | Rows of archived cases, with `archived_at`. No view reads them. |

## The views

The views are organized in layers. Each layer reads only the layers before it. You never write to a view. The ones an operator queries are marked **ops**. [Observability](observability.md) shows how to use them.

**Generated from the manifests.** `workflows`, `budgets`, `undo_actions`, `revisit_handlers`, `checked_actions`, `first_actions`, and `world_rows`, which turns every relation your workflows read into keys.

**Cases and ownership.**

| View | Holds |
|---|---|
| `cases` | Every case that exists: roots from case relations and `start` facts, children their parents declare, and the undo and revisit cases the engine derives. Cancelled cases are removed. |
| `base` | Per case, the newest accepted run. |
| `finished` | Cases whose accepted run asked to end. Their output is the case's result. |
| `latest` | Per case, the run that counts now: the accepted run of a finished case, else the newest run. |
| `owning_runs`, `owned` | The runs from `base` to `latest`, and what they declare. A case owns those effects and children. |
| `standing`, `decided` | The [levels of certainty](../concepts/acceptance-and-seals.md). A case *stands* when it is settled and its latest run neither failed nor was rolled back. It is *decided* when it stands and its latest run is accepted. |
| `seal_state`, `voided` | Per case and scope, the accepted run and its output, and the steps an automatic undo voided. |

**Current values and validity.**

| View | Holds |
|---|---|
| `current` | Every key's current value: rows of your relations, events, results, approvals, timers, effect outcomes, child results, seals, decisions. |
| `rollback` | Runs with a read whose value no longer matches `current`. Such a run is out of date and its case runs again. |
| `unsettled` | Children whose parent has not confirmed it wants them. |

**The agenda.**

| View | Holds |
|---|---|
| `due` **ops** | Cases that must run, with the first changed key as `reason`. The Invoker's queue. |
| `acceptable` | Runs and scopes ready to be accepted. The Settler's queue. |
| `open_calls` **ops** | Model and tool calls a live run waits for that have no answer. The Caller's queue. |
| `approvals` **ops** | Approval requests waiting for a reviewer. |

**The gate.**

| View | Holds |
|---|---|
| `effect_state` **ops** | Each effect's state: `idle`, `attempting`, `confirmed`, `failed`, `unknown` or `compensated`. |
| `key_holders`, `claims` | The effects that hold each business key. |
| `versions`, `wanted_versions`, `candidates` | The versions of each business key that cases want, and the ones that may take the key. |
| `held_effects` | Effects no standing case names through its latest run. They wait. |
| `blocked_admissions` | Effects blocked by a conflict, a pause, a `hold_while` check or a budget. |
| `undo_waits`, `asked_undo` | Undos that wait for the cases that asked for them, and undos a case's own `ctx.undo()` asked for. |
| `admissible` | Effects that may be sent now. The gate's queue. |
| `conflicts` **ops** | Business keys with more than one wanted version and no operator choice. |
| `held` **ops** | Every wanted business key with no holder, and the first reason it waits. |

**Operations.**

| View | Holds |
|---|---|
| `case_results` **ops** | Each case's result: `done` with its output, or `failed` with the error of its latest run. |
| `orphans` **ops** | Confirmed effects that no case owns anymore. Each is undone or sent to a revisit handler. |
| `stuck_effects` **ops** | Effects `attempting` past their expected time, and every `unknown` effect with its decision, if any. |
| `stuck_compensations` **ops** | Orphans whose undo ended `failed` or `unknown`. |
| `stale_runs` | Runs maintenance may delete. |

## The runtime loops

The runtime runs four subscription loops, an effect sweep and a maintenance timer.

| Loop | Watches | Does |
|---|---|---|
| Invoker | `due` | Runs a due case's body on its endpoint and records the run. |
| Caller | `open_calls` | Answers a tool call and records the result. |
| Gate | `admissible` | Attempts and sends an effect and records outbox rows. |
| Settler | `acceptable` | Rechecks a run and records its acceptance. |
| Sweep | `attempting` effects this process is not working on | Passes each to the gate's attempt step. Runs at start and every `RuntimeConfig.sweep`. |
| Maintenance | a timer | Deletes stale rows and archives finished cases every `RuntimeConfig.maintenance_every`. |

**Watching.** Each loop holds a `SUBSCRIBE` on its view and keeps the view's rows in memory. A work queue hands each row to a handler, at most one in flight per row key, with bounded concurrency per loop (`RuntimeConfig.invoke_concurrency`, `call_concurrency`, `effect_concurrency`, `seal_concurrency`) and backoff on failure. Requests to an endpoint's `/invoke` and `/tool` are coalesced into batches; see [batching](setup.md#batching). Every handler takes its decision from a fresh read of its own, so a stale row in memory never causes a wrong write.

**Invoking.** For a due case, the Invoker opens a read transaction and fixes a logical time `read_at`. It sends the body a snapshot of the keys it expects the body to read. If the body touches a key not in the snapshot, the endpoint answers `needs`, and the Invoker reads the missing keys at the same `read_at` and invokes again. When the body returns, waits or fails, the Invoker records the run, its reads and its declarations in one write transaction. If the run waits only on tool calls it asked for the first time, the Invoker answers them at once and runs the case again, up to `RuntimeConfig.eager_calls` calls and `eager_time` per invocation.

**The gate** has one handler per action and business key, with two steps. *Attempt* reads the effect's state. An `idle` effect is checked against `admissible` and gets an `attempting` row if it passes. An `attempting` effect that this process is not already sending is *uncertain*: a request may have reached the target. It gets another `attempting` row if its [idempotency window](../concepts/effects.md) is still open, and `unknown` if the window has closed. *Send* calls `POST /act` and writes the answer: `confirmed`, `retryable`, `failed` or `unknown`, or nothing for a lost response. The full table is on the [effects](../concepts/effects.md) concept page.

**Settling.** The Settler handles one case at a time. It rechecks that the run is still acceptable, then inserts one row into `accepted`. Accepting a run withdraws whatever earlier runs declared and it omits. See [acceptance and seals](../concepts/acceptance-and-seals.md).

**What the runtime keeps in memory.** The snapshot of an invocation in flight, the verdict of a Settler recheck, and the set of effects it has just marked `attempting` and not yet sent. A crash loses all three, and nothing is lost by losing them. See [restarts and recovery](recovery.md).

## Code versions

Each endpoint serves one code version, named by its `Endpoint(code_version=...)`. The `rollout` table says which version each workflow runs, optionally with a canary share. Every run records which version it ran on as a read, so changing the rollout re-runs the moved cases on the other version. See [rolling out code](deploying.md#rolling-out-a-new-code-version).
