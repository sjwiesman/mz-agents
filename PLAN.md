# mz-workflows implementation plan

For the clean-slate rewrite, start with the [implementation plan](docs/plans/2026-12-13-materialize-implementation.md) and [design](docs/plans/2026-12-12-materialize-rewrite.md). The phases below describe the prototype.

Sources, in order of authority:

1. Notion: "Durable Workflows as SQL" (engine semantics and the full SQL appendix).
   Same SQL as `~/materialize/tmp/durable-workflows.sql`.
2. SDK walkthrough artifact (target API surface).
3. `~/materialize/misc/agents-poc` (older Phase 0 prototype; reuse structure, not schema).
4. `~/materialize/tmp/durable-workflows-logistics.{md,sql}` (second use case).

## Decisions (2026-11-05)

| Topic | Decision |
|---|---|
| Workflow shape | Steps (`@wf.step(after=...)`) from v1. SQL changes this needs are recorded below. |
| Topology | Split from day one: a **runtime** process that talks to Materialize, and a stateless **SDK endpoint** (user code) that it pushes to over HTTP. The endpoint never connects to Materialize. |
| Testing | pytest against the Materialize emulator in Docker. Notion scenarios become tests. In-memory `Simulation` is deferred. |
| Models | Not a runtime concept. A model is called from a `@tool` body in the endpoint, memoized like any tool call by (tool, version, args). The examples' model tools are deterministic stand-ins. |
| Runtimes | One runtime at a time. No admitter contention or fencing. |

## Architecture

```
            SUBSCRIBE claimable / open_calls / eligible / approvals
 Materialize ─────────────────────────────────────────────▶ runtime (mz-workflows run)
     ▲                                                        │   │
     │ INSERT runs, intents, calls, results, outbox, ...      │   │
     └────────────────────────────────────────────────────────┘   │
                                         POST /invoke /tool /act  ▼
                                                   SDK endpoint (user workflows, stateless)
```

- **Everything a step can know is a key in `current`.** World fields, results, timers,
  outcomes and step outputs all use this one representation. An invocation ships a
  **snapshot**: the values of the keys the step read last time, all read at one
  timestamp (`read_at`).
- **A read missing from the snapshot ends the round.** The endpoint returns the
  missing keys, the runtime fetches them at the same `read_at`, and invokes again.
  Every round of one invocation reads at one timestamp, inside one held read
  transaction. When there are too many rounds, the invocation restarts at a fresh
  timestamp.
- **The endpoint is a pure function** from an invocation to an emission, as in
  agents-poc `handle_invoke`. Tools and actions run in the endpoint, and a model runs
  inside a tool body.

### Wire protocol

Specified in `docs/protocol.md` (Phase 0).

## Repository layout

```
pyproject.toml              uv, Python 3.13, package mz_workflows
src/mz_workflows/
  sdk/        Workflow, view, cases, step, action, tool, Ctx, fingerprints, errors
  endpoint/   ASGI app serving /manifest /invoke /tool /act; serve()
  protocol.py the wire types shared by both sides
  runtime/
    sql/      engine SQL: tables, views template, maintenance
    schema.py generates world, cases and steps arms from manifests
    loops/    invoker, caller (open_calls), admitter, executor, maintenance
    db.py     psycopg connections, SUBSCRIBE helpers
  client.py   application-side: start, signal, cancel, respond to approvals
  cli.py      mz-workflows deploy | reset | sql | run | serve
tests/        emulator fixture and scenario tests
examples/     order_exception, container_rebooking, ...
docs/sql-deltas.md   every change from the Notion SQL, with its reason
```

## Phases

Each phase ends with passing tests against the emulator.

### Phase 0: runtime ↔ SDK protocol spec — done (2026-11-05)
Write the contract between the runtime and the SDK endpoint before building either
side. Deliverables: `docs/protocol.md`, `src/mz_workflows/protocol.py` (pydantic models,
with a JSON Schema generated from them), and golden request/response fixtures in
`tests/protocol/` that both sides test against.

The spec covers:
- **Transport.** HTTP and JSON; a protocol version header and negotiation; auth
  (a shared secret now, mTLS later); timeouts, and which calls are safe for the
  runtime to retry.
- **`/manifest`.** Workflows, steps and their `after` edges, views (relation, key,
  columns), case sources, actions (key, settle, writes, idempotency class), tools
  (name, version, retry), code_version. How the runtime turns a manifest into DDL,
  and what happens when a manifest changes.
- **`/invoke` and the round loop.** `read_at`, the snapshot and missing keys, the
  round limit and restart, the `reason` field, and the determinism rules the SDK
  must follow (ctx.now, no I/O outside ctx).
- **The key grammar.** `row:`, `result:`, `output:`, `after:`, `before:`, `race:`,
  `outcome:`, `orphans:`, `version:`, with how each one is encoded and escaped.
- **Emission types.** Field-by-field: reads (key, val, fire_at, ref), calls, effects
  (effect_id, action, key, args, settle, predicted writes), approvals (identity,
  material, show, queue, timeout), children, output, finished, logs.
- **Identity derivations.** Canonical JSON, then call fingerprints, effect_ids and
  idempotency keys (including `issue`). Which side computes each, and which side
  checks it.
- **Value encoding.** Datetimes, decimals, `mz_timestamp` as epoch milliseconds,
  NULL vs absent vs JSON null.
- **`/tool` and `/act`.** Request and result types; the error model (retryable,
  permanent, unknown outcome) and how each maps to `results` and `outbox` states.
- **Failures.** A user-code exception is a failed run. An unreachable or timed-out
  endpoint records nothing and is retried. A malformed response is a protocol error.
- **Worked trace.** The refund case end to end: every request and response from the
  new ticket through the chargeback to the reply email.

Exit: the spec is reviewed, the fixtures validate against the models, and nothing
is left open that Phases 3 and 4 need.

### Phase 1: engine checks — done (2026-11-05)
Findings and the resulting SQL changes: `docs/sql-deltas.md`. Tests: `tests/engine/`.
- Docker emulator fixture. Load the Notion SQL unchanged and replay its scenarios
  by hand-writing runs and intents (as the logistics doc did).
- **Admission atomicity.** Check whether `INSERT INTO outbox SELECT ... FROM eligible WHERE effect_id = $1`
  is accepted (it may reject `mz_now()` in the view) and serialized. If it is, admission
  re-checks eligibility at the write timestamp, which closes the gap. If not, design
  an alternative and record it.
- A multi-table write transaction (`runs` + `intents` + `calls` in one transaction).
- A read transaction held across rounds: how long it can be held, and its interaction
  with `SUBSCRIBE` on the same cluster.

### Phase 2: schema plus steps — done (2026-11-05)
Engine SQL in `src/mz_workflows/runtime/sql/`, generator in `runtime/schema.py`,
`mz-workflows sql | deploy | maintain | reset`. Changes: `docs/sql-deltas.md` D1–D6.
- Port the Notion SQL into templates. Generate the `world` arms, the first arm of
  `cases`, and the `steps` table from manifests.
- Make the step changes listed under "SQL changes for steps" below.
- `mz-workflows sql | deploy | reset`.

### Phase 3: SDK and endpoint — done (2026-11-05)
`src/mz_workflows/sdk/`, `mz-workflows serve module:ENDPOINT`. The blender workflow
(`tests/sdk/blender_app.py`) reproduces every invoke fixture exactly
(`tests/sdk/test_conformance.py`). Decisions made in this phase:
- A step runs synchronously. Each `await ctx.*` resolves from the snapshot or raises
  `NeedKeys` or `Suspend` (both `BaseException`). Awaiting anything else fails the run.
- Only calls whose result is absent are emitted. Effects, approvals and children
  are emitted on every run that reaches them (protocol §5.2).
- A timed approval or confirmation reads only its race key.
- Reads return a `Row` of raw JSON values (open question Q2 stays open). Step
  inputs and model, tool and child outputs are validated into their annotated types.
- A workflow's `uses` lists every action and tool of its endpoint. Its children
  default to the endpoint's other workflows.
- Declarations: `Workflow`, `wf.view`, `wf.cases`, `wf.step(after=)`, `@action`
  (`key`, `settle`, `writes`), `@tool` (`name`, `version`, `retry`).
- `Ctx`: `rows`, `row`, `case`, `model`, `tool`, `all`, `approval`, `act`, `confirmed`,
  `sleep`, `child`, `finish`, `now`, `key`, `log`.
- Suspension is a `BaseException`. Fingerprints come from content plus case. Typed
  projections of reads. Pydantic models for outputs and arguments.
- An ASGI endpoint, plus unit tests of `handle_invoke` with no database.

### Phase 4: runtime — done (2026-11-05)
`src/mz_workflows/runtime/` (`mz-workflows run`), `src/mz_workflows/client.py`. End-to-end
tests in `tests/e2e/` drive the blender workflow through a deployed engine,
covering refunds, approvals, a chargeback withdrawing an approval, pauses, a
runtime restart and effect recovery. Decisions made in this phase:
- Watchers apply `SUBSCRIBE` updates only once their timestamp closes. A work
  queue does not re-offer a row until the subscription has passed a logical time
  taken after the row's work committed. The happy path makes exactly 2, 3 and 3
  runs for triage, resolve and reply.
- There are no leases: with one runtime, an in-memory in-flight set is enough, and
  the runtime subscribes to `due`. `claimable` and `leases` stay in the schema,
  unused.
- Read values are recorded byte-exact: the runtime stores `current`'s `val::text`,
  never a re-encoded value.
- Admission is reserve, then recheck `admissible`, then release or record
  `admitted_writes`, then execute. Recovery on start rechecks `admitted`
  reservations, retries idempotent `attempting` effects with the same key, and
  marks other `attempting` effects `unknown`.
- Invoker on `claimable` (leases), including the snapshot and missing-key loop.
- Caller on `open_calls`: model backends, and `/tool` on the endpoint.
- Admitter on `eligible`, then an executor that calls `/act` with idempotency keys
  and handles the `unknown` state and the `admitted_writes` predictions.
- Approvals queue and `client.respond(...)`. Maintenance deletes on a timer.
- Kill-mid-run, mid-call and mid-effect recovery tests.

### Phase 5: examples — done (2026-11-05)
`examples/{refunds,rebooking,assistant}`. Each has an app and a self-checking demo,
and `tests/examples` runs every demo. Found while building them: Materialize
renders `timestamptz` as `2026-11-17 00:00:00+00`, which RFC 3339 parsers reject,
so the SDK now normalizes timestamp text in the world values it hands to user code
(protocol §3.1). The aggregate "sailings on a route" read in the logistics
write-up needs no engine support: it is a user view declared like any other.
- `order_exception`: the refund agent, as a step chain.
- `container_rebooking`: from the logistics doc.
- A small tool-using agent loop.

### Phase 6: the rest of the walkthrough — done (2026-11-05)
Committed one feature at a time:
- **Claude backend** on the runtime: `claude-opus-5-5` at an explicit effort,
  structured outputs for typed answers, refusal fallbacks on by default. The model
  version was in every fingerprint. Tested against a mocked Messages API; no live
  credentials were available. Later removed with runtime model calls: a model is
  called from a tool body in the endpoint.
- **`@action.confirmed` and `@action.hold_while`** (docs/sql-deltas.md D7):
  checks are virtual workflows, re-evaluated when their reads change. Tested end
  to end (`tests/sim/test_effects.py`).
- **`@wf.revisit`, `@wf.on_effect_failed`, `supersedes=`** (docs/sql-deltas.md D8):
  handler workflows for orphaned and failed effects. Tested end to end
  (`tests/sim/test_lifecycle.py`).
- **Budgets** (docs/sql-deltas.md D9): `Budget(rate=Rate(n, per=...), value=...,
  value_limit=..., window=...)`, enforced at the gate with sliding temporal windows.
  Tested end to end (`tests/sim/test_effects.py`).
- **Operations** (`tests/sim/test_waits.py`, `tests/e2e/test_rollout_e2e.py`): `expire_after` refreshes end to
  end (the same answer re-runs nothing, a different one re-runs the step); rollout
  and canary across two endpoints, with each run recording a read of its
  `version:` key so a rollout change re-runs exactly the cases it moves; `ctx.log`
  entries in a `logs` table, kept for superseded runs until retention.
- **`Simulation`** (`mz_workflows.testing`): the walkthrough's testing API on top of
  the **real** engine and runtime, not an in-memory model of them, so it cannot
  drift from production semantics. Time is compressed rather than faked: every
  duration the SDK uses is scaled (default 1/600). The walkthrough's tests are
  ported in `tests/sim/`. Fixed on the way: starting a case
  with no input stored JSON null, not SQL NULL.
- **Examples as real processes:** each example has an importable fake model
  (`examples/<name>/fake.py`) and `python -m examples.setup <name>` creates its
  tables. The README's two-process path was run verbatim and resolved a ticket.
- `@action.confirmed` and `hold_while` checks, budgets, `revisit`,
  `on_effect_failed`, `supersedes`, `material` approvals, `expire_after`, rollout and
  canary, `Simulation`, and a real model backend.

### Phase 7: clean slate, done (2026-11-09)
Predicted writes, leases, `before:` and `orphans:` keys, `confirm_when`, `on_effect_failed` and `supersedes=` deleted. Wire protocol 1 only.

### Phase 8: effect results and pinned counterexamples, done (2026-11-09)
`await ctx.act(...)` returns the action's recorded result, `ctx.confirmed` deleted, `@action(permanent=...)`. The kernel review's T1 to T7 are strict expected failures in `tests/sim/test_counterexamples.py`. Cost baseline from `scripts/baseline.py`.

### Phase 9: validated seals at case grain, fixed deadlines, done (2026-11-09)
A `seals` table. A case finishes when the runtime's Sealer reserves its seal and a later recheck finds the finishing run still valid. A sealed case keeps its result and effects whatever its source says. Deadlines are timer seals, read by every run of the case. T2, T3 and T6 pass.

### Phase 10: ownership, hold, `compensated`, done (2026-11-09)
A done run withdraws what it omits. A pending or failed run holds the declarations of the runs since the latest done run that it omits (`declarations`, `owned`). Held declarations and cells in `unsettled` may run but not commit: no admission, no approval in the queue, no seal. An effect is orphaned only when no live case declares or holds it. `ctx.child` raises `ChildFailedError`, `ChildInputMismatchError` and `ChildTimeoutError`. `ctx.act(compensates=)` marks its target `compensated` on confirm, which frees the key and raises `EffectUndoneError`, and `reissue=` declares it anew. Approvals are `requests` of kind `person`. T1, T5 and T7 pass.

### Phase 11: gate hardening and liveness, done (2026-11-10)
Every outbox row carries its runtime's `owner`. A reservation stands only when `key_holders` shows no other effect and no other runtime on its key, so two runtimes on one engine admit each effect once, and a released contender backs off. Effect work is queued per (action, key) and re-read from `eligible` before it runs. The idempotency window and the attempt count come from the outbox, and a periodic sweep recovers `stuck_effects`. Discovery restarts at a fresh `read_at` while it learns new keys, up to `max_keys`. Model and tool errors expire after `error_retry`. Every row the runtime and client write is stamped with Materialize's logical time. Gate predicates are rows of `blocked_commits`, and `on_conflict="first"` admits the earliest version. T4 passes, and no counterexample is marked.

### Phase D1: developer loop, first half, done (2026-11-10)
`Client.start`, `Client.case` and `Simulation.start` return a `CaseHandle` with `result(timeout)`, `send` and `cancel`. A Client waits on one SUBSCRIBE, and a Simulation settles while it waits. `Simulation(time_scale=)` is a speed-up factor (default 600), reliable up to 3600 for `tests/sim/test_waits.py`. `mz-workflows dev module:ENDPOINT` deploys, serves the endpoint on a free port and runs the runtime against it in one process, and names the `docker run` command when Materialize is unreachable.

### Phase 12: the new surface over child cases, done (2026-11-10)
A workflow is one `@wf.run` body, and returning seals the case unless it called `ctx.keep_open`. Views are declared once with `view(relation, key=, row=)` and registered on the endpoint. `@wf.step` functions run as derived child workflows `<wf>.<fn>`, fixed once they return, and each `ctx.each` iteration runs as a case of `<wf>.each`. `rows.until`, `ctx.signal` and tool timeouts, `undo=` with `ctx.undo()`, and the `changes=` lint. A workflow's rollout row also assigns its derived workflows' cases, and `Simulation.deploy` serves a second code version. The examples, the Simulation tests and `comparisons/mz_workflows` use the one-body API, S8 is new, and `tests/examples/test_comparisons.py` asserts the outcome of S1 to S8. Re-scored 15 against 20 before (`comparisons/mz_workflows/NOTES.md`). Cost measured against the phase 8 baseline.

### Phase 13: automatic undo and operator cancel, done (2026-11-10)
A confirmed orphan whose action declares `undo=` is a case of `undo:<action>`, which declares the undo with `compensates=`, newest confirmed first within a case and the steps under it. Orphans without an undo go to `@wf.revisit`. A step or iteration whose effects an automatic undo compensated is voided, and reaching it again runs a fresh case of it whose undone effects take the next issue. A `cancels` row ends a case for good, sealed or not, so its committed effects are undone. `Client.cancel`, `CaseHandle.cancel`, `Simulation.cancel` and `mz-workflows cancel` write it. S2 has no handler, and cancelling a booked S7 trip cancels car, hotel and flight in that order.

### Phase 14: safe rollout, done (2026-11-10)
Identity JSON leaves out fields equal to their declared default, at any depth, keeping an action's key fields, so a field added with a default changes no effect or step ID. Every run records its case's `version:` key, and a runtime serving a workflow at one code version pins its rollout row to it, so a single endpoint redeployed with a new code version re-runs every open case. Steps and iterations run the version of their root case, canary included, and `revisit:`, `undo:` and `hold:` cases the live version of the workflow they act for. `Client.rollout(wf, to, plan=True)`, `Simulation.rollout` and `mz-workflows rollout plan` dry-run the new code against each moving case and the steps under it and write nothing. `rollout apply` raises `RolloutRefused` when the plan would undo or revisit a confirmed effect, unless forced. S8 is 1, and the sum 13.

### Phase D2: developer loop, second half, done (2026-11-10)
`run_step(fn, *args, rows=, answers=, now=)` runs a `@wf.step` function, or a workflow's body on one input, in memory through `handle_invoke`, with the `needs` round loop the rollout planner also uses (`protocol/rounds.py`). Rows come from a mapping of views to rows. Models are answered by a prompt substring, tools, approvals, awaited effects and `ctx.child` workflows by name or object, and steps, iterations and unanswered children run in memory. `check_stable(wf, input, world, answers, apply)` runs the body, lets each declared effect happen through `apply`, runs again until nothing new is declared, and raises AssertionError naming the first effect, approval, awaited call or child a run stops declaring, with the reads that changed. Every example has a `check_stable` test. `CaseHandle.describe()`, `Client.describe`, `Simulation.describe` and `mz-workflows why` report a case's status, what its newest run and the steps under it wait on, the approvals asked anywhere under it, effects held at the gate or by a run that waits or failed, undos of its effects, and voided steps.

### Phase 15: engine simplification, done (2026-11-10)
A cell is `(workflow, case_id)`. `runs`, `logs`, `approvals` and `due` have no step column, the step graph views are gone, `after:` and `race:` keys are `<wf>/<case>/<name>`, and approval fingerprints drop the step. A pending `InvokeResponse` names `suspended_on`, which runs record and `describe` reports as `waiting_on`. Client writes are rows of `facts`, kind `start`, `event` or `cancel`. Nine single-use views folded into their reader. Against the phase 8 baseline: 52 views against 44, hydration 2.73 s against 2.73 s.

### Phase 16: cost, done (2026-11-11)
Steps and iterations are sealed scopes in one cell, and `ctx.loop` iterations are checkpoints a run reads instead of every earlier page. `events_since:` gives a run the events its sealed iterations have not consumed. A run that waits only on model and tool calls it asked for the first time has them answered inside the invoke loop, up to `RuntimeConfig.eager_calls` (4) calls and `eager_time` (30 s) per invocation, and the case runs again at once. The Sealer seals the consecutive iterations one run ended in one write. Against 16.2: S6 at 200 pages 95 s against 133 s, 0.50 s per hop against 0.71 s. The target of 26.5 s, a quarter of phase 8, is missed (`docs/sql-deltas.md` D19).

### Phase 17: retention and operations, done (2026-11-11)
Maintenance moves a settled case sealed `RuntimeConfig.retention` ago to the `archive_` tables, which no view reads, and compacts the claims of retired effects. World arms keep only the keys live runs read. `mz-workflows export --since` writes runs, intents, outbox rows and seals from the hot and archive tables as JSONL. `ctx.child(retain=)` gives a child's result an expiry, and `ctx.first(*waits, name=)` seals the first wait to resolve. With the `otel` extra, the runtime emits `invoke`, `admit`, `act` and `seal` spans. Runtime failover is out of scope by the user's decision. Against 17.2: 0.498 s per hop against 0.485 s, 55 views, hydration 2.98 s against 2.56 s.

### Phase 18: paper, positioning and re-score, done (2026-11-11)
`docs/papers/mz-workflows.md` describes the built kernel: six primitives, rules K1 to K8, case, step, iteration, checkpoint and `first` seals, ownership, the gate, compensation, archiving and tracing, with the phase 17 measurements and the single-runtime limits. `README.md` states the narrow claim, the rows mz-workflows concedes, a five-minute start with `mz-workflows dev`, operations and limitations. Temporal, Restate and DBOS each have an S8 (`s8_rollout.py`) checked against their current documentation and scored 3. S4 uses `retain=` and scores 1. Final sums in `comparisons/COMPARISON.md`: Temporal 22, Restate 18, DBOS 17, mz-workflows 11.

### Phase 19: lint and format with ruff, done (2026-11-11)
`pyproject.toml` pins ruff: line length 120, target py313, rules E, F, W, I, B, BLE, UP, SIM and RUF over `src/`, `tests/`, `examples/`, `comparisons/` and `scripts/`, with UP040, UP046, UP047 and SIM105 ignored. `ruff check .` and `ruff format --check .` pass. `action(idempotency=, retry=)`, `tool(retry=)`, `run_step(rows=)` and `LocalWorld(rows=)` default to None. Protocol artifacts unchanged, and the suite passes with 521 tests and 1 xfail.

### Phase 20: protocol version 2, workers connect to the runtime, done (2026-12-06)
Phase 1 of `docs/plans/2026-12-06-endpoint-transport.md`. The runtime listens on a WebSocket (`mz-workflows run --listen`) and workers dial it (`mz-workflows serve --runtime`), with one protobuf message per item (`proto/mz_workflows/runtime/v2/runtime.proto`, `docs/protocol.md`). `deploy` records manifests in the engine and adds to the deployed set, `deploy --replace` sets it and `retire` removes a version; a manifest carries `build`, and a runtime admits only workers whose manifest is deployed. The dispatcher (`runtime/dispatch.py`) leases a worker's credit before an invocation reads, before an observation counts an attempt and before an effect is reserved, so work for a version with no worker waits and nothing is sent that stopped being wanted. `eligible` carries the declaring run's code version and the first `attempting` row records the version that executes the effect (`docs/sql-deltas.md` D24). Recovery runs in the background after the listener starts. ddir grants only effects whose action a worker serves. Not in this phase: fetching keys in the middle of a round, a process per core, adaptive limits, and `why` naming the version a case waits for a worker of.

## SQL changes for steps (working list; finalize in docs/sql-deltas.md)

1. **Runs are per step.** `runs` gains `step`. `latest` becomes
   `DISTINCT ON (workflow, case_id, step)`. `live_intents`, `stale_runs`,
   `retired_runs` and `case_results` are keyed the same way.
2. **A `steps` table** `(workflow, step, after)` written by deploy from the manifest.
   The first step has `after IS NULL`.
3. **Step input is a read.** A step with `after = x` reads
   `output:<wf>/<case>/<x>`, defined in `current_base` as the output of the latest
   *done* run of x. A re-run of x that suspends therefore does not make its
   downstream flicker. This is the same rule the Notion SQL uses for child results.
4. **Step existence in `due`.** A new arm: x's output exists and the step has no
   run. Rollback arms are per step.
5. **An upstream step being re-decided holds downstream effects and approvals.** A
   per-case analogue of `waiting_on_ancestor`: while any upstream step's latest run
   is in `rollback` or pending, downstream effects are not `eligible`, downstream
   approvals leave the queue, and downstream steps are not due.
6. **`finished` is per case.** `ctx.finish()` in any step finishes the case, so the
   reads of all its steps stop counting.
7. **Approval identity is `(workflow, case, step, name)`.** The fingerprint covers
   the material fields only. `show` is stored apart, so a reworded rationale does
   not void a decision. This replaces the "later call with the same name" rule in
   `valid_responses`.
8. **Named sleeps get a stable deadline.** The timer key becomes
   `after:<wf>/<case>/<step>/<name>`. Its `fire_at` is fixed the first time the
   step reaches it: the runtime carries it forward from the previous run's intent
   (or a `timers` table), so re-runs don't push it back.
9. **Children are emitted by step runs.** The `cases` recursion joins child intents
   through the per-step `latest`. `ancestors` stays per case.

## Open questions
- `writes=` (Notion, predicts the value) vs `affects=` (walkthrough, reads as of
  admission). Starting with `writes=`.
- Meaning of `confirmed`: the outbox outcome (Notion) or a world check
  (walkthrough). Starting with the outbox outcome, adding `@confirmed` in Phase 6.
- Branching DAGs vs chains: `after=` takes one parent in v1, so steps form a tree.
- ~~Multiple runtimes~~: decided 2026-11-05, one runtime at a time. Leases only
  cover hung invocations.
