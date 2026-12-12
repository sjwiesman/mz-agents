# Engine SQL: changes from the Notion reference

Baseline: the Notion doc "Durable Workflows as SQL", vendored verbatim as
`sql/reference/durable-workflows.sql` at commit 0091434 and since removed. It loaded
unchanged into Materialize v26.47.0.

This file lists every change the engine SQL makes to that baseline, and why. Each
change has a status. All of D1–D22 are **done** in `src/mz_workflows/runtime/sql/`
(tables, views template, maintenance) and tested in `tests/engine/test_engine.py`.

## Phase 1 findings

Those that still hold a runtime assumption are pinned by tests in
`tests/engine/test_materialize.py`, so a Materialize upgrade that changes them fails
loudly.

| # | Finding | Consequence |
|---|---|---|
| F1 | `INSERT … SELECT` rejects any `SELECT` that reaches `mz_now()`, even behind a materialized view: *"calls to mz_now in write statements are not supported"*. `eligible`, `candidates` and `versions` all reach temporal filters through `rollback` → `current`. | The doc's suggested fix for the admission gap (re-check eligibility inside the admitting write) is impossible. See D1. |
| F2 | The `approvals` view does not exclude rolled-back runs. A request stays in the reviewers' queue from the moment a premise breaks until the re-run is recorded. | A reviewer can approve something that no longer holds. The answer is harmless (the re-run no longer asks), but the queue lies. See D2. |
| F3 | A read transaction pins its timestamp. Every statement in it reads at the first statement's `mz_now()`. Holding one for seconds blocks neither table writes nor a `SUBSCRIBE` on another connection. | Protocol §5.3 works as specified: one held read transaction per invocation, across rounds. Open question Q1 is resolved. |
| F4 | A transaction may only touch objects in the time domain of its first query (roughly: the schemas it referenced). | Every runtime read goes through the engine schema (`current`, `due`, …), never a user's source schema. The engine lives in one schema. |
| F5 | `AS OF` only reaches back about a second without `RETAIN HISTORY`. | `AS OF` is not a fallback for the held transaction. Unused for now. |
| F6 | Reads and writes cannot share a transaction. A multi-table write-only transaction (`runs` + `intents` + `calls`) is atomic. | Confirms the protocol's two-transaction model: read at `read_at`, then record. A run that lands already invalid is simply due again. |
| F7 | A transaction whose first statement is a bare `SELECT mz_now()` runs on `mz_catalog_server` (noted in the reference SQL). | The runtime takes `read_at` with a `SELECT` that touches an engine table. |
| F8 | Materialize does not infer array parameter types: `= ANY(%s)` fails. | The runtime casts explicitly: `= ANY(%s::text[])`. |

## Changes

### D1. Admission is reserve-then-recheck — done

**Problem.** The runtime admits what its `eligible` `SUBSCRIBE` shows, but that row
can be stale: an input may have changed between the update being emitted and the
outbox write. F1 rules out rechecking inside the write.

**Change.** Admission becomes three steps, using strict serializability (each
statement reads at a timestamp after every write that committed before it):

1. **Reserve.** Insert the outbox `admitted` row. This claims (action, key), so
   `eligible` stops offering it.
2. **Recheck.** `SELECT 1 FROM admissible WHERE effect_id = $1`. This read is strictly
   after the reservation, so it sees every invalidation that committed before it.
3. **Commit or release.** If admissible, insert `admitted_writes` (separately, after
   the recheck, so a released reservation never flickers its prediction into
   `current`), then call `/act`. If not admissible, insert a `released` outbox row.
   Nothing ran, and the effect may become eligible again.

The remaining window runs from the recheck to the `/act` call. That is the point of
no return, measured in milliseconds, not in `SUBSCRIBE` delivery latency.

**SQL.**
- New view `admissible`: `eligible` without its "key already in the outbox" clause.
- New outbox state `released`, with `effect_state` keeping its latest-row-wins rule.
- New view `claims`: (action, key) pairs held by an outbox row whose effect is not
  `released`. Every `EXISTS (SELECT FROM outbox o WHERE o.action = … AND o.key = …)`
  in `effect_status`, `eligible`, `conflicts`, `held` and `retired_runs` reads
  `claims` instead, so a released reservation frees the key.
- `effect_status` never reports `released`. A released effect has no final
  `outcome:` and its emitter keeps waiting, which is correct: it was never run.

Verified by `test_released_reservation_frees_the_key` (engine views) and
`test_invalidated_after_eligible_is_released_without_acting` (the runtime's
`Effects.handle` on the shipped `admissible`).

**Several runtimes.** Every outbox row carries its runtime's `owner`.
`outbox_heads` keeps each runtime's newest row per effect, and `effect_state`
prefers a head that is not `released`, so one runtime's release leaves another's
reservation in force. `key_holders` lists every head of an (action, key) that is
neither `released` nor of a compensated effect. A reservation stands only when
`key_holders` shows nothing for its key but itself. Ordering reservations by their
stamps does not work, because a stamp is not commit order. The later of two
reservations to commit sees the other, so at most one wins, and both may release.
A released contender waits a random moment before its key is offered again.

### D2. Rolled-back runs leave the approvals queue at once — done

`approvals` adds `AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)`.
A request disappears the moment its premises break, not when the re-run lands.
If the re-run asks again with the same material fields (same fingerprint, §7.2),
the request reappears, and an answer already given still counts.

### D3. Steps (superseded by D10)

A workflow now has one body, step `run`. What follows describes the step chain D10 replaced.

From `PLAN.md` ("SQL changes for steps"):

- `runs` gains `step`. "Latest" is per (workflow, case, step) in `latest`,
  `live_intents`, `stale_runs`, `retired_runs` and `case_results`.
- New table `steps (workflow, step, after)`, written by deploy from manifests.
- `due` gets a per-step arm: a step is due when its upstream `output:` key is
  present and it has no run. The rollback arm is per step.
- Upstream re-decision holds downstream steps: a per-case analogue of
  `waiting_on_ancestor` keeps downstream steps out of `due`, their effects out of
  `eligible`, and their approvals out of `approvals`.
- `finished` is per case. `ctx.finish()` in any step ends the reads of every step.
- Children are emitted by step runs. The `cases` recursion joins through the
  per-step latest run.

### D4. Protocol keys — done

From `docs/protocol.md` (S1–S8):

- S1: new `output:<wf>/<case>/<step>` arm, from the latest done run per step.
- S2: `row:case/<wf>|<case>/input` becomes `input:<wf>/<case>`.
- S3: `row:event_log/…/events` becomes `events:<wf>/<case>/<name>`.
- S4: `valid_responses` loses the "later call with the same name" rule. Approval
  identity carries the material fields instead.
- S5: every generated ID component is escaped
  (`replace(replace(replace(x,'%','%25'),'/','%2F'),'|','%7C')`).
- S6: timer, deadline and race keys gain a `<step>` component.
- S7: the runtime computes `intents.ready_at` with carry-forward. No SQL change.
- S8: a child result comes from the run that finished the case.

### D5. Generated arms — done

`world` and the first arm of `cases` are generated from manifests (Phase 2). The
example tables (`tickets`, `orders`, `payment_state`, `refund_policy`) leave the
engine file.

### D6. Smaller changes made while porting — done

- **Engine schema.** The engine lives in one schema, `agents` by default
  (Materialize reserves the `mz_` prefix). Deploy creates missing tables and drops
  and recreates every view. That kills any `SUBSCRIBE` on an engine view, so the
  runtime restarts its loops after a deploy.
- **One `due` row per (case, step).** When several reads broke, `due` names the
  first by key order. The reference emitted one row per broken read.
- **`claimable` and `leases` are per step,** and part of the engine rather than a
  proposal.
- **`effect_state` tie-break.** Outbox rows for one effect written in the same
  millisecond are ordered by lifecycle (admitted < released < attempting <
  final). `mz_timestamp` has millisecond resolution, so the reference's
  `ORDER BY at DESC` was ambiguous for fast transitions.
- **`overlay` carries `admitted_at`,** so `current_base` no longer joins back to
  `admitted_writes`. That join could duplicate a key when two effects predicted
  the same value.
- **Approval entries in `runs.approvals`** use the protocol's field names:
  `{fingerprint, name, queue, show, material}`. Answers carry `edited`.
- **`case_results`** reports a case as failed only while it is not finished, using
  the newest failed step.
- **Known limit: steps of one case do not see each other's tentative writes.**
  Visibility of uncommitted writes (`prior`, `visible`, `depends`) follows case
  ancestry, as in the reference. A downstream step reads committed state, which is
  normally what it should see, because it runs after its upstream step's effects
  are confirmed.

### D7. Action checks: `confirmed` and `hold_while` — done

Checks reuse the engine instead of adding a mechanism. Each one is a virtual
workflow with one step, `check`, which returns a bool and may only read. Its reads
are premises, so `due` and `rollback` re-evaluate it exactly when what it read
changes. Nothing polls.

- **`confirm:<action>`** has one case per effect in the new `executed` state: the
  endpoint returned OK, but there is no proof yet. The view `proven` lists executed
  effects whose check's latest current run returned true. The runtime subscribes
  to it and records `confirmed`. Until then `outcome:<effect>` stays absent, so
  `ctx.confirmed` keeps waiting, and a timeout can win.
- **`hold:<action>`** has one case per declared effect not yet past the gate. The
  view `hold_clear` lists effects whose check's latest current run returned false.
  `admissible` requires it for actions with a hold check, which fails closed: an
  effect whose check has not run, failed, or is being re-evaluated is held.
  `held` reports `held by hold_while`.
- Both kinds of case come from generated arms of `cases` (a `CHECK_ARMS` marker),
  with input `{effect_id, args}`. A generated `checked_actions` view lists which
  actions have which checks.
- `executed` counts wherever an admitted effect is live: `claims`, `overlay`,
  `own_admitted`, `orphans`, and the lifecycle tie-break (after `attempting`,
  before final states).
- **Found by the end-to-end test:** a hold case must outlive the effect's
  admission reservation. When it ended at reservation, its run left `latest`, the
  recheck saw no `hold_clear`, and the runtime released the reservation, which
  revived the case, without end. Hold cases now end only once the effect is
  `attempting` or later.

### D8. After the point of no return: revisit, on_effect_failed, supersedes — done

Both handlers are virtual workflows with one step, `handle`, whose cases come from
fixed arms of `cases` and generated lists (`revisit_handlers`,
`failure_handlers`). Unlike checks, they are full steps: they can read, call
models and declare effects, which pass the gate like any other.

- **`revisit:<wf>:<step>`** has one case per case of `<wf>` whose `<step>` has
  orphans: effects that are admitted, attempting, executed or confirmed, which the
  step's latest done-or-pending run does not declare. The run must be **done**: a
  pending re-run is still deciding, and revisiting then would compensate
  prematurely. A cancelled case's committed effects are orphans too, so revisit is
  also how a cancellation compensates. Input: `{effects: [{effect_id, action, args,
  state}]}`. To support this, `latest_run` in the `cases` recursion now carries
  `step` and `status`.
- **`failed:<wf>:<action>`** has one case per failed effect of `<action>` emitted
  by `<wf>`. Input: `{effect_id, action, args, error, issue}`.
- **`supersedes`.** An effect intent's value now carries `issue` and
  `supersedes`. A failed effect that a live effect supersedes gives up its claim
  (`claims`), and drops out of `versions`, so the replacement neither conflicts
  with it nor finds its key taken. The replacement's `issue` is one higher, so its
  effect ID, and therefore its idempotency key, is fresh.

### D9. Budgets — done

An action may declare a budget: at most `rate_count` admissions per `rate_ms`,
and at most `value_limit` total value per `value_ms`, shared by every case and
workflow. A step computes each effect's `value` when it declares the effect (the
action's `value=` function), and it travels in the effect intent.

- A generated `budgets` view lists each action's limits.
- `budget_spend` is the effects admitted and not released, with their first
  admission time and value. `budget_rate_use` and `budget_value_use` keep the spend
  inside each window with a temporal filter, so held effects drain on their own as
  old spend leaves the window. Nothing schedules them.
- `over_budget` lists candidates whose admission would exceed a limit, counting
  every other effect's usage but not their own. That makes the admission recheck,
  which sees the effect's own reservation, agree with `eligible`. `admissible`
  excludes them; `held` reports `over budget`.
- The runtime serializes admissions of one budgeted action. Concurrent rechecks
  would each count the other's reservation, both release, and retry without end
  (the livelock seen in Phase 1).

### D10. One body, with steps and iterations as derived children (done)

A workflow has one body, invoked as step `run`, and returning seals the case.
Steps and `ctx.each` iterations are cases of workflows the SDK derives.

- **One step per workflow.** Every run named step `run`. The `after` arm of
  `due` and the `output:` keys are gone. D14 drops the step column.
- **Derived workflows.** A generated `derived_workflows (workflow, kind, parent)`
  lists `<wf>.<step>` (kind `step`) and `<wf>.each` (kind `each`). Their cases
  are children of the parent's cases. `sealable` gives their runs the seal scope
  `step`, every other workflow scope `''`, and `sealing` reserves per scope.
- **Step seals.** `finished` includes scope `step`. A step seal ends the child's
  reads and fixes its result, but unlike a case seal it does not make the case
  exist: only `finished WHERE scope = ''` feeds `cases` and `settled`. A step child
  exists while some live case declares it, held declarations included. Once a
  completed parent run omits it, it leaves `cases`, and its effects appear in
  `orphans` and in the parent's revisit handler. Maintenance keeps a finished
  case's child intents until the child is case-sealed.
- **Revisit per workflow.** `revisit_handlers` is `(workflow, handler)`, and a
  derived workflow maps to its parent's handler, so a step's orphaned effects
  reach the parent's `@wf.revisit`.
- **Newest run.** Every newest-run choice orders by `version DESC, run_id DESC`,
  since two runtimes may record one version of a case twice.
- **Keyed calls.** A `result:` value carries `digest`, the request's own
  fingerprint, when the call was made with `key=`. It comes from the request row.
- **Events have a `since`.** The `events:` arm moved from `world` to
  `current_base` with `since = min(at)`. A race on it (`ctx.signal(timeout=)`) is
  decided by the first event, and a later event cannot turn a won race into a
  timeout. `ctx.keep_open` and `rows.until(timeout=)` are `after:` reads and need
  no engine change: a done run that is not `finished` stays live, and its timer
  firing rolls it back.
- **Raced calls are asked.** `awaited_results` lists the `result:` keys live runs
  read directly or race through a timeout that has not resolved. `open_calls`
  reads it, so `ctx.observe(timeout=)` makes its call.
- **Declared undo.** A generated `undo_actions (action, undo)` lists the actions
  that declare `undo=`. The `undoable:<wf>/<case>` arm of `current_base` lists,
  newest confirmed first, the confirmed effects of those actions that the case
  owns, or that a step or iteration child it still reaches owns (`ancestors`
  through `derived_workflows`, with the child's case ID under the case's). A
  compensating effect's key ends with the effect ID it compensates, so undos of
  different targets never conflict and each has its own ID.

### D11. Automatic undo and operator cancel (done)

An orphan whose action declares an undo is undone by the engine. A cancel
ends a case for good.

- **One orphan test.** `cases` computes `orphaned` inside its recursion: effects
  admitted, attempting or confirmed that no declaration of a live case names,
  held ones included. Compensating effects are never orphaned. The revisit arm
  reads it, for orphans whose action is not in `undo_actions`.
- **Undo cases.** A confirmed orphan whose action is in `undo_actions` is a case
  of `undo:<action>`, keyed by its effect ID, with input `{effect_id, args,
  result}`. Its body declares the undo with `compensates`, which passes the
  gate like any effect. The case exists only while the effect is an orphan, so
  it ends when the undo confirms, and it vanishes, withdrawing an undo not yet
  admitted, if a case owns the effect again. The admission recheck sees the
  undo only while its case exists, so no undo is admitted while a case owns or
  holds its target.
- **Undo order.** `effect_declarers (effect_id, root, workflow, case_id)` names
  the cases whose runs declared each effect, with the user workflow a step or
  iteration case belongs to. An orphan waits for its undo case while a related
  orphan with an undo is admitted or attempting, or confirmed later and not yet
  compensated. Two orphans are related when a case of one root declared each
  and one case ID is the other or under it. Sibling steps unwind independently.
- **Voided step seals.** `voided` lists step seals whose case, or a step or
  iteration case it declares, declared an effect compensated by an effect of an
  `undo:` or `revisit:` case. Such a case stays in `finished`, so it never runs
  or seals again, and its `result:case:` value has status `voided`. The SDK
  starts the next run of the step under a new case ID (protocol §4.1). An undo
  by `ctx.undo()` voids nothing, so a saga that undoes a step's booking does not
  book it again.
- **Cancels.** A cancel is a row (a `cancel` fact since D15). `cases` drops a
  cancelled case from every arm, its seal included, so its declarations stop
  owning, and its children exist only through other parents or their own case
  seal. `Client.cancel`, `CaseHandle.cancel`, `Simulation.cancel` and
  `mz-workflows cancel` write it. Nothing deletes start facts.
- **Retention.** `stale_runs` keeps a run for the revisit arm only when the
  orphan's action has no undo.

### D12. Rollout assignment (done)

Every case a rollout touches has one defined code version, and every run reads it.

- **`rollouts`** is the newest `rollout` row per workflow.
- **`assigned_version`** has four arms. A case of a workflow that is not derived
  and has a rollout row gets `canary`, `live`, or with `drain` its newest run's
  version. A step or iteration case takes the version of the nearest case of the
  workflow it derives from, through `ancestors`, so canary hashing and drain
  never split a case from its steps. A `revisit:<wf>` case takes `live` of
  `<wf>`. An `undo:` or `hold:` case, keyed by effect ID, takes `live` of the
  smallest `effect_declarers.root` of its effect.
- **Always read.** The runtime records `version:<wf>/<case>` on every run, so a
  changed assignment rolls the run back even when one code version serves the
  workflow. On start it writes a rollout row for each workflow it serves at one
  code version whose newest row names another.
- **Plans read, never write.** `rollout plan` reads `cases`, `assigned_version`,
  `latest`, `intents`, `owned`, `seal_state`, `voided`, `requests`,
  `key_holders`, `ancestors`, `effect_state`, `undo_actions`,
  `revisit_handlers` and `current`.

### D13. Every live case has an input key (done)

A body never runs on an input it cannot see.

- **`world`** emits `input:<wf>/<case>` for every row of `cases`, JSON null for
  a case given no input. The key is absent only while the case is not in
  `cases` at the run's `read_at`.
- **The SDK suspends on absent input.** A run whose `input:` key, or every
  case-relation column, is absent ends `pending` with those reads alone. It
  declares nothing, so no child or effect is declared from a missing input,
  and the key appearing rolls the run back.

### D14. One cell per case (done)

A cell is `(workflow, case_id)`. Nothing in the engine is finer than a case.

- **No step column.** `runs` and `logs` drop `step`. `latest`, `latest_done`,
  `declarations`, `live_intents`, `stale_runs` and `due` pick the newest run per
  case. `requests` of kind `person` drop `step`, and so do `approvals` and the
  approval fingerprint.
- **No step graph.** `steps`, `step_ancestors` and `blocked_steps` are gone.
  `unsettled` is `(workflow, case_id)`: the children no settled owner declares.
  `sealable`, `held_effects` and `approvals` join it by case. A generated
  `workflows (workflow)` lists the declared workflows, and only their cases are
  `new case` in `due`.
- **Keys.** `after:<wf>/<case>/<name>` and `race:<wf>/<case>/<name>` have three
  components.
- **What a run waits on.** `runs.suspended_on` is the JSON array of the
  response's `suspended_on` keys, set on pending runs only. `describe` reads it
  instead of guessing from the run's absent reads.

### D15. Client writes are facts (done)

`facts (workflow, case_id, kind, name, payload, at)` replaces `started`,
`events` and `cancels`. Every row is stamped with a logical time.

- **`start`** rows feed `cases`, with `payload` as the input. Nothing deletes
  them.
- **`event`** rows are the `events:<wf>/<case>/<name>` arm of `current_base`,
  the payloads in `at` order with `since = min(at)`. Maintenance deletes them
  seven days after their case finished.
- **`cancel`** rows remove a case from `cases` for good, sealed or not. Nothing
  deletes them.
- `Client.start`, `send` and `cancel`, the `Simulation` methods of those names
  and `mz-workflows cancel` write them. `describe` reads `cancel` rows.

### D16. Single-use views fold into their reader (done)

A view that one other view reads, and that no runtime, client or test query
names, is a CTE or subquery of its reader. Nothing it computes changes.

- `over_budget` holds `spend`, `rate_use` and `value_use`, which were
  `budget_spend`, `budget_rate_use` and `budget_value_use`.
- `blocked_admissions` holds `hold_clear`, `effect_status` holds `compensating`,
  `open_calls` holds `awaited_results`, `held` counts the wanted keys itself, and
  the approval arm of `current_base` picks each approver's latest answer itself
  (`valid_responses`).
- The maintenance delete of superseded results is its own query, so
  `stale_results` and its index are gone.

### D17. Steps and iterations are sealed scopes in one cell (done)

A step and an iteration of `ctx.each` run inline, in their case's own runs, as a
*scope* of the case (protocol §5.5). They are no longer cases of derived
workflows: `derived_workflows`, the `step` seal scope and the derived arms of
`assigned_version` and `undoable:` are gone.

- **Tagged rows.** `intents.scope` names the step or iteration a read, effect or
  child was made in, SQL NULL for the body itself. A run records each scope that
  ended in it as an intent of kind `scope`, with `{output, input}`. No run-level
  column carries a step.
- **Scope seals.** `sealable` has a second arm: a scope that ended in the latest
  run, done or pending, of a settled case that is not finished, not sealed yet,
  whose reads made in it and in the scopes under it are still current. An
  iteration also waits for the seal of the iteration before it (`input ->>
  'prev'`). The Sealer rechecks and seals per `(case, scope)` (D18), and the
  `due` exclusion applies to case seals only. `finished` is case seals only.
- **`sealed:<wf>/<case>/<scope>`** is an arm of `current_base` from
  `seal_state`: `{status, output, input}`, with status `voided` once an
  automatic undo voided the seal.
- **Reads of sealed scopes stop counting.** `live_intents` leaves out every
  intent of the latest run made in a sealed scope or one under it, so `rollback`,
  timers, races, `open_calls` and `approvals` ignore them.
- **Reaching.** `owning_runs` lists the runs whose declarations a case owns:
  its newest run, and while that one is not done, every run since its newest
  done run, all but a newest run that did not fail `held`. The recursive
  `reached` view lists the sealed scopes a case reaches: one whose `sealed:` key
  an owning run read, one whose key the run that sealed a reached scope read
  inside it, and the `prev` of a reached iteration. A voided seal is never
  reached. Both views are indexed: `reached` is recursive and feeds
  `declarations`, `live_intents` and through them `cases` and `current`, and
  computing it once instead of inside each of those indexes' dataflows keeps a
  hop as fast as without scopes.
- **Declarations through scopes.** `declarations` adds, for every reached scope,
  the effects and children the run that sealed it declared inside it, with
  `via`, the scope the reach starts from. `live_intents` adds those effects as
  `fixed` rows, which `valid_intents` keeps whatever happened to the run that
  sealed them, so the gate keeps admitting them. A scope no owning run reaches is
  unreached, and what it declared is orphaned, undone or revisited exactly as an
  omitted effect of the body is.
- **`voided`** is `(workflow, case_id, scope)`: a sealed scope that, in the run
  that sealed it or in a sealed scope under it, declared an effect an `undo:` or
  `revisit:` case compensated.
- **Undo order.** `effect_declarers` drops `root`. Two orphans are related when
  one case declared both.
- **Retention.** `stale_runs` keeps a run that sealed a scope, and a run since
  the newest done run that reads a `sealed:` key no newer run reads. Maintenance
  never deletes reads of `sealed:` keys. `approvals` gains `scope`.

### D18. Loop checkpoints and the events tail (done)

`ctx.loop` iterations are scopes `loop:<name>:<i>`, and a run of a loop or of
`ctx.each` over `ctx.events` reads one checkpoint and the events its sealed
iterations have not consumed, so the rows a run writes stay constant as the
loop grows.

- **`loop_seals`** lists the sealed iterations of top-level loops, `loop:` and
  `each:` scopes, with their loop (the scope without its index, generation
  suffix included), their index, their loop's `checkpoint:` key, and
  `loop_voided` when any iteration of the loop is voided. It is indexed on the
  key, since `reached` and `current` both read it.
- **`checkpoint:<wf>/<case>/<loop>`** is an arm of `current_base`: the newest
  iteration of `loop_seals` per key, `{status, index, output, input}`, with
  status `voided` when the loop is. A run reads it in the scope of the
  iteration after the one it names, or in the body once that iteration
  stopped the loop. The seal of that next iteration moves the checkpoint and,
  in the same timestamp, takes the read out of `live_intents`, so a seal never
  rolls back the run that read the checkpoint.
- **Reaching through a checkpoint.** `reached` has a third base arm: every
  iteration in `loop_seals` whose key an owning run read, while its loop is not
  voided, with `via` the iteration itself. Joining each iteration directly,
  instead of the newest and its `prev` chain, keeps the recursion one step
  deep when the checkpoint moves.
- **`events_since:<wf>/<case>/<name>/<n>`** is the `events:` array after its
  first n elements. The arm covers the keys live runs read, sliced with
  `jsonb_array_elements ... WITH ORDINALITY` from the same aggregate as the
  `events:` arm, so the two agree on order. A key no run read yet is not in
  `current`: the runtime's fetch slices it from the `events:` key
  (`invoker.current_text`). An empty tail is absent.
- **Retention.** `stale_runs` keeps a run since the newest done run that reads
  a `checkpoint:` key no newer run reads, and maintenance never deletes reads
  of `checkpoint:` keys, as for `sealed:`.
- **Sealing scopes keeps up with the runs.** A page of S6 arrives about as
  fast as a seal lands, so a seal must not cost a run or a release:
  - `due` names a changed read from `live_intents`, not `intents`. A read made
    in a sealed scope never names the reason, so a seal never changes the
    reason of a case already due, which the runtime's work queue would take for
    new work and run twice.
  - The Sealer seals a step or iteration with no reservation: it rechecks
    `sealable`, then writes `sealed`, and a failed recheck writes nothing. A
    reservation does not shorten the window between the recheck and the seal,
    and each write is one more timestamp every engine dataflow processes. Case
    seals keep reserve-then-recheck.
  - The recheck of a step or iteration accepts any sealable run that ended the
    scope with the same output and input, and the seal names that run. A run
    that re-ran the scope before its seal landed is the latest run by the time
    of the recheck, and would otherwise release the seal every page.

### D19. Calls answered inside the invoke loop (done)

A run that waits only on model and observations it asked for the first time
does not wait for `open_calls` and `due`: its invocation answers them and runs
the case again at once.

- **When.** The response is `pending`, and every key in `suspended_on` is the
  `result:` key of a model or observation whose request the run wrote. A call
  whose request an earlier run wrote is being answered elsewhere and is left to
  `open_calls`. So is everything when a run also waits on an approval, a timer,
  a child or a race.
- **How.** The invoker reserves the calls with the `Caller`, records the run
  and its requests as always, hands the calls to the `Caller` as `open_calls`
  rows (`answer_inline`), and once every
  answer is recorded starts a new read transaction at a fresh `read_at` with
  reason `read result:<fp>`, which is the reason `due` would give. An
  invocation answers at most `RuntimeConfig.eager_calls` calls (default 4) and
  spends at most `eager_time` (default 30 s) on them. `eager_calls=0` turns it
  off.
- **Same records.** The `Caller` records an inline answer exactly as one from
  `open_calls`: the request row the run wrote, a result row stamped when it
  lands, the observable's Retry policy, and an error result that expires after
  `error_retry`.
- **Failures and crashes.** An answer still running when the time runs out
  records its result when it ends. One that raises, such as a model version
  this runtime does not run, leaves the call open, and the invocation ends. A
  runtime that stops mid-call leaves the run pending on a call with a request
  and no result, which `open_calls` lists, so the next runtime answers it.
- **No double work.** `open_calls` may list an inline call between its request
  and its result, even before the commit of the run that asks for it returns
  to the invoker. The reservation is made before that commit, so the `Caller`
  hands the row to the inline answer instead of calling again. It raises what
  the inline answer raised, so a refused observe request parks as it would
  through `open_calls`, and answers the call itself only when the inline answer
  never ran. One invoker runs one invocation of a case at a
  time, and a `due` row for a case it was running, or ran again inline, runs
  the case only if `due` still lists it when read directly.
- **Iterations sealed together.** `sealing` lists an iteration once the one
  before it is sealed, and `sealable` no longer waits for it. The Sealer seals
  the iteration and, in the same write, each iteration after it that the same
  recheck finds sealable, following `input ->> 'prev'`.
- **Index lookups.** The invoker reads `current` and `requests` with literal
  `IN` lists, which Materialize answers from an index without building a
  dataflow. `requests` has an index on `fingerprint`.
- **Cost.** S6 at 200 pages took 95 s, against 133 s with every call answered
  through `open_calls`. The target of a quarter of phase 8's
  106 s, 26.5 s, is missed: a page answered inline still costs about 0.3 to
  0.4 s on the emulator.
  - A fresh read of `current` after the result landed, 50 to 110 ms, while
    the engine's dataflows take in the write.
  - A second round for the next call's absent `result:` key, about 20 ms.
  - Reading the previous run, its intents and its timer seals, about 60 ms.
  - Two commits, the run with its requests and then the result, 35 to 70 ms
    each.
  - About one commit in ten stalls for a second under the engine's load.
  - Every fifth page waits for `open_calls` and `due`, once an invocation's
    four calls are spent.

  Reaching the target would take writing fewer runs or reading less freshly:
  not recording the runs between inline answers, or answering from the
  previous snapshot. Both give up run history or the one-`read_at` guarantee,
  and neither is done.

### D20. Cold storage, claim compaction and live world keys (done)

The engine's resident state grows with its live cases, not with every case it
ever ran or every row of the user relations.

- **Archive tables.** `archive_runs`, `archive_intents`, `archive_outbox` and
  `archive_seals` hold the rows maintenance moved, each with `archived_at`. No
  view reads them.
- **When a case is archived.** Maintenance snapshots, into a temporary table,
  the cases sealed over `RuntimeConfig.retention` ago (default 7 days) that are
  settled: every effect the case owns has its key claimed or was compensated,
  none it declared is admitted, attempting or unknown, or admitted within a
  budget window of its action, no orphan it declared awaits its undo or its
  workflow's revisit handler, and every child it declares is finished. Every
  later statement moves exactly those cases, whatever the earlier ones change
  in the views.
- **What moves.** Their intents, runs and seals move to the archive. Their
  `start` facts are deleted, so the ID is free again. Their calls, approvals,
  answers, logs and event facts are deleted by the retention arms, as before.
  A `cancel` fact is never deleted, so a cancelled case stays cancelled.
- **A named case keeps its seal.** When a source other than its seal still
  names the case, its case seal stays and it stays finished with its result:
  a row of its case relation, a child declaration of a case not archived, a
  live read of its `result:case:` key, or the effect or orphans a `hold:`,
  `undo:` or revisit handler case is about. The seal moves on a later pass,
  once nothing names it. A sealed child a live parent reads therefore keeps
  its `result:case:`.
- **Order.** The moves keep every state between two statements one the views
  read correctly. Effects are retired before the declarations leave, so none
  becomes an orphan and is undone. `start` facts go before case seals, so a
  case never exists without its seal and runs again. A compensated effect's
  rows move after its declarations, so it never becomes a version again.
- **Claim compaction.** An effect that archived cases declared and no other
  case's runs declare, and that is no orphan, is compacted. A `confirmed` or
  `failed` one gets a copy of its newest row with `retired` set, stamped just
  after it, and its earlier rows move: it keeps its key claimed and its
  `outcome:` key, and `orphaned` and `orphans` skip it. A `compensated` one
  moves whole. An effect whose every reservation was released moves whole
  whatever its case, since a `released` effect reads as one with no rows.
- **World keys for live reads.** `world_rows` is every user relation row as
  `row:` keys, unindexed. `world` keeps only the rows some `live_intents` row
  reads, directly or as a race's `ref`: each relation is semi-joined on its
  key column against the row IDs parsed and unescaped from those keys, before
  its columns become keys, so the semi-join arranges one row per relation row
  (none when the user indexes the key column) and `current_key` holds only live
  keys. The invoker reads a `row:` key absent from `current` from
  `world_rows`, as it slices an `events_since:` key, and a run that records the
  read brings the key into `current` in the same timestamp.
- **Sweep.** `stuck_effects` carries what the sweep needs and is indexed, so
  the sweep reads an index instead of building a dataflow every time.
- **Limits.** A confirmed effect's claim is permanent, so each one keeps one
  outbox row. Two maintenance passes that overlap may archive a row twice. A
  case cancelled before it sealed is not archived.

### D21. Audit export, retained children and `ctx.first` (done)

- **Export.** `mz-workflows export --since <time>` (`runtime/audit.py`) writes
  the runs, intents, outbox rows and seals stamped at or after `<time>` as
  JSON lines `{table, archived_at, row}`, the hot table first and then its
  archive, timestamps as epoch milliseconds. An intent goes with its run. A
  row identical in every column but `archived_at` is written once, so a row
  two overlapping maintenance passes both archived, or one a pass left in
  both tables, appears once. A retired outbox copy and its archived original
  share an `effect_id` and differ in `at` and `retired`, so both appear.
  Superseded runs, the reads of a finished case's latest run, calls,
  approvals, answers, logs and events are deleted rather than archived, so
  the export never holds them.
- **Retained children.** `Child.retain_ms` is recorded in the child intent's
  `val`. When the Sealer seals a case, it reads the child intents naming it
  through the `intents_key` index, and when there are some and every one
  carries `retain_ms`, it writes the case seal with `expires_at`, the seal's
  time plus the longest. `finished` carries `expires_at`, and the `done` arm
  of `result:case:` is a temporal filter, `mz_now() < coalesce(expires_at,
  max)`, so the key disappears at the instant and a live parent that read it
  rolls back and waits. The case stays finished until maintenance archives
  it: a case whose seal expired is archived whatever names it, and the
  calls, approvals, answers, logs and events of every archived case are
  deleted with the snapshot, so a new case under the same ID asks its
  questions afresh. Deleting those by the snapshot rather than by the
  retention arms closes a gap: a pass whose retention arms ran before the
  expiry and whose snapshot ran after it would leave the calls of a case no
  longer in `finished`. The next declarer starts a new case under the ID.
  Effects keep their identity across it, so a confirmed one is not repeated.
- **`ctx.first`.** Scope `first:<name>` (`first:<name>~<g>` after a voiding
  undo). The waits resolve in the scope, in argument order, and the first that
  resolves ends it with `output` `{index, value}` and `input` null. Its seal
  needs no new view: the `sealable` scope arm, `reached`, `live_intents` and
  the approvals queue treat every scope that is not a timer alike, and the
  seal moves to the archive with the case's other seals.
- **Cost.** No view was added. The `result:case:` arm gains one temporal
  filter. A hop took 0.485 s (55 views, hydration
  2.56 s). Alternating runs of the parent commit and this one over 60 pages
  measured 0.47 to 0.64 s and 0.51 to 0.55 s a hop, so the hop is unchanged
  within the emulator's noise.

### D22. Tracing spans (done)

- **Spans.** With the `otel` extra (`opentelemetry-api`) importable, the
  runtime emits spans through the tracer provider the process configures
  (`runtime/tracing.py`): `invoke` around one invocation of a due case, with
  the runs it recorded, `admit` around an effect's reserve-then-recheck, with
  whether it was admitted, `act` around one `/act` call, with its attempt and
  outcome, and `seal` around one `sealing` row or one recovered reservation,
  with whether it was reserved and its outcome. A step or iteration seal has
  no reservation, and its span says so with `reserved` false. Attributes are
  prefixed `mz_workflows.`. Without the API, `span` returns one shared no-op
  context manager.
- **Failover.** Out of scope by the user's decision: there is no `runtimes`
  table, heartbeat, standby or takeover.
- **Cost.** No view or table was added. A hop took 0.498 s
  (55 views, hydration 2.98 s) against 0.485 s in
  17.2. Alternating runs of the parent commit and this one over 60 pages, with
  the API installed and no tracer provider configured, measured 0.501 and
  0.523 s against 0.501 and 0.500 s a hop, so the hop is unchanged within the
  emulator's noise.

### D23. `ctx.undo()` waits, and operators decide unknown effects (done)

- **`undoable:`.** The arm of `current` now holds `{"open", "undoable"}`.
  `open` lists the effects a case owns that compensate nothing and have no
  final state, with their scopes and `unsent`, `in_flight` or undecided
  `unknown`. An `admitted` or `released` row reads as `unsent`, so the key
  does not change at a reservation and roll back the run that read it (DD29).
- **`decisions`.** A new insert-only table of operators' choices on
  `unknown` effects, written by `Client.decide` with one `INSERT ... SELECT`
  that checks the effect is `unknown` and undecided. `current` serves it as
  `decision:<effect_id>`.
- **Key yield.** `claims` is now the distinct keys of `claim_holders`, which
  names the effect holding each. `reissue_yields` pairs an `unknown` holder
  an operator chose to reissue with the effect a live run declares with
  `reissue_of` naming it. `claimed_against` is every declared effect whose
  key a holder that does not yield to it claims. `eligible`, `refusable`,
  `budget_contenders` and the `superseded` arm of `effect_status` read it in
  place of `claims`, and the admission recheck drops yielding holders from
  `key_holders` (DD13, H9). A `failed` holder yields the same way to the
  effect declared with `reissue_of` naming it, with no decision (DD24, K5.3).
- **Sweep.** `resumable_effects` is the former `stuck_effects`, and the
  sweep reads it. `stuck_effects` is the operators' view: it adds every
  `unknown` effect with its case, issue, error and decision.

### D24. The deployed set, and effects routed by code version (done)

- **`deployed_manifests` and `deployed_sets`.** Two insert-only tables.
  `deployed_manifests` holds each manifest ever deployed, keyed by its hash
  (`manifest_hash`, which covers `code_version` and `build`).
  `deployed_sets` holds one row per change of the set, the hashes deployed
  from then on. The views `deployed_set` (the newest row) and `deployed` (its
  manifests) are what a runtime loads at start and what `rollout` checks a
  build against. `mz-workflows deploy` adds to the set, `deploy --replace`
  sets it, and `retire` removes one version. Nothing is updated in place.
- **Maintenance.** `stale_deployed_sets` is every set row but the newest, and
  `stale_deployed_manifests` every manifest the newest set does not name.
  Maintenance deletes those older than the retention, like every other row
  that leaves.
- **`version_uses`.** What still names a code version: a rollout (live or
  canary), an open case assigned to it, an effect whose newest outbox state
  is `admitted` or `attempting` and that recorded it, and an open call.
  `retire` refuses a version this view lists, unless forced.
- **`code_version` on `eligible`.** `versions` carries the code version of the
  newest run that declares each version of an effect, and `admissible`,
  `refusable` and `eligible` pass it on. The runtime leases a worker of that
  version before it reserves the effect, and writes the leased worker's
  version on the effect's first `attempting` row. Every later attempt reads
  it back from the outbox, so an effect is executed by the code that declared
  it, across restarts and whatever other versions declare the action.
  `open_calls` carries `requests.code_version` the same way for observations.
- **Declarations the engine reads must agree.** `EngineSchema.from_manifests`
  refuses a set whose manifests disagree on an action's budgets,
  `on_conflict`, `settle_ms`, `undo`, `update` or `detail`: the views are
  generated from one declaration per action. What only a worker reads may
  differ between versions.
- **Recovery.** A runtime at start releases an `admitted` reservation another
  runtime left, in that owner's name, and `eligible` offers the effect again.
  It resumes `attempting` effects in the background, beside admission.

### D25. Narrow reads, published and paged events, and the engine format (done)

- **Narrow invoker reads.** The invoker reads a case's previous run from
  `newest_runs`, its timers from `timer_seals`, and `seal_state` only at the
  scopes that enclose the run's peeks, through `seal_state_scope`. It reads
  the held state of a pending run only when that run peeked. `_record`
  looks up the declarations it needs by ref. What it reads at those scopes
  and keys is unchanged, so no rule changes (`formal/MODEL.md`, K1).
- **Events are published.** Events leave `facts` for two tables.
  `event_inbox` holds what senders write, each event identified by
  `(producer, seq)`. `event_positions` is written by the runtime alone: each
  event's position in its stream and the time it was published. The view
  `unpublished_events` feeds the runtime's `EventPublisher`, which assigns the
  next positions of a stream in one `INSERT ... SELECT`. Materialize runs it
  atomically, so several runtimes never give two events one position.
  A stream is read as its `event_count:` key and its `event_page:` keys, each
  page 32 events in position order, and a page's `since` is its first
  publication. A new event changes the count and the last page alone, where
  the `events:` key it replaces re-aggregated the whole stream and each
  `events_since:` key a run read re-sliced it. Before, a sender stamped an event with its
  own read of the clock and the view ordered by that stamp. Two senders could
  commit out of stamp order, so a stream could gain an event before one a body
  had already read, and events with one stamp had no order. An event stamped
  before a deadline could also arrive after a body saw the race time out
  (`formal/MODEL.md`, DD42).
- **Maintenance.** The retention and archive arms delete both tables' rows of
  a case where they deleted its event facts.
- **Engine format.** `engine_format` records the format of the tables,
  written by the first deploy. Deploy, `deployed` (which the runtime,
  maintenance and retire read) and export refuse an engine in another format.
  An engine with a deployed set and no format row is format 1. Events moving
  out of `facts` is format 2.

### D26. Objects and their maintenance (done)

- **Tables.** `objects (oid, body, at)` holds immutable values by content ID:
  the pieces of a `History`, written once with the run that first reports
  them. `object_edges (parent, child)` holds each object's references, and
  `object_roots (owner, oid)` the objects a run or a request references
  directly. Before, a growing list was written inline into every run's
  output, every scope's output and every request that carried it, so a
  conversation of n messages stored O(n²) bytes.
- **Reads.** An `object:<oid>` key reads `objects`. Its value never changes,
  so a worker reads it without recording a read.
- **Maintenance.** `kept_object_owners` is every run, archived run, seal's run
  and request. Maintenance deletes the roots of owners no longer kept, then
  every object in `stale_objects`, the recursive view of objects no kept root
  reaches, with its edges (`formal/MODEL.md`, M4 and DD44).
- **Engine format.** Objects are format 3.

### D27. Fold records (done)

- **Table.** `run_folds (run_id, fold, oid)` names the root of a `History` of
  the transition records of each `ctx.fold` a run reached. The runtime sends
  the case's newest run's with the next invocation, with the objects of those
  histories in the snapshot, and the worker reuses a record whose reads still
  hold in place of its transition (`formal/MODEL.md`, DD43). The records are
  rooted under the run in `object_roots`.
- **Maintenance.** A run's `run_folds` rows go when the run is no longer kept.
- **Engine format.** Fold records are format 4.
