# mz-agents: Durable, Reactive Workflows as Transactions over Incrementally Maintained Views

## Abstract

Long-running business processes, and the agentic workflows built on language models, share a shape: they read data that keeps changing, wait for people, timers and external services, and perform side effects that cannot be undone. Durable-execution systems make such processes survive failures by replaying an event history, which forces control-flow determinism onto application code and makes reacting to changed inputs a separate mechanism. This paper presents mz-agents, a workflow engine with a different foundation. A workflow is one body, and a run of the body is a transaction: it reads a snapshot, the engine records the read set with the values seen, and the run declares what the case needs (calls, questions for people, timers, child cases, external effects). Validation follows optimistic concurrency control with one change: it never stops. A run whose recorded reads no longer match the current state is re-executed, and its declarations replace the old ones. Three mechanisms bound what re-execution may change. A *seal* fixes a scope once a strictly later recheck finds its run still valid: the case when the body returns, a step when it returns, a loop iteration when it ends, the first of several waits when one resolves. An *ownership* rule decides what an omission means: a run that completes withdraws what it omits, and a run that suspends or fails holds it. A *gate* commits each external effect once under its business key, and an effect that no owner declares any longer is compensated by its declared undo. The engine is a set of SQL views over insert-only tables, maintained incrementally by Materialize. The runtime holds no decision logic. It subscribes to four views and moves rows between the database and stateless HTTP endpoints that host user code. We describe the kernel, the programming model, the engine SQL, the runtime, the guarantees and their assumptions, and measured costs.

## 1 Introduction

Consider a support workflow that handles order exceptions. A ticket arrives. The workflow classifies it with a model, checks the carrier, decides on a remedy, asks a person to approve a large refund, issues the refund through a payment provider, and emails the customer. Between the first read and the last email, hours may pass. In those hours the order may be charged back, the refund policy may change, the reviewer may answer or not, and the process serving the code may be redeployed or crash. Three requirements follow.

1. **Durability.** The process must survive restarts without losing progress and without repeating a refund.
2. **Reactivity.** A decision made on stale facts should be revisited when the facts change, before it is acted on and, where it still matters, after.
3. **Effects done once.** External writes are not transactional with the engine's state. Each must happen at most once per intended write, and the engine must know whether it happened.

Durable-execution systems such as Temporal [6] and Azure Durable Functions [7, 8] satisfy the first requirement by recording a history of commands and results and replaying code against it after a failure. The code must then issue the same commands in the same order given the same history prefix. That is control-flow determinism, and it is why changing workflow code mid-flight needs a versioning API and why reacting to the world after a step completed is a separate mechanism (signals, queries, updates) rather than the default.

mz-agents rests on a different mechanism. A run of a workflow body is a transaction. It reads a snapshot taken at a logical time, the engine records every key it read together with the value seen, and the run declares what the case needs. The engine validates the recorded read set the way optimistic concurrency control [1] does, with one change: validation never stops. When a read no longer holds, the run is not aborted. It is re-executed, and its declarations replace the old ones.

Unbounded re-execution is not what an author expects. A model's chosen remedy should not be re-decided because the refund it chose changed the refund total, and a reviewer's approval should not be re-requested because an unrelated field moved. So the engine has a second notion besides validity: a *seal*. A step that returns, a loop iteration that ends, and a case whose body returns are sealed once a later recheck finds their run still valid. A sealed scope's reads stop counting, and its result is a fact. Reactivity is live until a scope seals and fixed after.

Withdrawal and compensation follow from one ownership rule. A run that completes declares everything the case still needs, so what it omits is withdrawn: a declaration not yet committed is dropped for free, and a committed effect is handed to its declared undo. A run that suspends or fails is still deciding, so what it omits is held: kept, but not allowed to commit, ask a person, seal, or be undone. External effects commit through a gate, under a lock on their business key, after a settle window and whatever checks and budgets the action declares.

The second idea is where this logic lives. Every decision the engine makes, including which cases are due to run, which runs have been invalidated, which scopes may seal, which effects may commit and why the others are held, and which effects are orphaned, is a SQL view over a handful of insert-only tables, maintained incrementally by Materialize [5], a streaming database built on Differential Dataflow [3, 4]. The runtime decides nothing. Waiting for a timer, a person, a tool refresh or a budget window is a temporal filter in a view, not a scheduler.

This paper makes the following contributions.

- An execution model for durable, reactive workflows as transactions over recorded read sets with continuous validation, bounded by validated seals at case, step, iteration and choice grain (Section 3).
- An ownership rule under which withdrawal, holding and compensation are one decision, so the engine never reverses work a completed run still declares and never commits work a suspended run might drop (Section 3.6).
- A commit gate for external writes, keyed by business key, that composes settle windows, conflict detection, circuit breakers, budgets and holds as conjuncts of one view, with a reserve-then-recheck admission under an owner token (Section 3.7).
- A programming model in which a workflow is one ordinary async function that reads through a context object and declares effects, with no determinism rules beyond "be a function of what you read" (Section 4).
- A system design in which the engine is incrementally maintained SQL and the runtime is a thin, restartable row mover, with an endpoint protocol under which user code is a pure function of its request (Section 5).
- A statement of what the system guarantees, under which assumptions, and what it measurably costs (Sections 6 and 7).

## 2 Background

**Optimistic concurrency control.** Kung and Robinson [1] run a transaction in three phases: read, validate, write. The transaction records what it read. At commit, the validator checks that no committed transaction has written anything in the read set since the read phase. On conflict the transaction is aborted and restarted. The scheme needs a critical section around validation and write so that no conflicting commit slips between them.

**Incremental view maintenance and Materialize.** A materialized view is kept consistent with its base relations by propagating changes rather than recomputing [9]. Materialize [5] maintains views expressed in SQL over continuously changing inputs, on Timely and Differential Dataflow [3, 4]. Three features of Materialize matter here. Every query and subscription is answered at a logical timestamp, and reads are strictly serializable with respect to writes [10, 11]. `mz_now()` is the logical time of the query, and a predicate on `mz_now()` is a *temporal filter*: a view with `WHERE mz_now() >= fire_at` gains a row at `fire_at` with no process involved, and the change propagates to every downstream view and subscriber. `SUBSCRIBE` streams a view's changes with progress messages, so a client can hold an exact copy of a view as of a closed timestamp. Materialize also supports `WITH MUTUALLY RECURSIVE` views, which the engine uses for case existence, ancestry, settledness and reachability.

**Sagas.** A saga [2] is a long-lived transaction broken into sub-transactions, each with a compensating transaction. If a later sub-transaction fails, the committed ones are compensated in reverse. Compensation is semantic, and the application writes it.

**Durable execution by replay.** A workflow is a deterministic function of an event history. Each command and each result is appended to the history, and on recovery the code runs again with each command matched to the next history event [6, 7, 8].

## 3 Execution model

The kernel has six primitives: keys, cells and runs, requests, effects, ownership, and seals. Eight rules, K1 to K8, govern them. This section introduces each primitive with the rules that use it.

### 3.1 Cells, cases and runs

A **workflow** has one body. A **case** is one instance of a workflow, identified by a case ID, and the pair (workflow, case ID) is a **cell**, the unit the engine schedules. Nothing in the engine is finer than a cell. Cases come from four places: a row of a declared case relation, a `start` written by application code, a child declaration of a parent case, and the engine itself, which derives handler and undo cases from effects (Section 3.8).

A **run** is one execution of the body for one case. Runs are numbered per cell. A run ends in one of three statuses:

| Status | Meaning |
|---|---|
| `done` | The body returned. A done run either asks to end the case or, under `ctx.keep_open`, stays reactive. |
| `pending` | The body reached an `await` whose key is absent. It is waiting, and it records the keys it waits on. |
| `failed` | User code raised. |

The **latest run** of a cell is the live transaction for that case. Older runs matter only through ownership (Section 3.6) and are deleted by maintenance once nothing reads them.

### 3.2 A run is a transaction over a snapshot

The runtime decides that a case is due (Section 3.3). It opens a read transaction in Materialize, takes `read_at = mz_now()`, and sends the body a **snapshot**: a map from keys to values, all read at `read_at`. The body runs from the top. Every `ctx.read` and every `await` looks one key up in the map. A key the snapshot does not hold ends the round with a `needs` response. The runtime fetches the key at the same `read_at` and runs the body again from the top. After the last round the runtime records the run, in a second transaction, as one `runs` row and one `intents` row per thing the run read or declared.

**K1 Record.** A run is recorded after its read, with the exact values it read. A run recorded after one of those values changed is recorded invalid.

Three properties make this a transaction in the database sense.

**The read set is recorded with the values seen.** The endpoint reports *which* keys the body read, never what it saw. The runtime fills in the values from the snapshot it sent, so the recorded value is byte-identical to what the engine's `current` view held at `read_at`. An absent key is recorded as a read with SQL `NULL`. Absence is a value: a model answer that has not arrived is a read of an absent key, and so is a timer that has not fired.

**The run is a function of its read set.** Not of an event history and not of a previous run. The inputs are stated exactly: the snapshot, `read_at` (exposed as `ctx.now`), the deadlines the case has sealed (Section 3.5), the model aliases in force, and the code. The SDK takes the wall clock, I/O and randomness away from user code.

**What the run declares is its write set.** Intents hold its effects, the children it starts and the scopes that ended in it. Requests it needs answered, of a model, a tool or a person, go into a ledger. Under the ownership rule, the declarations of a completed run are the complete statement of what the case needs.

The protocol between the runtime and the endpoint states four principles that follow from this. The endpoint is a pure function of its request, so retrying an invocation is always safe. The runtime owns every value. The runtime owns time. The endpoint owns identity: call fingerprints, effect IDs and scope names are hashes of content only user code can see in full, and the runtime recomputes each from the request and rejects a mismatch.

### 3.3 Validation never stops

OCC validates once. The engine keeps the check and drops the "once".

**K2 Validate.** A run is valid while every read it made outside a sealed scope matches the key's current value.

`rollback` is a view. For every live read it compares the recorded value with the key's current value. A run with any mismatch is rolled back. `due` lists every case whose latest run is rolled back, with the first changed key as its reason, and every case of a declared workflow that has never run. The runtime runs each. The new run reads a fresh snapshot and declares afresh. A chargeback appears on the order, the key `row:payments.payment_state/o-3/open_chargeback` flips from `false` to `true`, the latest run of the ticket is rolled back, and the next run reads the chargeback.

Three consequences follow, and the engine depends on each.

**A late record is harmless.** Materialize does not let one transaction read and then write, so a run is recorded after its read transaction closes. If an input changed in between, the recorded run is born rolled back and the case is due again. OCC needs a critical section between validation and write. Here validation is a view over the recorded reads, so there is no window to close. The one place this argument does not reach is a seal, because a seal is what stops validation. Seals therefore take their own recheck (Section 3.5).

**Waiting is reading.** A body that reaches `await ctx.model(...)` and finds no answer does not enter a special state. It records a read of `result:<fingerprint>` as absent, and the run is recorded `pending`. The run is valid. It is waiting for exactly one invalidation: that key going from absent to present. When the runtime writes the answer, the recorded read no longer matches, the run is rolled back, and the body re-executes with the answer in its snapshot.

**A failed run keeps its reads as the trigger to retry.** Its reads count, its declarations are held (Section 3.6). A ticket whose body raises because its order row is missing re-runs when the row appears.

### 3.4 Everything a body waits for is a read

**Keys** are the first primitive. Every key has a writer, and the writer's behavior is the policy for when a recorded observation is replaced by a newer one.

| The body waits for | Key | Who writes it | When it changes |
|---|---|---|---|
| a row | `row:<relation>/<id>/<field>` | the source system | whenever the row changes |
| the case input | `input:<wf>/<case>` | the case's source | never while the case exists |
| a model | `result:<fp>` | the runtime, once | never: a different prompt is a different key |
| a tool | `result:<fp>` | the runtime, once or on `fresh_for` expiry | on expiry, when the new answer differs |
| a person | `result:<fp>` | the reviewer | each time an approver answers |
| a timer | `after:<wf>/<case>/<name>` | the clock | once, at its sealed deadline |
| a deadline race | `race:<wf>/<case>/<name>` | the raced key, or the clock | once: the answer if it came first, else `timed_out` |
| its own effect | `outcome:<effect_id>` | the gate | at a final state, and again if compensated |
| a child | `result:case:<wf>/<case>` | the child's case seal, or its failed run | once sealed, until a retained child's result expires |
| a sealed step or choice | `sealed:<wf>/<case>/<scope>` | the Sealer | once, or `voided` by an automatic undo |
| a loop's progress | `checkpoint:<wf>/<case>/<loop>` | the Sealer | as each iteration seals |
| events | `events:<wf>/<case>/<name>` | application code | on each send |
| events not yet consumed | `events_since:<wf>/<case>/<name>/<n>` | application code | on each send |
| its code version | `version:<wf>/<case>` | a rollout | when the case is moved |
| what it may undo | `undoable:<wf>/<case>` | the gate | as its undoable effects confirm or compensate |

Everything the SDK offers falls out of this table, the seals and the gate.

**Model and tool calls** are reads of `result:<fp>`, where the fingerprint hashes the full request (model alias and version, messages, output schema, parameters, salt, or tool name, version and arguments) and the case. An unanswered call is also a request: the runtime sees it in the `open_calls` view, or answers it inside the invocation that asked (Section 5.5), and writes the answer to `results`. An answered call is a plain read, so memoization is what a keyed read is. A call made with `key=` is identified by that key instead, and its answer carries the request's digest, so a changed request under the same key raises `StepInputChangedError`. An error result expires after `RuntimeConfig.error_retry` (default 5 minutes), so a failed call reopens.

**`fresh_for`** is the one place a recorded observation expires on purpose. Without it, a tool answer is the case's memory of what it observed. With it, `open_calls` reopens the call once `expires_at` passes and a live run still reads it. A new answer equal to the old changes nothing, so nothing re-runs.

**Approvals** are a request posted to a queue and a read of the answer. The request is cheap to withdraw: it leaves the `approvals` view the moment its run is rolled back or its case is held, so it needs no settle window and no lock. The identity hashes the *material* fields of what the reviewer sees. A re-run that rewords the request keeps an answer already given. A re-run that changes the amount opens a new request with none.

**Timers** are reads whose writer is the clock. An `after:` key is a temporal filter: present once `mz_now()` reaches `fire_at`. The deadline is a seal (Section 3.5), so a re-run cannot push it back. A race key reads the raced key with a deadline: the answer if its `since` precedes `fire_at`, else `{"timed_out": true}`. The body reads only the race key, so a late answer never replaces a timeout. Only keys with a `since` can win a race: results, outcomes, child results, seals and events. `ctx.until` is therefore not a race but a read of the row plus a named timer, and it is level-triggered: a later run returns the row as soon as the predicate holds, even after an earlier run returned `None` at the deadline.

**Children** are declared cells. A child case exists while some live case declares it, and is read through `result:case:`. It is shared: every parent that declares the same (workflow, key) waits on one case, and awaiting raises `ChildInputMismatchError` when the child ran on another parent's input. A child declared with `retain=` gets a case seal with `expires_at`, after which its result is absent and the next declarer runs it afresh.

**The input** is a key too. Every live case has an `input:` key, JSON null when it was given none, and a run that finds it absent ends `pending` having declared nothing. A body never runs on an input it cannot see.

### 3.5 Seals

A seal is the second kind of fact the engine knows, beside a read value: a scope whose run is accepted. The `seals` table holds one row per transition, per (workflow, case, scope).

**K7 Seal.** A scope is sealed by a strictly later recheck that its run is still valid and its case is settled. The case seal is permanent and ignores retraction of the case's source. A step, iteration or choice seal owns its declarations while a live owner reaches it. A deadline seals when it is first recorded.

| Scope | Sealed when | What it fixes |
|---|---|---|
| `''` (the case) | the body returned and asked to end the case | the case's output and input. Reads stop counting, nothing re-runs, and the case exists whatever its sources say |
| `step:<fn>:<key or args hash>` | the step returned | its output and the input its identity was checked against |
| `each:<name>:<i>`, `loop:<name>:<i>` | the iteration ended, after the iteration before it sealed | the state it left, and the loop's checkpoint |
| `first:<name>` | one of several waits resolved | the winning index and value |
| `timer:<read key>` | a run first recorded the timed read | the deadline |

**The case seal** is a transition with the same shape as effect admission (Section 3.7). The `sealable` view lists the latest done run of a settled, unfinished case that asked to end it and is not rolled back. The Sealer writes a `reserved` row, which takes the case out of `sealing`, then reads `sealable` in a strictly later transaction. If the run is still there, it writes `sealed` with the run's output and the case's input, else `released`, and the case runs on. A change committed before the recheck rolls the run back and the seal never happens. A change committed after the recheck is a change after the end of the case, which is what ending means. A `sealed` row is final: no later row of any runtime reopens the case.

**Scope seals** cover the parts of a body that should be fixed before the case ends. A step, an iteration and a `ctx.first` choice run inline, in their case's own runs, as a *scope*: each intent carries the scope it was made in, and a run records each scope that ended in it as an intent of kind `scope` with its output and identity input. `sealable` lists such a scope once every read made in it, and in the scopes under it, still matches `current`. The Sealer rechecks and writes `sealed` without a reservation. A reservation would not shorten the window between the recheck and the seal, and two runtimes that seal one scope write the same output and input. The iterations after a sealed one that the same run ended, and that the same recheck finds sealable, are sealed in the same write.

Once a scope is sealed, its reads leave `live_intents`, so `rollback`, timers, races, `open_calls` and `approvals` ignore them. A later run of the body that reaches the step reads its `sealed:` key and gets the same result without running it, whatever the step's reads now say. That is what "fixed once it returns" means.

**Loop checkpoints.** A run of `ctx.loop` or `ctx.each` reads one key per loop, `checkpoint:<wf>/<case>/<loop>`: the newest sealed iteration's index, output and input. It starts after that iteration with the state it left, and reads only the events its sealed iterations have not consumed (`events_since:`). The rows a run writes stay constant as the loop grows. The seal of the next iteration moves the checkpoint and, in the same timestamp, takes the read out of `live_intents`, so a seal never rolls back the run that read the checkpoint.

**Deadlines.** The invoker writes `timer:<key>` seals with `fire_at` when a run first records a timed read, and passes every timer seal of the case to the endpoint on every later run. A named sleep, an approval timeout or a `keep_open` window is therefore fixed by the first run that reached it, even across runs that never reached it. `sleep_until` and `keep_open(until=)` take their deadline from data, so a run that records a different one seals it again.

**`ctx.keep_open`** is a done run with a timer read. The body returns, the run is done and withdraws what it omits, but it does not ask to end the case, so its reads stay live. When the timer fires the run is rolled back, the body runs once more, and that run asks to end the case.

### 3.6 Ownership

Validation says when a run is stale. Ownership says what its declarations mean.

**K3 Own.** A cell owns what its latest completed run declared, plus what later runs declare or hold. A completed run withdraws what it omits. Any other run holds it.

The `owning_runs` view implements K3 directly: a case's newest run, and while that one is not done, every run since its newest done run, that one included. Every one of them but a newest run that did not fail is marked `held`. `declarations` is the effects and children those runs declare outside sealed scopes, plus, through the recursive `reached` view, the effects and children declared inside the sealed scopes the case still reaches: a scope whose `sealed:` key an owning run read, a scope under a reached scope, an iteration whose loop's checkpoint an owning run read, and the iteration before a reached iteration. A declaration only held runs make is held.

Three cases show why the split by run status is the right one.

- A chargeback arrives while the body waits on the refund's outcome. The next run reads the flag and returns `"chargeback"`. That run is done, so its omission of the refund is a withdrawal: the refund, if still in its settle window, is never admitted, and if committed, is undone.
- A chargeback flag flips while the body waits on a person. The next run is pending at the approval again, or fails on a missing row. A pending or failed run has not decided, so whatever it omits is held: the effects earlier runs declared stay owned and do not commit, and nothing is undone.
- A parent re-decides while its child runs. Until the parent's next run is done or pending and declares the child again, the child is held.

**K4 Hold.** A held declaration, and any cell whose producer is not settled, may run but may not commit: no admission, no request to a person, no seal, and no undo.

`unsettled` is the recursive view behind K4. Root cases and case-sealed cases are settled, and a child is settled by a declaration that is not held, of a run that is not rolled back, of a settled case. The gate, the approval queue and `sealable` each exclude unsettled cases, and `held_effects` excludes effects every owner of which holds them.

**Voiding.** A step seal owns what it declared only while a live owner reaches it. A step no completed run reaches is unreached: its result stays, and its effects are orphans (Section 3.8). When an automatic undo compensates an effect declared inside a sealed scope, the scope is *voided*: its `sealed:` key says `voided`, it is never reached again, and a run that reaches the step again runs it afresh under its next generation (`step:<fn>~1:...`). An undo the body requested with `ctx.undo()` voids nothing, so a saga that undoes a step's booking does not book it again.

**Cancellation.** A `cancel` fact removes a case from `cases` for good, sealed or not. Its declarations stop owning, its children exist only through other parents or their own seal, and every effect only it owned becomes an orphan. Deleting a sealed case's source row cancels nothing: the case seal is a root.

### 3.7 External writes commit through a gate

An **effect** is a declared write to a system the engine does not control. It cannot be rolled back, so it is the one declaration that needs a real commit. The commit is admission at the gate, and every conjunct of the gate is a view.

**Identity.** An effect's ID is the hash of its action, business key, arguments and issue number. Identity JSON leaves out arguments equal to their declared default, so adding a defaulted field changes no ID. An effect is not scoped to a case. Two tickets for one order that both decide on a $40 refund declare the same effect, and it commits once. The effect ID is also the idempotency key handed to the action body.

**Versions, conflicts and claims.** Each distinct (effect ID, action, key, args) declared by a valid run is a *version* of its (action, key). Several emitters of one version share it. Two versions of one key are a *conflict*. Under the default `on_conflict="hold"` neither commits until an operator chooses one with `Client.resolve_conflict`. Under `on_conflict="first"` the version whose settle window ends first runs. A version that never got its key because another holds it is `superseded`, unless the holder is being compensated, in which case it waits for the key. Write-write conflict on an external key is never resolved by last-writer-wins. The key is a lock, held by whichever effect committed or is trying to, as recorded in the outbox.

**Admission.** A wanted effect may commit when all of the following hold.

| Conjunct | View | Meaning |
|---|---|---|
| Declared continuously for the action's settle window | `ready_at` in `versions` | A write commits only after it has survived validation for a while |
| The only version of its key, or the chosen one | `candidates` | No last-writer-wins |
| Not held by a re-deciding owner | `held_effects` | K4 |
| Not paused | `blocked_commits` | An operator can stop a class of writes |
| Cleared by `hold_while` | `blocked_commits` | A circuit breaker that fails closed |
| Under budget | `blocked_commits`, `over_budget` | Rate and value limits per action, as temporal filters that drain on their own |
| The key is unclaimed | `claims` | The lock is free |

The settle window is a stabilization delay. Inputs arrive asynchronously (CDC lag, a model answer, a reviewer), and a decision made at `read_at` may be about to be invalidated by an input in flight. The write commits only after it has been declared, under continuous validation, for the whole window, with `ready_at` carried forward across re-runs that declare the same effect. It is a heuristic, not a guarantee. An input that arrives after commit still rolls the run back, and the consequence of that is compensation.

**K5 Gate.** Reserve with an owner token, then recheck in a strictly later transaction: the effect is still admissible, and no other effect and no other runtime's reservation holds its key. The attempt window is measured from the first durable `attempting` row. The outcome, with the result, is a key.

The runtime writes an `admitted` row to the outbox, stamped with its `owner`, which claims the key so `eligible` stops offering the effect. It then reads `admissible` and `key_holders` in a later transaction. If the effect is no longer admissible, or any other effect or runtime appears for its key, it writes `released`, which ends only its own reservation, and nothing runs. Of two runtimes that reserve one key, the later to commit sees the other's reservation, so at most one goes on. Otherwise it calls the action. The point of no return is between the recheck and the `/act` request.

**The outbox is the commit record.** Each effect moves through these states, every transition an insert:

```
            recheck fails
  admitted ───────────────▶ released
     │
     │ recheck passes
     ▼
  attempting ──▶ (retry) ──▶ attempting
     │
     ├── ok ──────────────────────────────▶ confirmed ──▶ compensated   (its undo confirmed)
     ├── permanent, or retries exhausted ─▶ failed
     └── unknown and not retryable ───────▶ unknown   (to an operator)
```

The first `attempting` row of an effect opens its idempotency window. Every later attempt, including one made by a restarted runtime, is sent only while the action's `ttl`, measured from that row, is open, and the attempt count is the number of such rows. Nothing about the window lives in a process. An effect whose window closes before an outcome is known is `unknown`, because a further send could execute it a second time at a target that has forgotten the key.

A `confirmed` row carries the action body's result, and `outcome:<effect_id>` carries state, result and error. `await ctx.act(...)` returns the result, so the reference a booking returns is a value the body reads. A `failed` effect keeps its claim, so nothing retries it under a fresh key by accident, until a run declares it again with `reissue=`, which increments its issue and gives it a new idempotency key.

**The unit of commit is the effect, not the run.** A run that declares a refund and an email has not declared an atomic write set. The email can commit while the refund waits on a budget, and a withdrawal between the two leaves one committed and one withdrawn. External systems offer no two-phase commit across a payment provider and a mail server, and the model says so.

### 3.8 Compensation

**K6 Compensate.** A committed effect with no owner anywhere is an orphan. With a declared undo it gets a derived compensation cell. Without one it goes to the workflow's revisit handler or the operator. A compensation names what it compensates. When it confirms, the original becomes `compensated`, its claim is released, and any scope seal that owned it is voided.

`orphaned`, computed inside the recursion of `cases`, is every effect admitted, attempting or confirmed that no declaration of any live case names, held declarations included. An effect that compensates another, and a retired effect (Section 5.8), is never an orphan. Because effects are shared across cases, one case dropping an effect another still declares withdraws nothing.

A confirmed orphan whose action declares `undo=` is a case of the derived workflow `undo:<action>`, keyed by the effect ID, with input `{effect_id, args, result}`. Its body declares the undo action with `compensates=<effect_id>` and arguments `undo_args(args, result)`, and the undo passes the gate like any effect. The undo case exists only while its target is an orphan, so if a case owns the target again before the undo is admitted, the case vanishes and the undo is withdrawn. Orphans one case declared are undone newest confirmed first: an orphan waits while a related orphan with an undo is in flight or confirmed later and not yet compensated. When the undo confirms, the runtime writes the original's `compensated` row in the same transaction.

An orphan whose action declares no undo goes to the workflow's `@wf.revisit` handler, a derived `revisit:<wf>` case whose input lists the orphans. The handler is a full body with its own reads and effects, and it decides what "unwanted" means. Without a handler, the orphan stays in the `orphans` view for an operator.

`ctx.undo()` is the explicit form, for sagas. It reads `undoable:<wf>/<case>`, the confirmed effects with a declared undo that the case owns, those of the scopes it reaches included, newest confirmed first, and declares each undo in turn. A compensated effect, awaited again, raises `EffectUndoneError`, a subclass of `EffectFailedError` that carries the original result. A saga whose `except EffectFailedError` calls `ctx.undo()` therefore reaches it again on every later run and finds nothing left. Passing the error as `reissue=` performs the effect again under a new issue.

A compensating effect that ends `failed` or `unknown` leaves the original `confirmed` with its claim, and appears in `stuck_compensations`. Nothing retries it in a loop.

### 3.9 Time

**K8 Time.** Every timestamp a view compares comes from Materialize's logical clock.

Runs, results, outbox rows, seals and facts are stamped with `mz_now()` read in the writing transaction or just before it. Settle windows, timers, budget windows, `fresh_for` expiry, error-result expiry and retained-child expiry are temporal filters over those stamps. Maintenance reads one logical time before each pass and measures retention, expiry and `archived_at` against it, because Materialize rejects `mz_now()` in write statements. No view or maintenance statement compares a process clock with a logical one.

### 3.10 The model in five sentences

A run of a workflow body is a transaction: it reads a snapshot, the engine records what it read, and it declares what the case needs. The engine validates the read set until a seal ends it, and re-executes the body when a read fails. A step, an iteration, a choice and the case itself are sealed once a later recheck finds their run valid, and a sealed scope's result is fixed. A completed run withdraws what it omits and a suspended or failed run holds it, so nothing is reversed while the case is still deciding. Effects commit through a gate once under their business key, and a committed effect no owner declares any longer is undone by its declared undo.

## 4 Programming model

The SDK is a Python library. Everything in it is declarative until a body runs: declaring views, workflows, actions and tools runs no user code. An `Endpoint` collects the declarations into a manifest and serves them over HTTP.

### 4.1 Declarations

```python
tickets  = view("support.open_tickets",  key="case_id",  row=Ticket)   # rows start cases
orders   = view("support.orders",        key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
policy   = view("support.refund_policy", key=None,       row=Policy)

wf = Workflow("order_exception", cases=tickets)
fraud_review = Workflow("fraud_review")                                # cases come only from parents
```

A **view** binds a relation for point reads by key, with a pydantic model as its row. Only the model's fields can be read, and each field read is one key, so a change to an unread column of the row does not re-run anything. Views are declared once at module level and registered on the endpoint.

A **tool** is an external read. Its body runs only when the case has no recorded answer for the call. Tools must be safe to repeat.

```python
@tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=await carrier.status(tracking_no))
```

An **action** is a side effect. The decorator names the business key fields, the settle window, the idempotency class, the retry policy, failures that are permanent, an optional budget and conflict policy, and the action that undoes it. `changes=` names the view fields the action changes. It predicts nothing: it is metadata for a lint that fails a body that reads such a field outside a step while declaring an effect that changes it.

```python
@action("payments.reverse", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=24)))
async def reverse(args: Refund, idempotency_key: str) -> None:
    await provider.reverse(args.order_id, args.amount_cents, idempotency_key=idempotency_key)

@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        idempotency=Idempotent(ttl=timedelta(hours=24)), retry=Retry(max_attempts=5),
        undo=reverse, changes=[Changes(payments, "order_id", "refunded_cents")])
async def refund(args: Refund, idempotency_key: str) -> RefundReceipt:
    return await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)

@action("email.send", key=("case_id", "purpose"), settle=timedelta(seconds=1), idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    await mail.send(args.customer_id, args.body)
```

The body classifies its own failures by raising `RetryableError`, `PermanentError` or `OutcomeUnknownError`, or a type listed in `permanent=`. Any other exception is classified by the idempotency class: retryable for `Idempotent`, unknown for `NotIdempotent`. The return value is recorded with the confirmed effect.

### 4.2 The running example

```python
@wf.step
async def triage(ctx: Ctx, ticket: Ticket) -> Evidence:
    order = ctx.get(orders, ticket.order_id)
    intent, tracking = await ctx.all(          # one round: the model and the carrier in parallel
        ctx.model(classify_prompt(ticket), output=Intent),
        ctx.tool(track, order.tracking_no, fresh_for=timedelta(minutes=10)) if order.tracking_no else None,
    )
    return Evidence(order_id=ticket.order_id, customer_id=ticket.customer_id, total_cents=order.total_cents,
                    intent=intent, tracking=tracking.status if tracking else None)


@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    rules = ctx.get(policy)
    remedy = guard(await ctx.model(decide_prompt(ev.intent, ev.tracking), output=Remedy), ev)
    if remedy.kind == "refund" and remedy.amount_cents > rules.fraud_review_over_cents:
        verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                                  output=FraudVerdict, timeout=timedelta(hours=1), retain=timedelta(days=30))
        if verdict.risk != "low":
            return Remedy(kind="escalate", rationale=f"fraud review: {verdict.risk}")
    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            return Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")
    return remedy


@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    ctx.keep_open(timedelta(days=120))         # stay reactive to chargebacks, then seal
    if ctx.get(payments, ticket.order_id, fields=("open_chargeback",)).open_chargeback:
        ctx.act(send_email, Email(case_id=ctx.key, purpose="chargeback", customer_id=ticket.customer_id,
                                  body=CHARGEBACK_NOTICE))
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    ev = await ctx.step(triage, ticket)
    remedy = await ctx.step(choose, ev)
    if remedy.kind == "refund":
        try:
            await ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
        except EffectUndoneError:
            return Remedy(kind="reply_only", rationale="the refund was reversed after a chargeback")
        except EffectFailedError as e:
            remedy = Remedy(kind="escalate", rationale=f"the payment provider refused the refund: {e}")
    body = await ctx.model(f"Write a short reply. remedy={remedy.kind} why={remedy.rationale}")
    await ctx.act(send_email, Email(case_id=ctx.key, purpose="resolution", customer_id=ticket.customer_id,
                                    body=body))
    return remedy
```

Four things to notice. The code is straight-line Python with ordinary control flow. It may branch on anything it read and may change between versions. Nothing says "when the chargeback flag changes, do this": the body read `open_chargeback`, so it re-runs when it changes, and the run that returns `reply_only` omits the refund, which the engine withdraws or undoes. `choose` reads the policy, but once it returns it is sealed, so a later policy change does not re-ask the reviewer about a refund already made. And the body may read `refunded_cents` inside a step, because a sealed step is not re-decided by the refund it chose.

Prompts are memo keys. A model call is replayed only while its prompt is unchanged, so each prompt holds only what the answer should depend on. `decide_prompt` takes the intent and the tracking status, not the whole evidence object.

### 4.3 The context API

| Call | Returns | Reads or declares |
|---|---|---|
| `ctx.read(view, key, fields=)` | a typed row or `None`, at once | one `row:` key per field |
| `ctx.get(view, key, fields=)` | a typed row, suspending until it exists | the same |
| `await ctx.until(view, key, predicate, timeout=)` | the row once the predicate holds, or `None` at the deadline | the row and an `after:` timer |
| `await ctx.model(prompt, output=T, key=)` | `T` | `result:<fp>`, and a request if unanswered |
| `await ctx.tool(tool, *args, fresh_for=, timeout=)` | the tool's result | `result:<fp>`, or a `race:` key with a timeout |
| `await ctx.approval(name, show=, material=, queue=, timeout=)` | a `Decision` | `result:<fp>`, or a `race:` key with a timeout |
| `await ctx.act(action, args, timeout=, reissue=)` | the action's result | `outcome:<id>`, and declares the effect. Unawaited, fire and forget |
| `await ctx.step(fn, *args, key=, timeout=)` | the step's result | `sealed:` once sealed, else the step's own reads |
| `await ctx.child(workflow, key, input, output=T, timeout=, retain=)` | the child's result | `result:case:`, and declares the child |
| `async for it in ctx.each(name, items, init=)` | one iteration per item, with state | `checkpoint:` and the iterations after it |
| `async for it in ctx.loop(name, init=)` | iterations until `it.stop()` | the same |
| `await ctx.first(*waits, name=)` | `(index, value)` of the first to resolve | `sealed:` once sealed |
| `await ctx.all(*waits)` | a tuple | every item, in one round |
| `await ctx.sleep(duration, name=)`, `ctx.sleep_until(when, name=)` | `None` at the deadline | `after:`, with a sealed deadline |
| `await ctx.signal(name, timeout=)` | the first event's payload | `events:`, or a `race:` key with a timeout |
| `ctx.events(name)` | every payload sent under `name`, oldest first | `events:` |
| `await ctx.undo()` | `None` once every undo confirmed | `undoable:`, and declares the undos |
| `ctx.keep_open(duration, until=, name=)` | nothing | an `after:` timer |
| `ctx.now`, `ctx.key`, `ctx.log(msg, **fields)` | `read_at` as a datetime, the case ID, a log row | |

Awaiting a `Pending` is what records its emission and looks its key up. If the key is present, the value is returned. If absent, the round ends `pending`. If unknown to the snapshot, the round ends `needs`. `ctx.all` looks up every item before suspending, so independent reads and calls cost one round together. Suspension and `needs` are `BaseException` subclasses, so `except Exception` in user code cannot swallow them. A `Pending` that is created and never awaited fails the run, except an effect handle, which is fire and forget.

Errors are typed. `EffectFailedError`, `EffectUndoneError(EffectFailedError)`, `EffectUnknownError` and `EffectSupersededError` come from awaited effects. `ChildFailedError`, `ChildInputMismatchError` and `StepInputChangedError` come from identity checks. `ChildTimeoutError`, `ToolTimeoutError`, `SignalTimeoutError` and `EffectTimeoutError` come from deadlines.

### 4.4 A worked trace

The body above, with a $300 refund over a $200 auto limit. `t0` is when the ticket row appears.

1. **Ticket arrives.** `due` shows the case with reason `new case`. The runtime warms the snapshot with the case's `input:` and `version:` keys.
2. **Run 1.** The body reads `open_chargeback` (false), seals the 120 day `keep_open` timer, and enters `triage`, which reads the order and asks the model and the carrier at once. Response: `pending` on two `result:` keys it asked for the first time. The runtime records the run, answers both calls inline, and runs the case again at once.
3. **Run 2.** `triage` returns. Its scope ended in this run. The body enters `choose`, which asks the model for a remedy. Pending on that call, answered inline.
4. **Run 3.** `choose` reaches the approval. Response: `pending` on a `race:` key with `fire_at = t + 4h`, sealed as a timer. The request appears in `approvals`. Meanwhile the Sealer finds `triage`'s reads unchanged and seals it.
5. **Chargeback.** `open_chargeback` turns true, run 3 is rolled back, the request leaves the queue at once, and the case is due with reason `read row:payments.payment_state/o-3/open_chargeback`. Run 4 reads the flag and returns `reply_only` after declaring the notice mail. The run is done, so it withdraws what it omits: `choose` is unreached and no refund was ever declared. The notice passes its settle window and is sent.
6. **The flag clears.** Run 4 is rolled back. Run 5 reaches `triage`, which answers from its seal, and `choose`, which reruns with its model answer recorded and finds the same approval request, whose deadline the timer seal kept. Run 5 is pending, so the notice mail it omits is held, not withdrawn.
7. **Approval.** The reviewer approves. Run 6 gets the decision, `choose` returns, and the body declares the refund and awaits its outcome. Pending. The Sealer seals `choose`.
8. **The gate.** After the settle window the refund is in `eligible`. The runtime reserves, rechecks, writes `attempting`, `POST /act` returns a receipt, and it writes `confirmed` with the result. `outcome:` appears, and run 7 declares the reply mail and returns. Run 7 is done, so the notice mail it omits is an orphan. Its action declares no undo, so it stays in the `orphans` view. The reply mail passes the gate. The case stays reactive under `keep_open`.
9. **A late chargeback.** On day 30 the flag turns true again. The next run returns `reply_only` and omits the refund. The refund is a confirmed orphan whose action declares `undo=reverse`, so an `undo:payments.refund` case declares the reversal, which passes the gate. On confirm, the refund is `compensated` and its claim released.
10. **Day 120.** The `keep_open` timer fires, the body runs once more, returns, and the Sealer reserves, rechecks and seals the case.

### 4.5 Handlers and checks

```python
@shipping.revisit
async def recall(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall_shipment, Recall(order_id=e.args.order_id))

@payout.hold_while
def bank_down(ctx: Ctx, args: Payout) -> bool:
    row = ctx.read(health, "bank", fields=("healthy",))
    return row is None or not row.healthy          # fails closed
```

Each is a workflow the SDK derives and lists in the manifest. `revisit:<wf>` is a full body that receives the orphans whose action declares no undo. `hold:<action>` is a check: its cases are effects, its input is `{effect_id, args}`, its output is a bool, and it may only read. An effect is admissible only while its check returned `false` on current data.

### 4.6 Applications, operators and tests

Application code talks to the engine with SQL, wrapped by `Client`. `client.start(wf, key, input)` returns a `CaseHandle` with `result(timeout=)`, `send(name, payload)`, `cancel()` and `describe()`. `client.approvals(queue)` and `client.respond(request, outcome, approver=)` serve a reviewers' UI. `client.pause`, `client.resume` and `client.resolve_conflict` act on the gate. `client.rollout(wf, to, plan=True)` previews a code change (Section 5.9). Every write is a row that the runtime sees as soon as Materialize ingests it, and none of these calls waits for the workflow to react.

`mz-agents why <workflow> <case>` prints what a case waits on, including the steps, iterations and children under it, the approvals it asks, the effects held at the gate or by a run that waits, the undos running for it, and the timer that ends a `keep_open`.

Three test tools cover three grains. `run_step(fn, *args, rows=, answers=, now=)` runs a step or a whole body in memory through the endpoint's own invoke handler. `check_stable(wf, input, world, answers, apply)` runs a body, lets each declared effect happen in an in-memory world, runs again, and fails naming the first declaration that went away, which is the instability that would make a completed run withdraw its own effect. `Simulation` runs the real engine and runtime against a scratch database on a compressed clock.

## 5 System design

### 5.1 Architecture

```
  source systems ──CDC──▶ ┌──────────────────────────────────────────┐
  (orders, payments, ...) │ Materialize                              │
                          │   tables:  runs intents requests results │
  Client (SQL) ──────────▶│            facts outbox seals archive_*  │
                          │   views:   cases owning_runs reached     │
                          │            current rollback sealable due │
                          │            versions admissible eligible  │
                          └───┬─────────────────────────────┬────────┘
                   SUBSCRIBE  │ due, open_calls,            │ INSERT
                              │ eligible, sealing           │
                          ┌───▼─────────────────────────────┴────────┐
                          │ runtime (one per engine schema)          │
                          │   Invoker  Caller  Effects  Sealer       │
                          │   sweep    maintenance                   │
                          └───┬───────────┬──────────┬───────────────┘
                 POST /invoke │  POST /tool│          │ POST /act        model backends
                          ┌───▼───────────▼──────────▼───────────────┐
                          │ endpoints (stateless HTTP, one per code  │
                          │ version): workflow, tool and action code │
                          └──────────────────────────────────────────┘
```

Three kinds of process exist. **Materialize** holds all durable state and every decision. The **runtime** is the only process that connects to Materialize. It subscribes to four views and moves rows. **Endpoints** host user code behind HTTP, hold no state between requests, and never connect to Materialize. One runtime can talk to many endpoints, each serving one code version of a set of workflows. `mz-agents dev` runs an endpoint and a runtime in one process for development, still talking HTTP.

### 5.2 Durable state: insert-only tables

The engine's state is a small set of tables, all insert-only. Rows are never updated. Views read the newest row per identity, and maintenance deletes only rows no view can see, or moves the rows of an archived case.

| Table | One row per |
|---|---|
| `runs` | run: (workflow, case, version, status, finished, output, error, reason, suspended_on, read_at, code_version) |
| `intents` | thing a run read or declared, with the scope it was made in: kind `read` (key, value seen or NULL, `fire_at`, race `ref`), `effect` (action, key, args, issue, `ready_at`), `child` (workflow, case, input, retention), `scope` (output and input of a scope that ended in the run) |
| `requests`, `results` | model, tool or person request by fingerprint, and each answer, with `expires_at` for `fresh_for` and error results |
| `facts` | client write: `start` with the input, `event` with a payload, `cancel` |
| `outbox` | effect state transition, with `result`, `compensates`, `owner` and `retired` |
| `seals` | seal transition of a (case, scope): `reserved`, `sealed` or `released`, with output, input, `owner`, `fire_at` for timers and `expires_at` for retained children |
| `approval_responses` | reviewer's answer |
| `pauses`, `conflict_resolutions`, `rollout` | operator input |
| `logs` | `ctx.log` entry, written with the run |
| `archive_runs`, `archive_intents`, `archive_outbox`, `archive_seals` | rows of archived cases, with `archived_at`. No view reads them |

### 5.3 The engine as views

The views are organized in layers. Each file reads only the ones before it: generated relations from the manifests, then cases and ownership, then current values and validity, then the agenda, then the gate, then operations. Below are representative definitions, trimmed.

**Which cases exist** is a `WITH MUTUALLY RECURSIVE` view over three relations. `sourced` is the union of case-relation rows, `start` facts, child declarations of found cases, handler and undo cases derived from orphans, and case seals. `found` removes cancelled cases. `orphaned` is the effects past the gate that no declaration of a found case names. The recursion is needed because a child exists only while its parent does, and an undo case exists only while its target is an orphan.

**Ownership.** `owning_runs` is K3.

```sql
CREATE VIEW owning_runs AS
SELECT n.workflow, n.case_id, r.run_id, r.version, NOT (r.run_id = n.run_id AND n.status <> 'failed') AS held
FROM (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, run_id, status, version
      FROM runs ORDER BY workflow, case_id, version DESC, run_id DESC) n
JOIN runs r ON r.workflow = n.workflow AND r.case_id = n.case_id
LEFT JOIN latest_done d ON d.workflow = n.workflow AND d.case_id = n.case_id
WHERE r.run_id = n.run_id
   OR (n.status <> 'done' AND r.version >= coalesce(d.version, 0));
```

**Every key's current value.** `current_base` unions the world's live keys, events, event tails, loop checkpoints, call results, approval answers, timers as temporal filters, effect outcomes, child results, version assignments, scope seals and undoable lists. `current` adds race keys.

```sql
UNION ALL SELECT DISTINCT i.key, jsonb_build_object('fired_at', i.fire_at), i.fire_at
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'after:%' AND mz_now() >= i.fire_at      -- a timer
UNION ALL SELECT 'result:case:' || ESC(f.workflow) || '/' || ESC(f.case_id),
                 jsonb_build_object('status', 'done', 'output', f.output, 'error', NULL, 'input', f.input), f.at
          FROM finished f
          WHERE mz_now() < coalesce(f.expires_at, 18446744073709551615::mz_timestamp)  -- a retained child
```

The timer arm is the whole timer implementation. There is no scheduler. At `fire_at`, Materialize's temporal filter adds the row, `current` changes, the recorded absent read no longer matches, and the case is due.

**The world as live keys.** `world_rows` turns every declared relation's columns into `row:` keys and is not indexed. `world` keeps only the rows some live run reads, by semi-joining each relation on its key against the row IDs parsed from live reads, so `current` grows with the live cases and not with the user relations. The invoker reads a key no live run reads yet from `world_rows`, and recording the read brings it into `current` in the same timestamp.

**Validation** is one join.

```sql
CREATE VIEW rollback AS
SELECT DISTINCT rd.run_id
FROM live_intents rd
LEFT JOIN current cur ON cur.key = rd.key
WHERE rd.kind = 'read' AND cur.val IS DISTINCT FROM rd.val;
```

`live_intents` is the intents of each live case's latest run, minus reads once the case is finished, minus everything made in a sealed scope, plus the effects of reached sealed scopes as `fixed` rows, which stay valid whatever happens to the run that sealed them.

**Scheduling.** `due` is the runtime's work queue: a case of a declared workflow that never ran, or whose latest run is rolled back, naming a live read that changed, minus finished cases and cases with a case seal pending. `sealing` is the Sealer's queue: one `sealable` run per case and scope, while that seal has no reservation, and for an iteration once the iteration before it is sealed.

**The gate.**

```sql
CREATE VIEW admissible AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow, c.compensates
FROM candidates c
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (SELECT FROM held_effects h WHERE h.effect_id = c.effect_id)
  AND NOT EXISTS (SELECT FROM blocked_commits b WHERE b.effect_id = c.effect_id);

CREATE VIEW eligible AS
SELECT a.* FROM admissible a
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = a.action AND k.key = a.key);
```

`admissible` deliberately ignores claims, so the recheck after a reservation is not blocked by that reservation. The recheck reads `key_holders` separately for any other effect or runtime on the key. `held` explains, for every wanted key not yet claimed, the first reason it is not admitted: no candidate left, a re-deciding owner, a conflict, a pause, `hold_while`, a budget, or the settle window.

### 5.4 Why views

**One definition, evaluated continuously.** "Is this run still valid" is a join of recorded reads with current values. Written once as `rollback`, it is evaluated for every live run on every change to any input, by the dataflow, at the cost of the change rather than the cost of a scan. A scheduler that polled would either scan everything or maintain its own index of who read what. The view is that index.

**Time is data.** Timers, settle windows, budget windows, `fresh_for` expiry and retained-child expiry are all `mz_now()` predicates. Each becomes true at its instant and propagates. The runtime has no timer wheel and no cron. A restart loses no deadline because no deadline lives in a process.

**Consistency comes from the database.** Every view is consistent as of one logical timestamp, and every runtime read is strictly serializable with respect to every write. Both rechecks rely on exactly this: a read issued strictly after a reservation sees every invalidation and every competing reservation committed before it. The recursive views make a child's existence depend on its parent's live declaration, and an undo's existence depend on its target being an orphan, without any process tracking either.

**The runtime is thin and restartable.** It subscribes to `due`, `open_calls`, `eligible` and `sealing`, and for each row does one bounded thing, writing its result back as inserts.

**Operators get the engine's reasoning as queries.** What is due and why, what is held and why, what conflicts, what is orphaned, which compensations are stuck, what each case returned: each is a view, queryable with any SQL client, exact as of a timestamp.

### 5.5 Runtime loops

The runtime runs four subscription loops, an effect sweep and a maintenance timer.

```
due          -> Invoker  run a case's body, record the run
open_calls   -> Caller   answer a model or tool call, record the result
eligible     -> Effects  reserve, recheck, execute an effect, record outbox rows
sealing      -> Sealer   seal a case, step, iteration or choice whose run still holds
```

**Watching.** A `Watcher` holds `SUBSCRIBE (<select>) WITH (PROGRESS)` on its own connection and keeps the view's rows in memory, applying updates only once a progress message closes their timestamp. A `WorkQueue` hands each row to a handler, at most once in flight per row key, with bounded concurrency and exponential backoff on failure. When a handler returns, the queue reads the logical time after its writes and does not offer that row again until the watcher's frontier has passed it. Every handler's work makes its row leave its view.

**Invoking.** For a due case the `Invoker` opens a read transaction, takes `read_at`, and warms the snapshot with the case's input keys, every key its previous run read and its `version:` key, which picks the endpoint and is recorded as a read. It passes the case's timer seals and the previous run's effect `ready_at` values, then runs the round loop:

```
runtime                                         endpoint
   │ BEGIN read txn; read_at := mz_now()            │
   │ fetch warm keys at read_at                     │
   │──── invoke(round=1, snapshot) ───────────────▶ │ run the body from the top
   │◀─── needs(missing=[k1,k2]) ──────────────────── │ touched k1 (unknown)
   │ fetch k1,k2 at read_at                         │
   │──── invoke(round=2, snapshot ∪ {k1,k2}) ─────▶ │ run the body from the top
   │◀─── pending | done | failed ─────────────────── │
   │ COMMIT read txn                                │
   │ write txn: runs, intents, requests, timer seals, logs
```

Every response is verified before it is used: fingerprints, effect IDs and scopes are recomputed from the request, and a violation records nothing. A transaction that runs out of rounds (`max_rounds`) or time (`max_hold`) restarts at a fresh `read_at` with every key learned so far, for as long as each transaction learns a new key, up to `max_keys`.

**Calls answered inline.** When a run waits only on model and tool calls it asked for the first time, the invoker reserves them with the `Caller`, records the run and its requests, has the `Caller` answer them exactly as it would from `open_calls`, and runs the case again at a fresh `read_at` without waiting for `due`. One invocation answers at most `RuntimeConfig.eager_calls` calls (default 4) in at most `eager_time` (default 30 s). `eager_calls=0` leaves every call to `open_calls`. A runtime that stops mid-call leaves a request with no result, which `open_calls` lists.

**Calling.** The `Caller` answers model calls on the runtime's configured backends, validating structured output against the request's JSON schema, and tool calls on the endpoint declaring the tool, with the tool's retry policy. A call stays in `open_calls` until a result lands.

**Admitting.** The `Effects` loop performs the reserve-then-recheck of Section 3.7, one task per (action, key). Before every `/act` request it reads the effect's attempt history from the outbox, sends only while the idempotency window is open and attempts remain, writes `attempting`, and classifies the outcome. An effect that compensates another confirms in one transaction with the other's `compensated` row. Every `sweep` (default 60 s) it adopts the effects in `stuck_effects`, admitted or attempting for five minutes, that no task of its own is working on.

**Sealing.** The `Sealer` reserves and rechecks case seals, and rechecks and seals scopes, as in Section 3.5. When it seals a child case that every declarer declared with `retain=`, it writes `expires_at`.

**Maintenance** runs every `maintenance_every` (default 5 minutes) and executes the statements of Section 5.8.

### 5.6 The endpoint protocol

The endpoint serves five routes. `GET /manifest` returns the declarations. `POST /invoke` runs one round of one case. `POST /tool` and `POST /act` run a tool or action body. `GET /healthz` answers liveness. Every route but `/healthz` requires the protocol version header, and a shared bearer secret when one is set. The protocol version is 1, and it is the only one supported.

**Manifest.** The manifest lists workflows (case relation, steps, children, revisit handlers), views with their keys and fields, actions (key fields, args schema, settle, idempotency, retry, budget, conflict policy, undo), tools, and the derived check, handler and undo workflows. `mz-agents deploy` generates the engine's DDL from the union of the manifests of every live code version.

**Invoke.** The request carries the workflow, case, reason, `read_at`, the snapshot (`values` for present keys, `absent` for absent ones, and a key in neither is unknown), the case's sealed `timers` and the model alias map. The response carries a status (`needs`, `pending`, `done`, `failed`), the reads (keys only, with `fire_at`, `ref` and scope), unanswered calls, approvals, effects, children, the scopes that ended in the round, the output, `finished`, `suspended_on`, an error, and log entries. The endpoint never sees `ready_at`, budgets, pauses or conflicts.

**Values and identity.** Values are JSON exactly as Materialize's `jsonb` renders them, with numbers parsed as arbitrary-precision decimals. Identities are hashes over canonical JSON (RFC 8785 [12]): `H(tag, doc)` is the first 32 hex characters of `sha256(JCS([tag, 1, doc]))`, where the tag separates kinds of identity and `1` is the protocol version. A conformance vector file lets an SDK in any language check its hashing.

**Act.** `POST /act` carries the action, effect ID, idempotency key (equal to the effect ID), arguments and attempt number. The response is `ok` with a result, or an error classified `retryable`, `permanent` or `unknown`.

### 5.7 Recovery

Nothing the runtime holds in memory is needed to recover. On start it loads manifests, pins the rollout row of each workflow it serves at exactly one code version (Section 5.9), then completes work a previous runtime left mid-flight. An `admitted` reservation is rechecked and executed or released. An `attempting` effect may have run, so an idempotent action is retried with the same key while its window is open, and otherwise it is recorded `unknown` for an operator. A `reserved` case seal is rechecked and sealed or released, so no case stays half-sealed. Recovery adopts every such row whichever runtime wrote it: a starting runtime assumes the runtimes before it have stopped. Then the loops start, and the views say what is due, open, eligible and sealable as of now. An invocation that was in flight recorded nothing, so the case is still due. A call that was in flight is still open. A timer that fired during the outage is present in `current` the moment the subscription starts.

### 5.8 Maintenance, archiving and export

Because tables are insert-only, maintenance is a set of statements, each derived from a view, that may run at any moment without changing any outcome.

**Deletes.** Superseded runs and their intents go (`stale_runs` keeps the latest run, the latest done run, runs whose declarations or seal reads an owning run still holds, runs that sealed a scope, and runs a revisit handler needs). Results replaced by a newer result go. Reads of finished cases' latest runs go once every effect they declare has its key claimed or was compensated, except reads of `sealed:` and `checkpoint:` keys, which are what reaches a case's scopes. The calls, approvals, answers, logs and event facts of cases finished more than `RuntimeConfig.retention` ago (default 7 days) go.

**Archiving.** A case sealed more than `retention` ago whose effects are settled moves to the `archive_` tables: every effect it owns has its key claimed or was compensated, none it declared is admitted, attempting, unknown or inside a budget window, no orphan it declared awaits an undo or a handler, and every child it declares is finished. Its intents, runs and seals move, and its `start` fact is deleted, so the ID is free. A case that another source still names keeps its seal until a later pass. A retained child whose result expired is archived whatever names it. The statements run in an order under which every intermediate state reads correctly: effects are retired before declarations leave, so none becomes an orphan, and start facts go before case seals, so no case exists without its seal.

**Claim compaction.** An effect that only archived cases declared and that is no orphan is compacted. A `confirmed` or `failed` one gets a copy of its newest row with `retired` set, which keeps its key claimed and its outcome readable, and its earlier rows move. A `compensated` one moves whole.

**Export.** `mz-agents export --since <time>` writes the runs, intents, outbox rows and seals stamped at or after a time, from the hot tables and their archives, as JSON lines `{table, archived_at, row}`. It is the audit trail of decisions and effects.

### 5.9 Code versions and rollout

Each endpoint serves one code version. A `rollout` row per workflow names the live version, an optional canary and its percentage, and whether the rollout is draining. `assigned_version` assigns each case a version, and every run records its `version:` key as a read, so changing the rollout re-runs the affected cases on the new version. Derived cases run the live version of the workflow they act for. Every `/invoke` carries its code version, and an endpoint serving a different one refuses the request.

There is no history to version. A new code version re-executes against the same snapshot and declares whatever its code declares. Model calls whose prompts did not change are ledger hits, sealed steps answer from their seals, and approval requests whose material did not change keep their answers and deadlines. What the new code stops declaring is withdrawn, or, if committed, undone by the ordinary rule.

Because that last clause can reverse committed work, a rollout is previewed. `client.rollout(wf, to, plan=True)` and `mz-agents rollout plan` invoke the new version's endpoint for each case the rollout would move, with the reads its latest run recorded, through the same round loop, and write nothing. The plan reports, per case, what the new code withdraws, newly declares, asks again and would undo or revisit. `rollout apply` raises `RolloutRefused`, writing nothing, when the plan would undo or revisit a confirmed effect, unless forced. A runtime that serves a workflow at exactly one code version moves its rollout row to that version on start, so a single endpoint redeployed with new code re-runs every open case on it without a plan.

### 5.10 Tracing

With the `otel` extra installed (`opentelemetry-api`), the runtime emits spans through the tracer provider its process configures: `invoke` around one invocation of a due case, `admit` around a reserve-then-recheck, `act` around one `/act` call, and `seal` around one seal. Attributes are prefixed `mz_agents.`. Without a configured provider the spans are no-ops.

## 6 Correctness

### 6.1 Assumptions

1. **Materialize provides strict serializability** for the runtime's reads and writes, consistent views as of a logical timestamp, and exact `SUBSCRIBE` progress.
2. **One runtime per engine schema.** There is no failover, heartbeat or standby. A restarted runtime recovers in-flight work, and its recovery assumes the runtimes before it have stopped: it adopts their reservations and attempts. Several runtimes running at once against one schema keep effects and seals correct, because every reservation carries an owner token and the recheck refuses a key another effect or runtime holds, so each effect is admitted once and each case sealed once. They do not keep work single. Each runtime's `due` subscription offers the same case, so two runtimes can invoke one case at once and record the same version twice, and two can answer one model call, paying for it twice.
3. **Bodies are functions of their inputs.** User code does no I/O outside `ctx`, reads no clock but `ctx.now`, and uses no randomness. The SDK enforces what it can (suspension as `BaseException`, access checks on views and fields, refusal of values with no canonical form) and documents the rest.
4. **Tools are safe to repeat.** A tool call may be made more than once.
5. **Action bodies classify their failures honestly**, and an `Idempotent` action's target deduplicates by idempotency key for at least the declared `ttl`.
6. **The world's rows reach Materialize** eventually, through CDC or writes. Lag is tolerated, not assumed away.

### 6.2 Guarantees

**Determinism of a round.** The same invocation request produces the same response. The runtime may retry any `/invoke` freely, and a round that reports `needs` records nothing.

**Recorded reads are exact.** A recorded read value is the text of the key's current value at `read_at`, since the runtime fills values from the snapshot it sent. Validation compares the recorded read against the same view.

**No lost invalidation.** A run is recorded after its read transaction closes. Any input change committed after `read_at` makes the recorded run invalid the moment it is recorded. A scope's reads keep counting until its seal, and the seal is written only after a strictly later recheck.

**Reactivity.** While a case is unfinished, a change to any key its latest run read outside a sealed scope re-runs the case. A change to a key no live run reads re-runs nothing.

**Seals are validated.** A case ends only through a `sealed` row written after a recheck that the finishing run is still the latest, valid and settled. A step, iteration or choice is fixed only after a recheck that every read made in it is current.

**Ownership.** No effect is undone, and no effect, approval or seal is committed, on behalf of a case whose latest run is pending, failed or invalid, or whose producer is not settled. A completed run that omits a declaration withdraws it.

**Effects: at most one admission per effect ID, at least one attempt per admitted effect.** The outbox claim on its (action, key) is held from reservation, and the recheck rejects a reservation whose effect is no longer admissible or whose key another effect or runtime holds. Once admitted and past the recheck, the effect reaches a final state: the runtime attempts it, and recovery or the sweep re-attempts it or marks it `unknown`. Per attempt:

| Outcome of an attempt | `Idempotent` | `NotIdempotent` |
|---|---|---|
| `ok` | `confirmed`, with the result | same |
| `retryable` | retried with the same key up to `max_attempts`, then `failed` | same |
| `permanent` | `failed` | `failed` |
| `unknown`, transport error, timeout, or crash mid-attempt | retried with the same key while `ttl`, from the first `attempting` row, is open, then `unknown` | `unknown`, to an operator |

**Deduplication across cases.** Equal (action, key, args, issue) from any number of cases is one effect and commits once.

**No last-writer-wins on an external key.** Two versions of one key commit neither until an operator chooses, unless the action declared `on_conflict="first"`.

**Failed effects are not silently retried under a new key.** A `failed` effect holds its claim until a run declares it with `reissue=`, which gives it a fresh idempotency key.

**Compensation is exact and ordered.** An effect is an orphan exactly when no declaration of any live case names it, held ones included. An orphan with a declared undo is undone once, after the related orphans confirmed later than it, and an undo not yet admitted is withdrawn if a case owns the target again. A compensated effect releases its claim and, awaited again, raises `EffectUndoneError`.

**Deadlines are monotone.** A named sleep, a timeout and a `keep_open` duration keep the deadline fixed by the first run that reached them, across re-runs. A late answer never replaces a timeout.

**Approvals bind to what was approved.** An answer counts only for the material fields hashed into its fingerprint. A request leaves the queue when its run is rolled back, its case is held, or its answer has arrived.

**Recovery loses nothing and repeats nothing** beyond what the per-attempt table allows: a restart re-runs no run that was recorded, re-asks no answered call, rechecks every reserved seal and admission, and re-attempts only effects whose attempt was in flight, under the same key and inside the same window.

### 6.3 What is not guaranteed

- **Availability.** The runtime is one process per engine schema. While it is down, nothing is invoked, admitted or sealed, though no deadline or decision is lost. Running several for availability is unsafe for cost, not for effects: they may invoke one case twice and call one model twice.
- **The residue after a recheck.** A seal does not react to a change committed between its recheck and its write, and an admission does not react to one between its recheck and the `/act` request. Each window holds one statement and no decision.
- **Atomic effects.** The effects of one run do not commit together.
- **Decisions about to be invalidated.** The settle window reduces, but does not eliminate, commits of decisions an input in flight would change. The guarantee against those is compensation, which needs a declared undo or a handler.
- **Stopping an undo in flight.** An undo already admitted runs to its end even if a case owns its target again in the meantime. The target is then compensated while a case declares it, and awaiting it raises `EffectUndoneError`.
- **Rollout of a single endpoint.** A runtime serving a workflow at one code version moves every open case to it on start, with no plan and no refusal. The rollout guard applies only to `rollout apply` against a second served version.
- **Level-triggered waits.** `ctx.until` reports the row's current state on every run. A predicate that held briefly between two runs is not seen, and a row that satisfies it after the deadline is returned by later runs.
- **Archiving is partial.** Calls, approvals, answers, logs and events of archived cases are deleted, not archived, and a finished case keeps only the declarations and seal reads of its latest run. Each confirmed effect keeps one retired outbox row for as long as the engine runs, so its claim stays.
- **Trace linkage.** Spans appear only when the runtime's process configures a tracer provider, and they are not linked to the endpoint's traces, because the protocol carries no trace context.

## 7 Costs and limitations

The figures below were measured on the Materialize emulator (`materialize/materialized:v26.47.0` in Docker) on one laptop, with the methods recorded in `docs/reviews/2026-11-09-kernel-and-api/baseline-phase17-3.json`.

| Measure | Value |
|---|---|
| One hop: a call's request to the case's next run | 0.50 s |
| S6, 200 pages of a paginated tool through `ctx.loop` | 99 s, 202 runs, 1,856 intent rows |
| Storage per case waiting on an approval | about 4 KB of table text |
| Engine views | 55 |
| Hydration of every engine index over 1,000 waiting cases | 3.0 s |

**Re-execution from the top.** A body re-runs whole whenever a live read changes or an awaited key appears. A body with k awaited keys that arrive one at a time runs at least k + 1 times. Each run is cheap when the warm snapshot already holds every key, and model and tool calls are ledger hits, so re-execution costs endpoint compute rather than external calls. Sealed steps and loop checkpoints bound what a run reads: a step answers from its seal, and a loop iteration reads one checkpoint, so the rows a run writes stay constant as a loop grows.

**Latency per hop.** Every awaited answer is at least one pass through the dataflow: a write, a subscription tick, a fresh read and a recorded run. Answering calls inside the invocation removes the subscription round trip for calls a run asked for the first time, but a page still costs a run, a result and a fresh read of `current`, about 0.3 to 0.4 s on the emulator, and every fifth page waits for `open_calls` and `due` once an invocation's four inline calls are spent. S6 at 200 pages takes 95 to 100 s, against a replaying framework's seconds. Getting under 30 s would mean recording fewer runs or answering from a previous snapshot, and both give up run history or the one-`read_at` guarantee. This design is for processes that run for minutes to days, not for tight loops or interactive chat.

**View maintenance.** `rollback` is a join of live reads with `current` on key, with a working set proportional to the number of live reads. `current` holds only keys some live run reads. The recursive views are bounded by nesting depth, scope depth and loop length. The engine has 55 views, and dropping and recreating them over 1,000 waiting cases takes about 3 s to hydrate, which a deploy pays.

**Fan-out.** A change to a widely read key, such as a single-row policy relation, invalidates every run that read it outside a sealed scope, and every one re-runs. The settle window keeps such a burst from reaching the targets if the decisions flap. Reading the key inside a step confines the fan-out to cases whose step has not returned.

**Withdrawal is free, compensation is not.** Any declaration not past the gate is withdrawn by not declaring it again, at no cost. Past the gate, compensation needs a declared undo or a handler, may not be possible (an email), and may itself fail.

**Rules an author keeps.** Returning withdraws and waiting holds, so a body that changed its mind should return rather than park in a long wait. A decision that reads a field its own effect changes belongs in a step, which `check_stable` and the `changes=` lint help find. Identity scopes are another thing to learn: effects are global, calls are per case, approvals are per case and material, each being the scope at which its writer deduplicates.

**Footprint.** A deployment is a Materialize cluster, a CDC pipeline per source system, a runtime process and the endpoints. It does not shrink to a library on Postgres or a single binary.

## 8 Related work

**Optimistic concurrency control** [1] gives the read, validate, write structure. The engine's departures are that validation is a continuously maintained view rather than a one-time check, that invalidation triggers re-execution rather than abort, and that the only critical sections are the rechecks before a seal and before an admission, because every other stale write is recorded as already invalid. Multi-version and snapshot isolation [10] give each transaction a consistent read timestamp, as `read_at` does here.

**Sagas** [2] decompose a long-lived transaction into compensable sub-transactions. The engine offers both triggers: `ctx.undo()` compensates on a failure the body catches, as in the classic saga, and the orphan rule compensates on a diff between committed effects and what the owners still declare, computed as a view. Helland's argument that cross-system atomicity is unavailable and must be replaced by idempotent, keyed messages [13, 14] motivates per-effect commit, effect IDs as idempotency keys, and the outbox as the commit record.

**Durable execution.** Temporal [6] and Azure Durable Functions [7], whose semantics Burckhardt et al. formalize [8], make a workflow a deterministic function of an event history and replay it on recovery. mz-agents asks for determinism in the inputs rather than the control flow, compares declarations rather than matching commands against history, and makes reacting to data the default rather than a signal mechanism. Its seals play the role history plays there: a sealed step is a recorded result. The cost it pays is re-execution from the top, a pass through the dataflow per awaited answer, and the absence of in-memory state across waits.

**Incremental view maintenance and dataflow.** The engine is built on Materialize [5] and inherits the model of Timely and Differential Dataflow [3, 4]: views consistent as of a timestamp, incrementally maintained, with progress tracking that the runtime relies on to keep an exact copy of a view. Noria [15] kept application state as partially stateful dataflow over a write log. The engine applies the idea to a scheduler, validator, sealer and commit gate rather than to a read cache. Classic view maintenance [9] supplies the vocabulary.

**Reactive programming models.** Spreadsheet-style recomputation, in which a cell is a function of the cells it read and recomputes when they change, is the user-facing feel of a body here. The differences are that a recomputation can have irreversible effects, which the gate and compensation address, and that parts of it can be fixed, which seals address.

## 9 Conclusion

mz-agents treats a run of a workflow body as a transaction whose validation lasts until a seal ends it. The engine records what each run read and re-executes the body when a read fails. Seals, validated by a later recheck, fix what should stop changing: a step's result, a loop's progress, the first of several waits, and the case itself. One ownership rule, that a completed run withdraws and a suspended run holds, decides what an omission means, so the engine reverses committed work only when the case has decided it no longer needs it, and then by the undo the action declared. External writes commit through a gate keyed by business key. All of this is a set of SQL views maintained incrementally by Materialize, and the runtime that drives it is a thin mover of rows between the database and HTTP endpoints hosting user code. The result is a system whose behavior in any situation is a query against a view, and which is best suited to decisions that must track data other systems write and effects that must not repeat.

## References

[1] H. T. Kung and J. T. Robinson. On optimistic methods for concurrency control. *ACM Transactions on Database Systems*, 6(2):213-226, 1981.

[2] H. Garcia-Molina and K. Salem. Sagas. In *Proceedings of the ACM SIGMOD International Conference on Management of Data*, pages 249-259, 1987.

[3] D. G. Murray, F. McSherry, R. Isaacs, M. Isard, P. Barham, and M. Abadi. Naiad: a timely dataflow system. In *Proceedings of the 24th ACM Symposium on Operating Systems Principles (SOSP)*, pages 439-455, 2013.

[4] F. McSherry, D. G. Murray, R. Isaacs, and M. Isard. Differential dataflow. In *Proceedings of the 6th Biennial Conference on Innovative Data Systems Research (CIDR)*, 2013.

[5] Materialize Inc. Materialize documentation. https://materialize.com/docs/.

[6] Temporal Technologies. Temporal documentation. https://docs.temporal.io/.

[7] Microsoft. Azure Durable Functions documentation. https://learn.microsoft.com/azure/azure-functions/durable/.

[8] S. Burckhardt, C. Gillum, D. Justo, K. Kallas, C. McMahon, and C. S. Meiklejohn. Durable functions: semantics for stateful serverless. *Proceedings of the ACM on Programming Languages*, 5(OOPSLA), 2021.

[9] A. Gupta, I. S. Mumick, and V. S. Subrahmanian. Maintaining views incrementally. In *Proceedings of the ACM SIGMOD International Conference on Management of Data*, pages 157-166, 1993.

[10] H. Berenson, P. Bernstein, J. Gray, J. Melton, E. O'Neil, and P. O'Neil. A critique of ANSI SQL isolation levels. In *Proceedings of the ACM SIGMOD International Conference on Management of Data*, pages 1-10, 1995.

[11] M. P. Herlihy and J. M. Wing. Linearizability: a correctness condition for concurrent objects. *ACM Transactions on Programming Languages and Systems*, 12(3):463-492, 1990.

[12] A. Rundgren, B. Jordan, and S. Erdtman. JSON Canonicalization Scheme (JCS). RFC 8785, 2020.

[13] P. Helland. Life beyond distributed transactions: an apostate's opinion. In *Proceedings of the 3rd Biennial Conference on Innovative Data Systems Research (CIDR)*, 2007.

[14] P. Helland. Idempotence is not a medical condition. *ACM Queue*, 10(4), 2012.

[15] J. Gjengset, M. Schwarzkopf, J. Behrens, L. T. Araújo, M. Ek, E. Kohler, M. F. Kaashoek, and R. Morris. Noria: dynamic, partially-stateful data-flow for high-performance web applications. In *Proceedings of the 13th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*, pages 213-231, 2018.
