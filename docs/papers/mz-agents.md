# mz-agents: Durable, Reactive Workflows as Transactions over Incrementally Maintained Views

## Abstract

Long-running business processes, and the agentic workflows now built on language models, share a shape: they read data that keeps changing, wait for people, timers and external services, and perform side effects that cannot be undone. Durable-execution systems make such processes survive failures by replaying an event history, which forces control-flow determinism onto application code and makes reacting to changed inputs a separate mechanism. This paper presents mz-agents, a workflow engine with a different foundation. A run of a workflow step is a transaction: it reads a snapshot, the engine records the read set with the values seen, and the step declares what it wants (an output, calls, questions for people, timers, child cases, external effects). Validation follows optimistic concurrency control with one change: it never stops. A run whose recorded reads no longer match the current state is re-executed, and its new declarations replace the old ones. Internal declarations are provisional and withdrawn for free; external effects commit through a gate, each under a lock on its business key, and an effect that a later run no longer wants is handed to a compensating transaction. The engine itself is a set of SQL views over insert-only tables, maintained incrementally by Materialize: which steps are due, which runs are invalid, which effects may commit, and which are orphaned are all views. The runtime holds no decision logic; it subscribes to five views and moves rows between the database and stateless HTTP endpoints that host user code. We describe the execution model, the programming model, the engine SQL, the runtime and endpoint protocol, the guarantees and their assumptions, and the costs the design makes cheap or expensive.

## 1 Introduction

Consider a support workflow that handles order exceptions. A ticket arrives. The workflow classifies it with a model, checks the carrier, decides on a remedy, asks a person to approve a large refund, issues the refund through a payment provider, and emails the customer. Between the first read and the last email, hours may pass. In those hours the order may be charged back, the refund policy may change, the reviewer may answer or not, and the process serving the code may be redeployed or crash. Three requirements follow.

1. **Durability.** The process must survive restarts without losing progress and without repeating a refund.
2. **Reactivity.** A decision made on stale facts should be revisited when the facts change, before and, where it still matters, after it has been acted on.
3. **Effects done once.** External writes are not transactional with the engine's state. Each must happen at most once per intended write, and the engine must know whether it happened.

Durable-execution systems such as Temporal [6] and Azure Durable Functions [7, 8] satisfy the first requirement by recording a history of commands and results and replaying code against it after a failure. The code must then issue the same commands in the same order given the same history prefix. That is control-flow determinism, and it is why changing workflow code mid-flight needs a versioning API and why reacting to the world after a step completed is a separate mechanism (signals, queries, updates) rather than the default.

mz-agents rests on a different mechanism that admits a simpler explanation and gives reactivity for free. A step run is a transaction. It reads a snapshot taken at a logical time, the engine records every key it read together with the value seen, and the step declares its wants. The engine validates the recorded read set the way optimistic concurrency control [1] does, with one change: validation never stops. When a read no longer holds, the run is not aborted. It is re-executed, and its new declarations replace the old ones. Internal declarations (an output, a model call, a request to a reviewer, a timer, a child case) are provisional and are withdrawn for free. External effects are writes the engine cannot roll back, so each commits through a gate, under a lock on its business key, after a settle window and whatever checks the action declares. A committed effect that no live run declares any longer is an orphan, and a compensating transaction is run for it, in the manner of sagas [2].

The second idea is where this logic lives. Every decision the engine makes, including which (case, step) pairs are due to run, which runs have been invalidated, which effects may commit now and why the others are held, and which effects are orphaned, is a SQL view over a handful of insert-only tables, maintained incrementally by Materialize [5], a streaming database built on Differential Dataflow [3, 4]. The runtime decides nothing. It subscribes to five views and moves rows: it runs due steps against stateless HTTP endpoints, answers open calls, admits eligible effects, and confirms proven ones. Waiting for a timer, a person, a tool refresh or a budget window is a temporal filter in a view, not a scheduler.

This paper makes the following contributions.

- An execution model for durable, reactive workflows as transactions over recorded read sets with continuous validation, in which waiting, reacting, memoization and compensation are each one application of the same rule (Section 3).
- A commit gate for external writes, keyed by business key, that composes settle windows, conflict detection, circuit breakers, budgets, nested-transaction dependencies and two-phase confirmation as conjuncts of one view (Section 3.5).
- The own-writes invariant, which states what a step sees of the fields its own effects change, and keeps "do X unless X is done" decisions stable across re-execution (Section 3.8).
- A programming model in which a step is an ordinary async function that reads through a context object and declares effects, with no determinism rules beyond "be a function of what you read" (Section 4).
- A system design in which the engine is incrementally maintained SQL and the runtime is a thin, restartable row mover, with an endpoint protocol under which user code is a pure function of its request (Section 5).
- A statement of what the system guarantees, under which assumptions, and what it costs (Sections 6 and 7).

## 2 Background

**Optimistic concurrency control.** Kung and Robinson [1] run a transaction in three phases: read, validate, write. The transaction records what it read; at commit, the validator checks that no committed transaction has written anything in the read set since the read phase; on conflict the transaction is aborted and restarted. The scheme needs a critical section around validation and write so that no conflicting commit slips between them.

**Incremental view maintenance and Materialize.** A materialized view is kept consistent with its base relations by propagating changes rather than recomputing [9]. Materialize [5] maintains views expressed in SQL over continuously changing inputs, on Timely and Differential Dataflow [3, 4]. Three features of Materialize matter here. Every query and subscription is answered at a logical timestamp, and reads are strictly serializable with respect to writes [10, 11]. `mz_now()` is the logical time of the query, and a predicate on `mz_now()` is a *temporal filter*: a view with `WHERE mz_now() >= fire_at` gains a row at `fire_at` with no process involved, and the change propagates to every downstream view and subscriber. `SUBSCRIBE` streams a view's changes with progress messages, so a client can hold an exact copy of a view as of a closed timestamp. Materialize also supports `WITH MUTUALLY RECURSIVE` views, which the engine uses for ancestry and cascading invalidation.

**Sagas.** A saga [2] is a long-lived transaction broken into sub-transactions, each with a compensating transaction. If a later sub-transaction fails, the committed ones are compensated in reverse. Compensation is semantic, and the application writes it.

**Durable execution by replay.** A workflow is a deterministic function of an event history. Each command and each result is appended to the history, and on recovery the code runs again with each command matched to the next history event [6, 7, 8].

## 3 Execution model

### 3.1 Cases, steps and runs

A **workflow** is a tree of named **steps**. Exactly one step is the root; every other step names the step it follows with `after`. A **case** is one instance of a workflow, identified by a case ID. Cases come from three places: a row of a declared *case relation* (a row appearing starts a case; the row retracting cancels it), application code (`Client.start`), or a parent case (`ctx.child`).

A **run** is one execution of one step for one case. Runs are numbered per (workflow, case, step). A run ends in one of three statuses:

| Status | Meaning |
|---|---|
| `done` | The step returned. Its return value is the step's output. |
| `pending` | The step reached an `await` whose key is absent. It is waiting. |
| `failed` | User code raised. |

The **latest run** of a (case, step) is the live transaction for that step. Older runs are garbage, kept only until maintenance deletes them.

### 3.2 A run is a transaction over a snapshot

The runtime decides that a step is due for a case (how is Section 3.3). It opens a read transaction in Materialize, takes `read_at = mz_now()`, and sends the step a **snapshot**: a map from keys to values, all read at `read_at`. The step runs from the top. Every `ctx.read` and every `await` looks one key up in the map. A key the snapshot does not hold ends the round with a `needs` response; the runtime fetches the key at the same `read_at` and runs the step again from the top. After the last round the runtime records the run, in a second transaction, as one `runs` row and one `intents` row per thing the step read or declared.

Three properties make this a transaction in the database sense.

**The read set is recorded with the values seen.** The endpoint reports *which* keys the step read, never what it saw. The runtime fills in the values from the snapshot it sent, so the recorded value is byte-identical to what the engine's `current` view held at `read_at`. An absent key is recorded as a read with SQL `NULL`. Absence is a value: a model answer that has not arrived is a read of an absent key, and so is a timer that has not fired.

**The step is a function of its read set.** Not of an event history and not of a previous run. The inputs are stated exactly: the snapshot, `read_at` (exposed as `ctx.now`), the deadlines of timers this (case, step) fixed in earlier runs, the model aliases in force, and the code. The SDK takes the wall clock, I/O and randomness away from user code.

**What the step declares is its write set.** The run row holds the step's output and its approval requests. Intents hold its effects, their predicted writes, and the children it starts. Calls it needs answered go into a ledger. The engine treats these declarations as the complete statement of what this (case, step) wants. Anything a run does not declare, it does not want.

The protocol between the runtime and the endpoint states four principles that follow from this. The endpoint is a pure function of its request, so retrying an invocation is always safe. The runtime owns every value. The runtime owns time. The endpoint owns identity: call fingerprints and effect IDs are hashes of content only user code can see in full, and the runtime recomputes each from the request and rejects a mismatch.

### 3.3 Validation never stops

OCC validates once. The engine keeps the check and drops the "once".

`rollback` is a view. For every read of every live run it compares the recorded value with the key's current value. A run with any mismatch is rolled back. `due` lists the (case, step) of every rolled-back run, with the first key that changed as its reason, and the runtime re-executes it. The new run reads a fresh snapshot and declares a fresh want set. That is the entire reactivity story. A chargeback appears on the order, the key `row:payments.payment_state/o-3/open_chargeback` flips from `false` to `true`, run 1 of `resolve` is rolled back, and run 2 reads the chargeback and chooses a different remedy.

Three consequences follow, and the engine depends on each.

**There is no commit of internal declarations, only validity.** A run's output, calls, approvals and effects count while the run is its step's latest and is not rolled back. The moment a read fails, every declaration of that run stops counting: its effects leave the gate, its approval requests leave the reviewers' queue. Its children are held rather than withdrawn: a child case stays alive, since the re-run may declare it again, but nothing the child wants to commit passes until its parent has decided. Withdrawal is free. A re-run that no longer declares something has simply not declared it.

**A late commit is harmless.** Materialize does not let one transaction read and then write, so the run is recorded after the read transaction closes. If an input changed in between, the recorded run is born rolled back and the case is due again. OCC needs a critical section between validation and write. Here validation is a view over the recorded reads, so there is no window to close. The one run this argument does not cover is the run that ends a case, because ending the case is what stops validation. That run is handled below.

**Waiting is reading.** A step that reaches `await ctx.model(...)` and finds no answer does not enter a special state. It records a read of `result:<fingerprint>` as absent, and the run is recorded as `pending`. The run is valid. It is waiting for exactly one invalidation: that key going from absent to present. When the runtime writes the answer, the recorded read no longer matches, the run is rolled back, and the step re-executes with the answer in its snapshot. `pending` means "valid and blocked on an absent read", nothing more.

A failed run is an aborted transaction that keeps its read set as the trigger to retry: its reads count, its declarations do not. A ticket that arrives before its order row fails in `triage` and re-runs when the row appears.

A step that calls `ctx.finish()` asks to end the case once it returns. The request cannot validate itself. If the case ended the moment the run was recorded, the run's reads would stop counting before anything compared them, and a premise that changed between `read_at` and recording would be lost while the run's effects stayed live. So finishing is a transition with the same shape as effect admission (Section 3.5). Recording the run is the reservation, and the run's reads stay live. The runtime then rechecks, in a strictly later transaction, that the run is not rolled back, and records an acceptance. From that moment the case's reads stop counting and nothing re-executes. A change committed before the recheck rolls the run back, the acceptance never happens, and the case is due again. A change committed between the recheck and the acceptance is a change after the end of the case, which is what finishing means. That is the only way a transaction in this model stops validating.

### 3.4 Everything a step waits for is a read

Every key has a writer, and the writer's behavior is the policy for when a recorded observation is replaced by a newer one.

| The step waits for | Key | Who writes it | When it changes |
|---|---|---|---|
| a row | `row:<relation>/<id>/<field>` | the source system | whenever the row changes |
| the previous step | `output:<wf>/<case>/<step>` | that step's latest done run | when it re-decides |
| a model | `result:<fp>` | the runtime, once | never: a different prompt is a different key |
| a tool | `result:<fp>` | the runtime, once or on `fresh_for` expiry | on expiry, when the new answer differs |
| a person | `result:<fp>` | the reviewer | each time an approver answers |
| a timer | `after:<wf>/<case>/<step>/<name>` | the clock | once, at `fire_at` |
| a deadline race | `race:<wf>/<case>/<step>/<name>` | the raced key, or the clock | once: the answer if it came first, else `timed_out` |
| its own effect | `outcome:<effect_id>` | the gate | once, at a final state |
| a child | `result:case:<wf>/<case>` | the child's accepted finish | once |
| events | `events:<wf>/<case>/<name>` | application code | on each `Client.send` |
| the case input | `input:<wf>/<case>` | the parent or `Client.start` | never |

Everything the SDK offers falls out of this table and the gate.

**Model and tool calls** are reads of `result:<fp>` where the fingerprint hashes the full request (model alias and version, messages, output schema, parameters, salt; or tool name, version and arguments). An unanswered call is also a request: the runtime sees it in the `open_calls` view, makes the call, and writes the answer to `results`. An answered call is a plain read. Memoization is not a feature on top; it is what a keyed read is. The fingerprint includes the case, so two steps of one case asking the same question share one answer, and a deliberate repeat needs a distinct `salt`.

**`fresh_for`** is the one place a recorded observation expires. Without it, a tool answer is the step's memory of what it observed, and nothing but a changed request replaces it. With it, `open_calls` reopens the call once `expires_at` passes and a live run that is not frozen on it (Section 3.8) still reads it. A new answer equal to the old changes nothing, so nothing re-runs. `fresh_for` turns a one-shot read into a polled subscription, which makes the tool answer behave like a view row. The freshness policy is part of the call's identity: a one-shot observation and a polled one are different reads with different keys, so a step that asks to keep observing is never served, silently and forever, by an answer another step asked for once.

**Approvals** are two things at once: a request posted to a queue and a read of the answer. The request is cheap to withdraw (it leaves the `approvals` view the moment its run is rolled back or an upstream step is re-deciding), so it is an external write that needs no settle window and no lock. The identity hashes the *material* fields of what the reviewer sees. A re-run that rewords the request keeps an answer already given; a re-run that changes the amount opens a new request with none.

**Timers** are reads whose writer is the clock. An `after:` key is a temporal filter: present once `mz_now()` reaches `fire_at`. The deadline is part of the read's identity, carried back to the step in `timers` on every later run, so a re-run cannot push its own deadline back. A race key reads the raced key with a deadline: the answer if it appeared before `fire_at`, else `{"timed_out": true}`. The step reads only the race key, never the raced key directly, so a late answer never replaces a timeout.

**Children** are nested transactions. A `child` intent is provisional like every declaration. The child exists while its parent's latest done or pending run declares it, reads its parent's tentative writes, is blocked from committing effects while it depends on them, and is read by the parent through `result:case:`. While any ancestor is re-deciding, because its latest run is rolled back or failed, the child is held: it is not due, and its effects and approval requests wait. A child case is shared: every parent that starts the same (workflow, key) waits on one case.

**Steps** are the same rule applied to a chain. A step with `after=x` reads `output:<wf>/<case>/x`. While `x` is pending, failed or rolled back, its latest done output stays visible so downstream does not flicker, and `step_blocked` holds downstream effects and approvals until `x` is done again.

**Checks** are read-only transactions whose output gates commit. An action's `hold_while` runs as a virtual workflow per effect, and its `false` on current data is what admission requires. `confirm_when` makes commit two-phase: `ok` from the action body is `executed`, not `confirmed`, until a check of the target system's record returns `true` on current data.

### 3.5 External writes commit through a gate

An **effect** is a declared write to a system the engine does not control. It cannot be rolled back, so it is the one declaration that needs a real commit. The commit is admission at the gate, and every conjunct of the gate is a view.

**Identity.** An effect's ID is the hash of its action, business key, arguments and issue number. It is not scoped to a case. Two tickets for one order that both decide on a $40 refund declare the same effect, and it commits once. That is write deduplication, and it is what a keyed write is. The effect ID is also the idempotency key handed to the action body.

**Versions, conflicts and claims.** Each distinct (effect ID, action, key, args) wanted by a valid run is a *version* of its (action, key). Several emitters of one version share it. Two versions of one key are a *conflict*: neither commits until an operator chooses one, and the loser's outcome is `superseded`. Write-write conflict on an external key is never resolved by last-writer-wins. The key is a lock, held by whichever effect committed or is trying to, recorded in the outbox.

**Admission.** A wanted effect may commit when all of the following hold.

| Conjunct | View | Meaning |
|---|---|---|
| Wanted continuously for the action's settle window | `ready_at` in `versions` | A write commits only after it has survived validation for a while |
| Only one version wants the key, or an operator chose one | `candidates` | No last-writer-wins |
| Not paused | `pauses` | An operator can stop a class of writes |
| Not held by `hold_while` | `hold_clear` | A circuit breaker that fails closed |
| Under budget | `over_budget` | Rate and value limits per action, as temporal filters that drain on their own |
| Not depending on an uncommitted ancestor write | `depends` | A transaction that read a provisional value may not commit |
| Upstream step not re-deciding | `step_blocked` | The same rule, for a step whose input is another step's output |
| No ancestor re-deciding | `waiting_on_ancestor` | The same rule, for a nested case whose parent is rolled back or failed |
| The key is unclaimed | `claims` | The lock is free |

The settle window deserves a word. In OCC, commit follows validation at once. Here inputs arrive asynchronously (CDC lag, a model answer, a reviewer), and a decision made at `read_at` may be about to be invalidated by an input in flight. The settle window is a stabilization delay: the write commits only after it has been wanted, under continuous validation, for the whole window, with `ready_at` carried forward across re-runs that declare the same effect. It is a heuristic, not a guarantee. An input that arrives after commit still rolls the run back, and the consequence of that is compensation.

**Reserve, then recheck.** Admission itself is two steps. The runtime writes an `admitted` row to the outbox, which claims the key so the `eligible` view stops offering the effect, then reads `clear_to_run` in a strictly later transaction: the effect is still admissible, and no other effect holds its key. If the effect no longer holds (its run was rolled back in the meantime), or another version took the key while this one waited in the runtime's queue, it writes `released` and nothing runs. Otherwise it copies the predicted writes into `admitted_writes`, records the freezes of Section 3.8, and calls the action. The runtime serializes admission per (action, key), so two reservations for one key are never concurrent and cannot each release on seeing the other. The point of no return is between the recheck and the `/act` request.

**The outbox is the commit record.** Each effect moves through these states, every transition an insert:

```
            recheck fails
  admitted ───────────────▶ released
     │
     │ recheck passes
     ▼
  attempting ──▶ (retry) ──▶ attempting
     │
     ├── ok, no confirm check ───────────────▶ confirmed
     ├── ok, confirm check ──▶ executed ──▶ confirmed   (when the check proves it)
     ├── permanent, or retries exhausted ───▶ failed
     └── unknown and not retryable ─────────▶ unknown   (to an operator)
```

The first `attempting` row of an effect opens its idempotency window. Every later attempt, including one made by a restarted runtime, is sent only while the action's `ttl`, measured from that row, is still open, and the attempt count is the number of such rows. Nothing about the window lives in a process. An effect whose window closes before an outcome is known is `unknown`, because a further send could execute it a second time at a target that has forgotten the key.

A `failed` effect keeps its claim, so no one retries it under a fresh key by accident, until a transaction deliberately supersedes it with `ctx.act(..., supersedes=failed)`. The new effect has `issue + 1`, hence a new idempotency key the target will not deduplicate away, and the failed one gives up its claim.

**Two things differ from a database commit.** The unit of commit is the effect, not the run. A run that declares a refund and an email has not declared an atomic write set: the email can commit while the refund waits on a budget, and a rollback between the two leaves one committed and one withdrawn. External systems offer no two-phase commit across a payment provider and a mail server, and the model says so. Second, the write's result reaches the transaction as a read. `await ctx.confirmed(handle)` reads `outcome:<effect_id>`, absent until a final state. When the outbox reaches `confirmed`, `failed`, `unknown` or `superseded`, the key appears, the run is rolled back, and the step re-executes with the outcome in its snapshot. A step learns that its own write happened the same way it learns anything else: by re-reading. There is no "resume after the await".

### 3.6 Predicted writes and nested cases

A committed refund changes `refunded_cents` in the payments system, and the CDC feed shows that change some seconds later. In between, every reader of that field would see a world the engine knows to be stale. An action may declare `Writes`: the field a view row will hold once the action has happened, as a function of its current value and the arguments. Declaring the effect reads the field's current value (a premise, so a change to it before admission rolls the run back) and computes the predicted post-value. At admission the prediction goes into `admitted_writes`, and the `overlay` view substitutes it for the world's value while the world still shows the snapshot value and an *observe window* is open. When the source catches up, or the window closes, the world wins again. The `unobserved` view flags a confirmed effect whose prediction the world never showed, which is the reconciliation alert a write-behind cache needs.

Before admission the prediction is visible only to the case's descendants, through the `visible` view. A child reading its parent's tentative write is reading an uncommitted value, and `depends` holds the child's effects and approvals until the effect behind that value commits. When several ancestors, or several steps of one ancestor, hold tentative writes of one key, the nearest ancestor's wins and a tie breaks on effect ID. That one order is used wherever a winner is selected, so the value a child is sent, the value its reads are validated against, and the effect it waits on are the same row. If the parent is rolled back, the write disappears and the child's read of it fails validation: a cascading abort, computed recursively inside `rollback`. The child case itself survives the rollback and is held until the parent's next decision, because withdrawing it at once would cancel it, and cancellation compensates everything it has committed. Children are nested transactions in the ordinary sense.

### 3.7 A committed write a re-execution no longer wants is compensated

No database lets a client un-commit. The engine does the next best thing, and the rule is mechanical.

A run's declarations are the full statement of what the (case, step) wants. An effect that is past the gate and that no live run declares is an **orphan**. Effects are shared across cases, so one step dropping an effect that another case still declares has withdrawn nothing, and the effect stays wanted. Once the last declarer has dropped it, every step that declared it and whose latest run is done gets a `revisit:<workflow>:<step>` case whose input lists the orphans, and the step's `revisit` handler runs. A pending run is still deciding, and nothing happens until it is done. The handler is a full step: its own read set, its own calls, its own effects through the same gate. It is a compensating transaction, and the engine's part ends at telling it what is unwanted. What "unwanted" means is the handler's decision. A recall for a shipment is one answer; doing nothing is another. Compensations are effects with business keys, so two handlers that agree on the recall produce one recall, and two that disagree produce a conflict for an operator.

Cancellation is the same path. A case whose row retracts has no live runs, so every committed effect of every step is an orphan at once.

This is a saga. The difference from the usual presentation is the trigger. A saga compensates when a later step throws. Here compensation is the diff between what is committed and what the latest valid run wants, computed as a view, with no exception anywhere.

### 3.8 The own-writes invariant

The model so far has one question left open: what a step sees of the keys its own effects change.

In a database transaction, read-your-writes is the obvious contract. The intuition does not carry over, because there is no "after" inside a step. A step that acted and awaited the outcome runs again from the top once the write has committed. If its snapshot showed the post-state, the step would not be reading its own uncommitted write within one execution. It would be evaluating its decision function at the state that decision produced. For "refund unless already refunded", or any "do X unless X is done", the second evaluation decides the opposite. The re-run stops declaring the effect, the effect becomes an orphan, and the compensating handler reverses it.

The trace for the running example, with an order of $400, a model that proposes $300, and a guard that refuses a refund above what remains refundable:

| Run | `refunded_cents` seen | Guard | Declares |
|---|---|---|---|
| 1 | 0 | 300 <= 400 - 0, passes | the refund, then pending on `outcome:` |
| gate | | | refund admitted and executed; overlay shows 30000 |
| 2 (naive) | 30000 | 300 > 400 - 300, fails | escalate, no refund: the refund is orphaned and reversed |

The engine therefore states one invariant and both halves of the system honor it:

> For every key in a run's read set, the value a re-run sees is the value validation compares the recorded read against.

Call that value the **effective value** of a key for a (case, step). It is the step's frozen value if it has one, else the nearest ancestor's tentative write, else `current`. One definition feeds the snapshot fetch, `rollback`, `due` and `depends`. A frozen key is never exempt from validation. Exempting it would let a run stand that read the live value in the instant between admission's recheck and the freeze being recorded, and such a run has withdrawn the effect on a value its next re-run can never see again. Comparing against the effective value rolls that run back and the re-run reads what it should.

The freeze itself: when a (case, step) becomes bound to an admitted effect, for every key the effect's `Writes` names, the engine records the value that step's run read, in an `own_reads` table keyed by (workflow, case, step, key). For the life of the case, that (case, step) reads the recorded value (the `frozen` view, earliest record wins) and is validated against it, so no change to the key rolls the step back. Everyone else sees the overlay, then the world. Because effects are shared, a step becomes bound in one of two ways: at admission, for every step whose run declares the effect, and when a run is recorded that declares an effect already past the gate. Each declarer freezes what its own run read, which is what it decided on. A frozen read consumes nothing provisional, so `depends` ignores an ancestor's tentative write that the freeze shadows. As an author reads the rule: your step re-decides whenever something it read changes, unless the change is one your own action declared it would make.

`Writes` also names tools. A balance is more often behind an API than a CDC feed, and a step that reads it through a tool with `fresh_for` and then refunds has the same hazard once the answer expires and the refetch shows less. `Writes(tool=get_balance)` says the action changes what that tool reports. It carries no prediction, since bystanders refetch on expiry anyway. For the declaring step, the recorded answers of that tool are frozen like a view field, and `open_calls` stops reopening the call on that step's behalf. Only an answered call freezes. A step that acts and then awaits the tool in the same run has read the answer as absent, and freezing absence would hide the answer forever. Its re-run with the answer is the run that freezes it.

Under the invariant, run 2 reads `refunded_cents = 0`, the guard passes, the same effect ID is declared again, `ctx.confirmed` returns, and the output is `refund`. It stays stable when CDC catches up to 30000, and when another case refunds the same order later.

What it costs. A step cannot read the post-state of its own action from the world, since it sees the pre-state; it derives the post-state from its arguments. The freeze is per field for that step and holds against every writer, so a step that refunded does not re-decide on a later change to `refunded_cents` caused by someone else. A second step of the same case still sees the live value, and a chargeback still reaches the step through `open_chargeback`, which the refund does not declare. A field or tool the action changes but does not declare reaches the step like any other input, and a decision resting on it reverses itself once the effect lands.

The name for the contract is read-your-snapshot, not read-your-writes. A transaction's reads are its inputs and its writes are its outputs, and in no OCC scheme does a transaction conflict with itself. Its writes reach it as outcomes, through `outcome:`, which is how it learns the commit happened.

### 3.9 The model in five sentences

A step run is a transaction: it reads a snapshot, the engine records what it read, and it declares what it wants. The engine validates the read set forever and re-executes the step when a read fails, replacing its declarations, which are provisional and withdrawn for free. Effects are external writes, so each commits through a gate, under a lock on its business key, after a settle window and whatever checks and budgets the action declares, and the step learns of the commit by reading its outcome. A committed effect that no live run declares any longer is compensated by a handler that is itself a transaction. A step never sees its own writes in the world: for keys its action declared it would change, it keeps reading what it decided on, and validation compares against that same value.

## 4 Programming model

The SDK is a Python library. Everything in it is declarative until a step runs: building a workflow, binding views, decorating actions and tools runs no user code. An `Endpoint` collects the declarations into a manifest and serves them over HTTP.

### 4.1 Declarations

```python
wf = Workflow("order_exception")
wf.cases("support.open_tickets", key="case_id")        # a row starts a case; its retraction cancels it
orders   = wf.view("support.orders",          key="order_id", columns=("total_cents", "tracking_no"))
payments = wf.view("payments.payment_state",  key="order_id", columns=("refunded_cents", "open_chargeback"))
policy   = wf.view("support.refund_policy",   key=None,       columns=("auto_limit_cents", "fraud_review_over_cents"))

fraud_review = Workflow("fraud_review")                 # cases come only from parents
signals = fraud_review.view("risk.customer_signals", key="customer_id",
                            columns=("chargebacks_90d", "account_age_days"))
```

A **view** binds a relation for point reads by key. Only the declared columns can ever be read, and each column read is one key, so a change to an undeclared or unread column of the row does not re-run anything.

A **tool** is an external read. Its body runs in the endpoint only when the case has no recorded answer for the call. Tools must be safe to repeat.

```python
@tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=await carrier.status(tracking_no))
```

An **action** is a side effect. The decorator names the business key fields, the settle window, the predicted writes, the idempotency class, the retry policy and an optional budget. The body receives the arguments and an idempotency key to pass to the target.

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        writes=[Writes(view=payments, key_arg="order_id", field="refunded_cents",
                       value=lambda current, r: (current or 0) + r.amount_cents)],
        idempotency=Idempotent(ttl=timedelta(hours=24)),
        retry=Retry(max_attempts=5, backoff=timedelta(seconds=1)))
async def refund(args: Refund, idempotency_key: str) -> None:
    await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)

@action("email.send", key=("case_id", "purpose"), settle=timedelta(seconds=1), idempotency=NotIdempotent())
async def send_email(args: Email, idempotency_key: str) -> None:
    await mail.send(args.customer_id, args.body)
```

The body classifies its own failures by raising `RetryableError`, `PermanentError` or `OutcomeUnknownError`. Any other exception is classified by the idempotency class: retryable for `Idempotent`, unknown for `NotIdempotent`.

### 4.2 Steps: the running example

```python
@wf.step
async def triage(ctx: Ctx, ticket: Ticket) -> Evidence:
    order = need(ctx.read(orders, ticket.order_id, into=Order), f"order {ticket.order_id}")
    # Independent calls in one round: the model and the carrier are asked in parallel.
    intent, tracking = await ctx.all(
        ctx.model(classify_prompt(ticket), output=Intent),
        ctx.tool(track, order.tracking_no, fresh_for=timedelta(minutes=10)) if order.tracking_no else None,
    )
    return Evidence(order_id=ticket.order_id, customer_id=ticket.customer_id, total_cents=order.total_cents,
                    intent=intent, tracking=tracking.status if tracking else None)


def guard(remedy: Remedy, ev: Evidence, pay: Payment) -> Remedy:
    """Invariants the model is never trusted with, applied to model output and human edits alike."""
    if remedy.kind == "refund" and pay.open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    if remedy.kind == "refund" and remedy.amount_cents > ev.total_cents - pay.refunded_cents:
        return Remedy(kind="escalate", rationale="exceeds what remains refundable")
    return remedy


@wf.step(after=triage)
async def resolve(ctx: Ctx, ev: Evidence) -> Remedy:
    pay = need(ctx.read(payments, ev.order_id, into=Payment), f"payment state of {ev.order_id}")
    rules = need(ctx.read(policy, into=Policy), "refund policy")
    remedy = guard(await ctx.model(decide_prompt(ev.intent, ev.tracking), output=Remedy), ev, pay)

    # Large refunds get a fraud review: a child case keyed by customer, shared by that customer's tickets.
    if remedy.kind == "refund" and remedy.amount_cents > rules.fraud_review_over_cents:
        verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                                  output=FraudVerdict)
        if verdict.risk != "low":
            remedy = Remedy(kind="escalate", rationale=f"fraud review: {verdict.risk}")

    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome == "edited":
            remedy = guard(Remedy.model_validate(decision.edited), ev, pay)
        elif decision.outcome != "approved":
            remedy = Remedy(kind="reply_only", rationale=decision.note or "a reviewer declined the refund")

    if remedy.kind == "refund":
        try:
            await ctx.confirmed(ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents)))
        except EffectFailedError as e:
            remedy = Remedy(kind="escalate", rationale=f"the payment provider refused the refund: {e}")
    elif remedy.kind == "reship":
        await ctx.confirmed(ctx.act(reship, Reship(order_id=ev.order_id)))
    return remedy


@wf.step(after=resolve)
async def reply(ctx: Ctx, remedy: Remedy) -> Remedy:
    who = need(ctx.case(into=Contact), "ticket")
    body = await ctx.model(f"Write a short reply. channel={who.channel} remedy={remedy.kind} why={remedy.rationale}")
    await ctx.confirmed(ctx.act(send_email, Email(case_id=ctx.key, purpose="resolution",
                                                  customer_id=who.customer_id, body=body)))
    ctx.finish()
    return remedy
```

Three things to notice. The code is straight-line Python with ordinary control flow; it may branch on anything it read and may change between versions. The second guard clause reads `refunded_cents`, which the refund itself changes; it is correct because the refund action declares that write (Section 3.8). And nothing in the step says "when the chargeback flag changes, do this". The step read `open_chargeback`, so it re-runs when it changes.

Prompts are memo keys. A model call is replayed only while its prompt is unchanged, so each prompt holds only what the answer should depend on. `decide_prompt` takes the intent and the tracking status, not the whole evidence object.

### 4.3 The context API

| Call | Returns | Reads |
|---|---|---|
| `ctx.read(view, key, into=T)` | a typed row or `None`, at once | one `row:` key per field |
| `ctx.case(into=T)` | the case row | the case relation's columns |
| `ctx.events(name)` | every payload sent under `name`, oldest first | `events:` |
| `ctx.model(prompt, output=T)` | awaitable `T` | `result:<fp>`; emits a call if unanswered |
| `ctx.tool(tool, *args, fresh_for=)` | awaitable result | `result:<fp>`; emits a call if unanswered or expired |
| `ctx.approval(name, show=, material=, queue=, timeout=)` | awaitable `Decision` | `result:<fp>`, or a `race:` key with a timeout |
| `ctx.child(workflow, key, input, output=T)` | awaitable child result | `result:case:`; declares the child |
| `ctx.sleep(duration, name=)` | awaitable | `after:`, with the deadline fixed on first run |
| `ctx.sleep_until(when, name=)` | awaitable | `after:`, with the deadline from data |
| `ctx.act(action, args, supersedes=)` | an `EffectHandle`, at once | the `Writes` base fields; declares the effect |
| `ctx.confirmed(handle, timeout=)` | awaitable handle | `outcome:`, or a `race:` key with a timeout |
| `ctx.all(*pendings)` | awaitable tuple | every item, in one round |
| `ctx.finish()` | asks to end the case when the step returns, once the run is accepted | |
| `ctx.now`, `ctx.key`, `ctx.reason` | `read_at` as a datetime, the case ID, why the step runs | |

Awaiting a `Pending` is what records its emission and looks its key up. If the key is present, the value is returned; if absent, the round ends as `pending`; if unknown to the snapshot, the round ends as `needs`. `ctx.all` looks up every item before raising, so independent reads and calls cost one round together. Suspension and `needs` are `BaseException` subclasses, so `except Exception` in user code cannot swallow them. A `Pending` that is created and never awaited fails the run, since it would otherwise do nothing silently.

### 4.4 A worked trace

Steps `triage -> resolve -> reply`; `t0` is when the ticket appears.

1. **Ticket arrives.** `due` shows `case-3/triage` with reason `new case`. The runtime warms the snapshot with the case-row keys at `read_at = t0`.
2. **`triage`, rounds 1 to 3.** Round 1 reads `row:support.orders/o-3/total_cents`, which the snapshot lacks: `needs`. Round 2 reaches `ctx.model(...)` and `result:7c1e` is unknown: `needs` again. Round 3 sends it as absent. Response: `pending`, with `calls = [7c1e]` and a read of `result:7c1e`. The runtime records run v1.
3. **`open_calls`** lists `7c1e`. The runtime calls the model backend and inserts the answer. `result:7c1e` now has a value, so v1 is rolled back and `triage` is due with reason `read result:7c1e`.
4. **`triage` re-runs.** The warm snapshot already holds every key, so one round returns `done`.
5. **`resolve` becomes due** (`output:.../triage` is present and `resolve` has no run). It reads payments and policy, gets a $300 remedy from the model, and reaches `ctx.approval(..., timeout=4h)`. Response: `pending`, with an approval and a `race:` read with `fire_at = t + 4h`. The request appears in the `approvals` view.
6. **Chargeback.** `open_chargeback` turns true, so `resolve` is due with reason `read row:payments.payment_state/o-3/open_chargeback`. The request carries the earlier deadline in `timers`. `guard` turns the remedy into `reply_only`, the step no longer reaches `ctx.approval`, and the response is `done` with no approvals. The request leaves the queue. The model call was a ledger hit.
7. **`reply` becomes due.** It calls the model for the body, then `ctx.act(send_email, ...)` and `await ctx.confirmed(...)`. Response: `pending`, with one effect and a read of `outcome:e51`. The runtime sets `ready_at = read_at + settle`.
8. **The gate.** After the settle window `e51` is in `eligible`. The runtime reserves, rechecks, writes `attempting`, `POST /act` returns `ok`, and it writes `confirmed`. `outcome:e51` appears, `reply` is rolled back and re-runs.
9. **`reply` re-runs.** `ctx.confirmed` is a hit, the step calls `ctx.finish()`. Response: `done`, `finished: true`. The runtime records the run with its reads live. `finishing` offers it, the runtime rechecks that it is not rolled back and records the acceptance. The case is finished.

### 4.5 Handlers and checks

```python
@shipping.revisit(decide)
async def undo(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall, Recall(order_id=e.args.order_id))

@shipping.on_effect_failed(ship)
async def retry_once(ctx: Ctx, effect: FailedEffect[Shipment]) -> None:
    if effect.issue == 0:
        ctx.act(ship, effect.args, supersedes=effect)

@payout.hold_while
def bank_down(ctx: Ctx, args: Payout) -> bool:
    row = ctx.read(health, "bank", fields=("healthy",))
    return row is None or not row.healthy          # fails closed

@payout.confirm_when
def receipt_settled(ctx: Ctx, args: Payout, attempt: Attempt) -> bool:
    row = ctx.read(receipts, attempt.idempotency_key, fields=("status",))
    return row is not None and row.status == "settled"
```

Each of these is a virtual workflow with one step, derived by the SDK and listed in the manifest. `revisit:<wf>:<step>` and `failed:<wf>:<action>` are full steps. `confirm:<action>` and `hold:<action>` are checks: their cases are effects, their input is `{effect_id, args}`, their output is a bool, and they may only read.

### 4.6 The client

Application code talks to the engine with plain SQL, wrapped by a small `Client`: `start` and `cancel` a case, `send` an event, read a `result`, list `approvals` by queue and `respond`, `pause` and `resume` an action, `resolve_conflict`, and set a `rollout` of code versions. Every write is visible to the runtime as soon as Materialize ingests it, and none of these calls waits for the workflow to react.

## 5 System design

### 5.1 Architecture

```
  source systems ──CDC──▶ ┌──────────────────────────────────────────┐
  (orders, payments, ...) │ Materialize                               │
                          │   tables:  runs intents calls results    │
  Client (SQL) ──────────▶│            outbox admitted_writes ...     │
                          │   views:   world current rollback due    │
                          │            versions admissible eligible  │
                          │            orphans approvals held ...    │
                          └───┬─────────────────────────────┬────────┘
                   SUBSCRIBE  │ due, open_calls, eligible,   │ INSERT
                              │ proven, finishing            │
                          ┌───▼─────────────────────────────┴────────┐
                          │ runtime (one per engine schema)          │
                          │   Invoker   Caller   Effects   maintain  │
                          └───┬───────────┬──────────┬───────────────┘
                 POST /invoke │  POST /tool│          │ POST /act        model backends
                          ┌───▼───────────▼──────────▼───────────────┐
                          │ endpoints (stateless HTTP, one per code   │
                          │ version): workflow, tool and action code │
                          └──────────────────────────────────────────┘
```

Three kinds of process exist. **Materialize** holds all durable state and every decision. The **runtime** is the only process that connects to Materialize; it subscribes to five views and moves rows. **Endpoints** host user code behind HTTP, hold no state between requests, and never connect to Materialize. One runtime can talk to many endpoints, each serving one code version of a set of workflows.

### 5.2 Durable state: insert-only tables

The engine's state is a small set of tables, all insert-only. Rows are never updated; views read the newest row per identity, and maintenance deletes rows no view can see.

| Table | One row per |
|---|---|
| `runs` | run: (workflow, case, step, version, status, finished, output, approvals, read_at) |
| `intents` | thing a run read or declared: kind `read` (key, value seen or NULL), `write` (predicted value), `effect` (action, key, args, issue, supersedes, ready_at), `child` |
| `calls`, `results` | model or tool request by fingerprint, and each answer (with `expires_at` for `fresh_for`) |
| `started`, `events` | case started from code; event sent to a case |
| `outbox` | effect state transition |
| `admitted_writes` | predicted write copied at admission, with the snapshot it was based on and `observe_until` |
| `own_reads` | value a declaring (case, step) read of a field its admitted effect writes, or an answered tool it changes (Section 3.8) |
| `finishes` | accepted finish of a case, naming the run |
| `wants` | key a (case, step) learned it needs, in a transaction that did not end in a recorded run (Section 5.5) |
| `approval_responses` | reviewer's answer |
| `pauses`, `conflict_resolutions`, `rollout` | operator input |
| `logs` | `ctx.log` entry, written with the run |

### 5.3 The engine as views

The views are organized in layers; each file reads only the ones before it. Below are representative definitions, trimmed of escaping and some columns.

**The world as keys.** One generated arm per (relation, column) any workflow may read, plus case inputs and events.

```sql
CREATE VIEW world AS
          SELECT 'row:payments.payment_state/' || order_id || '/refunded_cents' AS key,
                 coalesce(to_jsonb(refunded_cents), 'null'::jsonb) AS val
          FROM payments.payment_state WHERE order_id IS NOT NULL
UNION ALL ... one arm per declared column ...
UNION ALL SELECT 'input:' || workflow || '/' || case_id, input FROM cases WHERE input IS NOT NULL
UNION ALL SELECT 'events:' || workflow || '/' || case_id || '/' || name, jsonb_agg(payload ORDER BY at)
          FROM events GROUP BY workflow, case_id, name;
```

**Which cases exist** is a `WITH MUTUALLY RECURSIVE` view over two relations. `found` is the union of case-relation rows, `started` rows, `child` intents of a `latest_run`, and the revisit, failed, confirm and hold cases derived from the outbox. `latest_run` is the newest done or pending run of each step of a found case. A child exists only while its parent's newest done or pending run declares it, so a parent's failed or rolled-back re-run leaves the child in place and held.

**Every key's current value.** `current_base` unions the world (with the overlay substituted), call results, approval answers, timers as temporal filters, effect outcomes, step outputs, child results and orphan lists. `current` adds race keys.

```sql
CREATE VIEW current_base AS
          SELECT w.key, w.val, NULL::mz_timestamp AS since
          FROM world w WHERE NOT EXISTS (SELECT FROM overlay o WHERE o.key = w.key)
UNION ALL SELECT o.key, o.val, o.admitted_at FROM overlay o
UNION ALL SELECT 'result:' || fingerprint, jsonb_build_object('result', result, 'error', error), at
          FROM latest_results
UNION ALL SELECT DISTINCT i.key, jsonb_build_object('fired_at', i.fire_at), i.fire_at
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'after:%' AND mz_now() >= i.fire_at      -- a timer
UNION ALL SELECT 'outcome:' || s.effect_id, to_jsonb(s.state), es.at
          FROM effect_status s LEFT JOIN effect_state es USING (effect_id)
          WHERE s.state IN ('confirmed', 'failed', 'unknown', 'superseded')
UNION ALL ...;
```

The timer arm is the whole timer implementation. There is no scheduler. At `fire_at`, Materialize's temporal filter adds the row, `current` changes, the recorded absent read no longer matches, and the step is due. `current` adds the race keys: the raced key's value if its `since` precedes `fire_at`, else `{"timed_out": true}` once `mz_now()` reaches it.

**Validation.** `rollback` compares every live read against its effective value: the value frozen for that (case, step) if there is one, else the nearest ancestor's uncommitted write of that key, else `current`. Rolling back a run withdraws its writes, which can roll back its descendants, hence the recursion. Presence of a frozen row, not a non-null value, selects the frozen arm, since a frozen absence must win over a present current value.

```sql
CREATE VIEW rollback AS
WITH MUTUALLY RECURSIVE
    uncommitted (run_id text, workflow text, case_id text, key text, val jsonb, effect text) AS (
        SELECT i.run_id, i.workflow, i.case_id, i.key, i.val, i.ref
        FROM live_intents i
        WHERE i.kind = 'write'
          AND NOT EXISTS (SELECT FROM rolled_back r WHERE r.run_id = i.run_id)
          AND NOT EXISTS (SELECT FROM admitted_writes a WHERE a.effect_id = i.ref)
    ),
    prior (run_id text, key text, val jsonb) AS (   -- the nearest ancestor's tentative write, one order everywhere
        SELECT DISTINCT ON (rd.run_id, rd.key) rd.run_id, rd.key, t.val
        FROM live_intents rd
        JOIN ancestors a ON a.workflow = rd.workflow AND a.case_id = rd.case_id
        JOIN uncommitted t ON t.key = rd.key AND t.workflow = a.anc_workflow AND t.case_id = a.anc_case
        WHERE rd.kind = 'read'
        ORDER BY rd.run_id, rd.key, a.depth, t.effect
    ),
    rolled_back (run_id text) AS (
        SELECT DISTINCT rd.run_id
        FROM live_intents rd
        LEFT JOIN frozen f ON (f.workflow, f.case_id, f.step, f.key) = (rd.workflow, rd.case_id, rd.step, rd.key)
        LEFT JOIN prior p ON p.run_id = rd.run_id AND p.key = rd.key
        LEFT JOIN current cur ON cur.key = rd.key
        WHERE rd.kind = 'read'
          AND (CASE WHEN f.key IS NOT NULL THEN f.val
                    WHEN p.run_id IS NOT NULL THEN p.val
                    ELSE cur.val END) IS DISTINCT FROM rd.val
    )
SELECT run_id FROM rolled_back;

CREATE VIEW valid_intents AS
SELECT i.* FROM live_intents i WHERE NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = i.run_id);
```

**Finishing.** A finishing run's reads count until a `finishes` row names it. `finishing` lists the latest done runs with `finished` set, no `finishes` row, and no `rollback` row, which is what the runtime may accept. A rolled-back finish never appears there and is superseded by the re-run.

```sql
CREATE VIEW finished AS
SELECT DISTINCT l.workflow, l.case_id FROM latest l JOIN finishes f USING (run_id) WHERE l.finished;
```

**Scheduling.** `due` is the runtime's work queue: a root step that never ran, a later step whose upstream has an output, or a rolled-back run, minus finished cases, cases waiting on an ancestor, and steps blocked on an upstream re-decision.

```sql
CREATE VIEW due AS
SELECT d.* FROM (
    SELECT DISTINCT ON (workflow, case_id, step) workflow, case_id, step, reason FROM (
        ... 'new case' and 'after <step>' arms ...
        UNION ALL
        SELECT l.workflow, l.case_id, l.step, 'read ' || rd.key     -- the first read that changed
        FROM rollback rb JOIN latest l USING (run_id)
        JOIN intents rd ON rd.run_id = rb.run_id AND rd.kind = 'read'
        LEFT JOIN frozen f ON (f.workflow, f.case_id, f.step, f.key) = (l.workflow, l.case_id, l.step, rd.key)
        LEFT JOIN visible v ON (v.workflow, v.case_id, v.key) = (l.workflow, l.case_id, rd.key)
        LEFT JOIN current cur ON cur.key = rd.key
        WHERE (CASE WHEN f.key IS NOT NULL THEN f.val WHEN v.key IS NOT NULL THEN v.val ELSE cur.val END)
              IS DISTINCT FROM rd.val
    ) arms ORDER BY workflow, case_id, step, reason
) d
WHERE NOT EXISTS (SELECT FROM finished f WHERE (f.workflow, f.case_id) = (d.workflow, d.case_id))
  AND NOT EXISTS (SELECT FROM waiting_on_ancestor w WHERE (w.workflow, w.case_id) = (d.workflow, d.case_id))
  AND NOT EXISTS (SELECT FROM step_blocked b WHERE (b.workflow, b.case_id, b.step) = (d.workflow, d.case_id, d.step));
```

**The gate.** `versions` groups valid effect intents by (effect ID, action, key, args), with the settle window as `min(ready_at)` over emitters. Budget use is a temporal filter over past admissions, so held effects drain on their own.

```sql
CREATE VIEW candidates AS      -- the only version of its key, or the one an operator chose
SELECT v.* FROM versions v JOIN wanted w USING (action, key)
WHERE (w.versions = 1 AND NOT EXISTS (SELECT FROM conflict_resolutions r WHERE (r.action, r.key) = (v.action, v.key)))
   OR EXISTS (SELECT FROM conflict_resolutions r WHERE r.effect_id = v.effect_id);

CREATE VIEW admissible AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow
FROM candidates c
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (SELECT FROM valid_intents i JOIN pauses p ON p.action IN (c.action, '*')
                  WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (SELECT FROM valid_intents i JOIN depends d USING (run_id)
                  WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (SELECT FROM valid_intents i JOIN step_blocked b
                    ON (b.workflow, b.case_id, b.step) = (i.workflow, i.case_id, i.step)
                  WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (SELECT FROM valid_intents i JOIN waiting_on_ancestor w
                    ON (w.workflow, w.case_id) = (i.workflow, i.case_id)
                  WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (SELECT FROM checked_actions k WHERE k.action = c.action AND k.kind = 'hold'
                  AND NOT EXISTS (SELECT FROM hold_clear h WHERE h.effect_id = c.effect_id))
  AND NOT EXISTS (SELECT FROM over_budget o WHERE o.effect_id = c.effect_id);

CREATE VIEW eligible AS        -- what the runtime may try to reserve
SELECT a.* FROM admissible a
WHERE NOT EXISTS (SELECT FROM claims k WHERE (k.action, k.key) = (a.action, a.key));

CREATE VIEW clear_to_run AS    -- what a reservation may proceed on: no other holder of the key
SELECT a.* FROM admissible a
WHERE NOT EXISTS (SELECT FROM claim_holders h
                  WHERE (h.action, h.key) = (a.action, a.key) AND h.effect_id <> a.effect_id);
```

`admissible` deliberately ignores claims, so the runtime's recheck after its own reservation is not blocked by that reservation. `clear_to_run` restores the one claim that matters at the recheck: another effect's. The `held` view explains, for every wanted key not yet claimed, the first reason it is not admitted (`conflict`, `waiting on an ancestor's write`, `waiting on an ancestor's re-decision`, `held by hold_while`, `over budget`, `settling or paused`).

**Compensation detection.** An orphan is an effect past the gate that no live run declares.

```sql
CREATE VIEW orphans AS
SELECT s.* FROM effect_state s
WHERE s.state IN ('admitted', 'attempting', 'executed', 'confirmed')
  AND NOT EXISTS (SELECT FROM live_intents i WHERE i.kind = 'effect' AND i.ref = s.effect_id);
```

The `revisit:<wf>:<step>` arm of `cases` restates this condition inside the recursion, groups orphans per (case, step) that declared them, for steps with a handler whose latest run is done, and builds the handler's input. The handler's case exists exactly while there are orphans to hand it.

**Own writes.** The freeze is a small relation, joined by key into `rollback`, `due` and `depends`, and laid over everything else by the runtime's snapshot fetch.

```sql
CREATE VIEW frozen AS
SELECT DISTINCT ON (workflow, case_id, step, key) workflow, case_id, step, key, val
FROM own_reads JOIN cases USING (workflow, case_id)
ORDER BY workflow, case_id, step, key, at, effect_id;      -- the earliest record wins
```

`depends` joins each valid read to `visible` on (case, key) and takes the writer's effect, skipping reads the step has a frozen row for, so a run waits only on the effect behind the value it was actually sent.

### 5.4 Why views

Expressing the engine as incrementally maintained views is the central systems decision, for five reasons.

**One definition, evaluated continuously.** "Is this run still valid" is a join of recorded reads with current values. Written once as `rollback`, it is evaluated for every live run on every change to any input, by the dataflow, at the cost of the change rather than the cost of the scan. A scheduler that polled would either scan everything or maintain its own indexes of who-read-what; the view *is* that index.

**Time is data.** Timers, settle windows, observe windows, budget windows, lease expiry and `fresh_for` expiry are all `mz_now()` predicates. Each becomes true at its instant and propagates. The runtime has no timer wheel and no cron. A restart loses no deadline because no deadline lives in a process.

**Consistency comes from the database.** Every view is consistent as of one logical timestamp, and every runtime read is strictly serializable with respect to every write. The reserve-then-recheck admission relies on exactly this: a read of `clear_to_run` issued strictly after the `admitted` insert sees every invalidation and every competing reservation committed before it. The acceptance of a finish relies on it the same way. The `rollback` recursion gives cascading abort across nested cases for free, and the mutually recursive `cases` view makes a child's existence depend on its parent's live declaration without any process tracking it.

**The runtime is thin and restartable.** It subscribes to `due`, `open_calls`, `eligible`, `proven` and `finishing`, and for each row does one bounded thing, writing its result back as inserts. It holds no state that matters. Any of its loops may die and restart; the views still say what is due.

**Operators get the engine's reasoning as queries.** What is due and why, what is held and why, what conflicts, what is orphaned, which predictions the world never showed, which effects are stuck: each is a view, queryable with any SQL client, exact as of a timestamp.

### 5.5 Runtime loops

The runtime runs five subscription loops and a maintenance timer.

```
due         -> Invoker   run one step of one case, record the run
open_calls  -> Caller    answer a model or tool call, record the result
eligible    -> Effects   reserve, recheck, execute an effect, record outbox rows
proven      -> Effects   record `confirmed` for an executed effect its check has proven
finishing   -> Finisher  recheck a finishing run, record its acceptance
```

**Watching.** A `Watcher` holds `SUBSCRIBE (<select>) WITH (PROGRESS)` on its own connection and keeps the view's rows in memory, applying updates only once a progress message closes their timestamp, so the in-memory view is always a consistent snapshot at `frontier - 1`. A `WorkQueue` hands each row to a handler, at most once in flight per row key, with bounded concurrency and exponential backoff on failure. When a handler finishes, the queue reads the logical time after its writes and does not offer that row again until the watcher's frontier has passed it. Otherwise a row whose work just completed would be dispatched again before the subscription caught up with the work's own writes. Work that waited for a slot after its row left the view is dropped. A handler must therefore leave its row's view or be safe to repeat; every handler does the former.

**Invoking.** For a due (workflow, case, step) the `Invoker` opens a read transaction, takes `read_at`, and warms the snapshot with the step's input keys, every key the previous run of this (case, step) read, and every key an earlier transaction of this (case, step) learned and persisted in `wants`, each at its effective value: `current`, then `visible` (the nearest ancestor's tentative writes), then `frozen` (this step's own reads). It carries the previous run's timer deadlines and effect `ready_at` values. It then runs the round loop:

```
runtime                                         endpoint
   │ BEGIN read txn; read_at := mz_now()            │
   │ fetch warm keys at read_at                     │
   │──── invoke(round=1, snapshot) ───────────────▶ │ run step from the top
   │◀─── needs(missing=[k1,k2]) ──────────────────── │ touched k1 (unknown)
   │ fetch k1,k2 at read_at                         │
   │──── invoke(round=2, snapshot ∪ {k1,k2}) ─────▶ │ run step from the top
   │◀─── pending | done | failed ─────────────────── │
   │ COMMIT read txn                                │
   │ write txn: runs + intents + calls + logs       │
```

Every response is verified before it is used, `needs` included: fingerprints and effect IDs are recomputed from the request, a `needs` must name only keys the snapshot lacks and read only keys it holds, and a violation records nothing and backs the case off. Within one `read_at` there is no round limit. The loop is a fixed point over the key set: a step that is a function of its snapshot reads on round `i + 1` every key it demanded on round `i`, and the runtime checks exactly that. A step that fails the check is recorded `failed` with type `NondeterminismError`, which re-runs it only when an input changes. A snapshot past `max_keys` is recorded `failed` with type `ReadSetTooLarge` and no reads, for an operator.

The read transaction is held for at most `max_hold` (five seconds). When the hold runs out, or the endpoint or the database fails mid-loop, the invoker closes the transaction, persists every key learned from verified rounds into `wants`, and returns or raises. No run is recorded, the case is still due, and the next dispatch warms from `wants` at a fresh `read_at`. Discovery survives restarts and retries, and a chain of data-dependent reads of any finite length converges across as many transactions as it needs, provided the keys a step demands depend on the values it read and not on `read_at` itself. A step whose call identities include `ctx.now` demands a new key in every transaction. The invoker counts persisted keys a transaction neither reads nor demands and, past `max_dead_keys`, records `failed` with type `ReadSetUnstable`, naming them.

The recorded run's `ready_at` for an effect is carried from the previous run if it declared the same effect ID, else `read_at + settle`. A recorded run that declares an effect already past the gate also records this step's freeze of that effect's keys (Section 3.8).

**Calling.** The `Caller` answers model calls on the runtime's configured backends (validating structured output against the request's JSON schema and recording a schema violation as the call's error) and tool calls on the endpoint declaring the tool, with the tool's retry policy. A call stays in `open_calls` until a result lands, so a crash between making the call and recording its answer makes the call again.

**Admitting.** The `Effects` loop performs the reserve-then-recheck protocol of Section 3.5, keyed by (action, key) so that two versions of one key are never in flight together, and serializing admissions under one budget so that two concurrent rechecks do not each count the other's reservation. Before every `/act` request it reads the effect's attempt history from the outbox, sends only while the idempotency window measured from the first `attempting` row is open and attempts remain, writes `attempting`, and classifies the outcome per the table in Section 6.

**Finishing.** The `Finisher` rechecks that a run offered by `finishing` is still there, in a strictly later read, and records its acceptance in `finishes`.

**Maintenance** runs every few minutes and executes the deletes of Section 5.8.

### 5.6 The endpoint protocol

The endpoint serves five routes. `GET /manifest` returns the declarations; `POST /invoke` runs one round of one step; `POST /tool` and `POST /act` run a tool or action body; `GET /healthz` answers liveness. Requests carry a protocol version header and a shared bearer secret.

**Manifest.** The manifest lists workflows (case relation, steps, views with their keys and columns, and which actions, tools and children each uses), actions (key fields, args schema, settle, writes, idempotency, retry, budget) and tools, plus the virtual check and handler workflows. `mz-agents deploy` generates the engine's DDL from the union of the manifests of every live code version.

**Invoke.** The request carries the workflow, case, step, reason, `read_at`, the snapshot (`values` for present keys, `absent` for absent ones; a key in neither is unknown), the carried `timers`, and the model alias map. The response carries a status (`needs`, `pending`, `done`, `failed`), the reads (keys only, with `fire_at` and `ref` on timed and race reads, and present on `needs` too), unanswered calls, approvals, effects, predicted writes, children, the output, `finished`, an error, and log entries. The endpoint never sees `ready_at`, budgets, pauses or conflicts.

**Values and identity.** Values are JSON exactly as Materialize's `jsonb` renders them, with numbers parsed as arbitrary-precision decimals, so a predicted write built from a `numeric` equals what Materialize will hold. Identities are hashes over canonical JSON (RFC 8785 [12]): `H(tag, doc)` is the first 32 hex characters of `sha256(JCS([tag, 0, doc]))`, where the tag separates kinds of identity and `0` is the protocol version. A conformance vector file lets an SDK in any language check its hashing.

**Act.** `POST /act` carries the action, effect ID, idempotency key (equal to the effect ID), arguments and attempt number. The response is `ok` with a result, or an error classified `retryable`, `permanent` or `unknown`.

### 5.7 Recovery

Nothing the runtime holds in memory is needed to recover. On start it loads manifests, then finishes effects a previous runtime left mid-flight: an `admitted` reservation is rechecked against `clear_to_run` and then executed or released; an `attempting` effect may have run, so an idempotent action is retried with the same idempotency key while the window measured from its first `attempting` row is open, and otherwise, or for any other idempotency class, it is recorded `unknown` for an operator. Then the loops start, and the views say what is due, open, eligible and finishing as of now. An invocation that was in flight recorded nothing beyond the keys it had persisted, so the case is still due and warms from them. A call that was in flight is still open. A finish whose acceptance was in flight is still in `finishing`. A timer that fired during the outage is present in `current` the moment the subscription starts.

### 5.8 Maintenance

Because tables are insert-only, maintenance is a set of deletes of rows no view can see, each derived from a view. Superseded runs and their intents are deleted (`stale_runs` keeps the latest run per (case, step), the latest done run that supplies the step's output, and any run that declared an effect now past the gate for a step with a revisit handler, since the revisit case is found through that run's intents). Results replaced by a newer result for the same call are deleted. Reads and writes of finished cases' latest runs are deleted once every effect they declare has its key claimed; effect intents stay so `orphans` can tell an effect the case still declares from one nothing declares. The call ledger, logs and events of cases finished over seven days ago are deleted. Predicted writes whose observe window closed over a day ago, `own_reads` and `wants` of cases that no longer exist, `wants` subsumed by a later recorded run, and `finishes` of runs that no longer exist, are deleted. Maintenance may run at any moment without changing any outcome, and the simulation tests run it every 300 ms to check that.

### 5.9 Code versions

Each endpoint serves one code version. A `rollout` row per workflow names the live version, an optional canary and its percentage, and whether the rollout is draining. The `assigned_version` view assigns each case a version, and the runtime reads the assignment as a key the run depends on, so changing the rollout re-runs affected steps on the new version. Every `/invoke` carries its code version, and an endpoint serving a different one refuses the request. There is no history to version: a new code version re-executes against the same snapshot and declares whatever it now wants, and anything it stops wanting is withdrawn or compensated by the ordinary rule.

## 6 Correctness

### 6.1 Assumptions

1. **Materialize provides strict serializability** for the runtime's reads and writes, consistent views as of a logical timestamp, and exact `SUBSCRIBE` progress.
2. **One runtime per engine schema.** Admission's reserve-then-recheck assumes no concurrent admitter. The recheck does confirm that no other effect holds the key, so stale work in the one runtime's own queue is safe, but two runtimes could each reserve one key and each release on seeing the other, or each pass a recheck issued before the other's reservation.
3. **Steps are functions of their inputs.** User code does no I/O outside `ctx`, reads no clock but `ctx.now`, and uses no randomness. The SDK enforces what it can (suspension as `BaseException`, access checks on views and columns, refusal of values with no canonical form) and documents the rest. For discovery to converge, the keys a step demands must depend on the values it read and not on `read_at`: a request built from `ctx.now` is a different call on every run, and a step that cannot finish within one hold with such a key never converges. The runtime fails such a step rather than running forever.
4. **Tools are safe to repeat.** A tool call may be made more than once.
5. **Action bodies classify their failures honestly**, and an `Idempotent` action's target deduplicates by idempotency key for at least the declared `ttl`.
6. **The world's rows reach Materialize** eventually, through CDC or writes; lag is tolerated, not assumed away.

### 6.2 Guarantees

**Determinism of a round.** The same invocation request produces the same response. The runtime may retry any `/invoke` freely, and a round that reports `needs` records nothing but the keys it named.

**Recorded reads are exact.** A recorded read value is the text of the key's effective value (`frozen`, `visible` or `current`) at `read_at`, since the runtime fills values from the snapshot it sent. Validation compares the recorded read against the same effective value, so it compares like with like, and there is no serialization round trip through user code that could lose a digit.

**No lost invalidation.** A run is recorded after its read transaction closes. Any input change committed after `read_at` makes the recorded run invalid at the moment it is recorded, since `rollback` is evaluated over the recorded reads against current values, and a finishing run's reads keep counting until its acceptance. There is no window in which a change can be missed, except the one named under what is not guaranteed: a change committed after the acceptance recheck of a finishing run, which the model treats as a change after the case ended.

**Convergence of discovery.** Within one `read_at` every verified `needs` round adds a key, and a step that demands a key it does not read on replay is recorded `failed`. Across transactions the persisted key set grows, so a step whose demanded keys are a function of the values it read reaches a recorded run after finitely many dispatches, whatever its read set's size, up to `max_keys`. A step whose demanded keys depend on `read_at` is recorded `failed` after `max_dead_keys` unused keys rather than dispatched forever.

**Reactivity.** While a case is unfinished, a change to any key read by the latest run of a step re-runs that step, except for keys frozen for that step by its own admitted effects. A change to a key no run reads re-runs nothing.

**Effects: at most one admission per effect ID; at least one attempt per admitted effect.** An effect ID is admitted at most once: the outbox claim on its (action, key) is held from reservation, and the recheck rejects a reservation whose effect is no longer admissible or whose key another effect holds. Two versions of one key therefore never both run under one runtime, whatever order the runtime's queue delivers them in. Once admitted and past the recheck, the effect reaches a final state: the runtime attempts it, and recovery re-attempts or marks it `unknown` after a crash. Per *attempt*, the semantics depend on the idempotency class:

| Outcome of an attempt | `Idempotent` | `NotIdempotent` |
|---|---|---|
| `ok` | `confirmed`, or `executed` with a confirm check | same |
| `retryable` | retried with the same key up to `max_attempts`, then `failed` | same |
| `permanent` | `failed` | `failed` |
| `unknown`, transport error, timeout, or crash mid-attempt | retried with the same key while `ttl`, measured from the first `attempting` row in the outbox, is open, then `unknown` | `unknown`, to an operator |

So an `Idempotent` action is executed at least once per admitted effect and deduplicated by the target to once, because no attempt is sent outside the window the target promised, and the window is measured from durable state rather than from any process's clock. A `NotIdempotent` action is attempted at most once past any uncertainty, and uncertainty is surfaced rather than resolved by guessing.

**Deduplication across cases.** Equal (action, key, args, issue) from any number of cases is one effect and commits once.

**No last-writer-wins on an external key.** Two versions of one key commit neither until an operator chooses. The loser is reported to its step as `superseded`.

**Failed effects are not silently retried under a new key.** A `failed` effect holds its claim until a run deliberately supersedes it, and the supersession increments `issue`, giving a fresh idempotency key.

**Provisional values never commit.** A run that read an ancestor's tentative write cannot commit effects or post approvals until the effect behind that write is admitted, and is rolled back if the ancestor is. A step whose upstream is re-deciding cannot commit until the upstream is done again, and a case whose ancestor is re-deciding, because its latest run is rolled back or failed, cannot commit until the ancestor's next done or pending run has declared it again.

**Deadlines are monotone.** A named sleep, an approval timeout or a confirmation timeout keeps the deadline fixed by the first run that reached it, across re-runs. A late answer never replaces a timeout.

**Approvals bind to what was approved.** An answer counts only for the material fields hashed into its fingerprint. A request leaves the queue when its run is rolled back, its step or case is held, or its answer has arrived.

**Compensation is detected exactly.** Every effect past the gate that no live run declares is in `orphans`, and every step with a revisit handler that declared such an effect sees it in a handler case once that step's latest run is done. An effect some live run still declares is never handed to a handler. Whether and how to compensate is the handler's.

**Finishing is validated.** A case ends only through an acceptance recorded after a recheck that the finishing run is not rolled back. A finishing run invalidated before that recheck is superseded by a re-run like any other.

**Own writes.** For every key an admitted effect declared in `Writes`, each declaring (case, step) reads the value its own run decided on for the life of the case, its reads of that key are validated against that value, and a change to that key never rolls its runs back. A tool answer is frozen only once it exists.

**Recovery loses nothing and repeats nothing** beyond what the per-attempt table allows: a restart re-runs no step that was recorded, forgets no key a transaction persisted, re-asks no answered call, accepts any finish left unaccepted, and re-attempts only effects whose attempt was in flight, under the same key and inside the same window.

### 6.3 What is not guaranteed

A finish accepted after its recheck does not react to a change committed between the recheck and the acceptance. The window holds one statement and no network call, and it is the same residue admission has between its recheck and the `/act` request. The effects of one run do not commit atomically. The settle window reduces, but does not eliminate, commits of decisions that are about to be invalidated; the guarantee against such decisions is compensation, which is semantic and application-written. A step does not see the post-state of its own action in the world; it derives it from its arguments. A field or tool an action changes but does not declare in `Writes` reaches the step as an ordinary input. The runtime is a single process; horizontal scaling of the runtime is outside this design.

## 7 Costs and limitations

This section gives a qualitative account of what the design makes cheap and what it makes expensive. There are no measurements.

**Re-execution from the top.** A step re-runs whole whenever any read changes or any awaited key appears. A step with k awaited keys that arrive one at a time runs at least k + 1 times. Each run is cheap when the warm snapshot already holds every key, and model and tool calls are ledger hits, so re-execution costs compute in the endpoint rather than external calls. The cost that matters is the snapshot: every invocation ships the step's full read set to the endpoint, and steps with large read sets pay for it on every re-run.

**No state across waits.** Everything a step knows is in its reads. A loop that accumulates history must put that history into something the snapshot holds: the prompt of a model call, the full event list, a child's input. An agent loop re-reads its whole history on each turn, and prompts that are memo keys grow with it.

**Discovery is paid per key, once.** A cold step with a chain of data-dependent reads pays one round per link, across as many held transactions as the chain needs, and `wants` keeps what each transaction found. After the first recorded run the previous read set warms the next, so the chain is paid once per (case, step), not per re-run.

**View maintenance.** `rollback` is a join of live reads with `current` on key, incrementally maintained, with a working set proportional to the number of live reads. `current` is a union over the world's declared columns, so every declared column of every row in a declared relation is indexed by key whether or not any case reads it. The recursive views are bounded by nesting depth, which is small in practice. Aggregations in the gate are per (action, key).

**Fan-out.** A change to a widely read key, such as a single-row policy relation, invalidates every run that read it, and every one re-runs. This is by design, but it is a burst of invocations proportional to the number of readers. The settle window keeps such a burst from reaching the targets if the decisions flap.

**Latency.** Every external write waits out its settle window and then a reserve-recheck round trip, and a case ends one subscription tick after its finishing run lands. Timers fire at Materialize's timestamp granularity and reach the runtime through a subscription. These are seconds, not milliseconds, and the design is for processes that run for minutes to days.

**Withdrawal is free; compensation is not.** Any declaration not past the gate is withdrawn by not re-declaring it, at no cost. Past the gate, compensation needs application code, may not be possible (an email), and may itself fail.

**Declarations to remember.** When a recorded observation is replaced is a table (Section 3.4), not a theorem, and `fresh_for` and `Writes` are the author's two knobs on it. Identity scopes are another thing to learn: effects are global, calls are per case and per freshness policy, approvals are per step, each being the scope at which its writer deduplicates.

**Single runtime.** One admitter per engine schema keeps admission simple. Throughput is bounded by one process's concurrency, and availability by its restart time (recovery is fast, since the views hold the state).

## 8 Related work

**Optimistic concurrency control** [1] gives the read, validate, write structure. The engine's departure is that validation is a continuously maintained view rather than a one-time check, that invalidation triggers re-execution rather than abort, and that the only critical sections are the two rechecks, for admission and for finishing, because every other stale write is simply recorded as already invalid. Multi-version and snapshot isolation [10] give each transaction a consistent read timestamp, as `read_at` does here.

**Sagas** [2] decompose a long-lived transaction into compensable sub-transactions. The engine's compensation is a saga whose trigger is a diff between committed effects and the live want set, computed as a view, rather than a failure of a later step. Helland's argument that cross-system atomicity is unavailable and must be replaced by idempotent, keyed messages [13, 14] motivates per-effect commit, effect IDs as idempotency keys, and the outbox as the commit record.

**Durable execution.** Temporal [6] and Azure Durable Functions [7], whose semantics Burckhardt et al. formalize [8], make a workflow a deterministic function of an event history and replay it on recovery. mz-agents asks for determinism in the inputs rather than the control flow, diffs want sets rather than matching commands against history, and makes reacting to data the default rather than a signal mechanism. The cost it pays is re-execution from the top and the absence of in-memory state across waits.

**Incremental view maintenance and dataflow.** The engine is built on Materialize [5] and inherits the model of Timely and Differential Dataflow [3, 4]: views consistent as of a timestamp, incrementally maintained, with progress tracking that the runtime relies on to keep an exact copy of a view. Noria [15] kept application state as partially stateful dataflow over a write log; the engine applies the idea to a scheduler, validator and commit gate rather than to a read cache. Classic view maintenance [9] supplies the vocabulary.

**Reactive programming models.** Spreadsheet-style recomputation, in which a cell is a function of the cells it read and recomputes when they change, is the user-facing feel of a step here. The difference is that a step's recomputation can have irreversible effects, which is what the gate and compensation address.

## 9 Conclusion

mz-agents treats a workflow step as a transaction whose validation never ends. The engine records what each run read, re-executes a run when a read fails, and treats the run's declarations as the full statement of its wants, so withdrawal is free, waiting is reading, memoization is keyed reads, and reaction to changed data is the default. External writes commit through a gate keyed by business key, a case ends through an acceptance validated the same way, and a committed write no live run wants is handed to a compensating transaction. The own-writes invariant keeps a step's view of its own effects consistent with what validation compares against. All of this is a set of SQL views maintained incrementally by Materialize, and the runtime that drives it is a thin, stateless mover of rows between the database and HTTP endpoints hosting user code. The result is a system a reader can explain in five sentences and a programmer can use without learning a determinism discipline, whose behavior in any situation is a query against a view.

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
