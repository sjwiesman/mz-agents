# mz-agents: Durable, Reactive Workflows as Transactions over Incrementally Maintained Views

## Abstract

Long-running business processes, including those that call language models for a decision, share a shape. They read data that keeps changing, wait for people, timers and external services, and perform side effects that cannot be rolled back. Replay-based durable-execution systems make such processes survive failures by replaying an event history. Replay puts an ordering rule on application code and makes reacting to changed inputs a separate mechanism. This paper presents mz-agents, a workflow engine with a different foundation. A workflow is one body. A run of the body is a transaction: it executes the body from its first line against one snapshot, the engine records every key the run read with the value seen, and the run declares what the case wants: questions for outside services (models among them) and people, child cases and external effects. Validation follows optimistic concurrency control with one change: it never stops. When a recorded read stops matching the key's current value, the body is executed again. Answers already recorded are read back by key, so a re-execution repeats no model call and asks no reviewer twice.

Three mechanisms bound what re-execution may change. An *acceptance* is a stored row, written after a second check finds a run still valid. The acceptance of a run fixes what its case owns, the acceptance of a run that asked to end its case finishes the case for good, and the acceptance of a step, a loop iteration or a choice fixes that part's result. An *ownership* rule decides what an omission means: only an accepted run withdraws what it omits, and every other run leaves earlier declarations held, neither admitted nor undone. A *gate* admits each external effect once per business key, and a confirmed effect that no case owns is undone by the undo its author declared, after every case that asked for it has decided. The engine is a set of SQL views over insert-only tables, maintained incrementally by Materialize. The runtime makes no validity, ownership or admission decision. It reads the views and moves rows between the database and stateless HTTP endpoints that host user code. The system is a proof of concept: one runtime process at a time, with no failover. We state the execution model as eight rules, state the guarantees with their assumptions, and describe how one TLA+ specification, checked by TLC at small bounds, and Lean proofs of the static rules support them.

## 1 Introduction

A support workflow handles order exceptions. A ticket arrives. The workflow classifies it with a model, checks the carrier, decides on a remedy, asks a person to approve a large refund, issues the refund through a payment provider, and emails the customer. Between the first read and the last email, hours may pass. In those hours the order may be charged back, the refund policy may change, the reviewer may answer or not, and the process serving the code may be redeployed or crash. Three requirements follow.

1. **Durability.** The process must survive restarts without losing progress and without repeating a refund.
2. **Reactivity.** A decision made on stale facts should be revisited when the facts change, before it is acted on and, where it still matters, after.
3. **Effects done once.** External writes are not transactional with the engine's state. Each must happen at most once per intended write, and the engine must know whether it happened.

Replay-based durable-execution systems such as Temporal [6] and Azure Durable Functions [7, 8] satisfy the first requirement by recording a history of commands and results and replaying code against it after a failure. The code must then issue the same commands in the same order given the same history prefix. That ordering rule is why a change to workflow code under running executions needs a patching API or a pin of each execution to the code it started on, and why reacting to the world after a step completed is a separate mechanism (signals, queries, updates).

mz-agents rests on a different mechanism. A run of a workflow body is a transaction. The body is an ordinary function, and every run executes it from its first line. Everything the body obtains from outside, a row, a model answer, another observation, a person's approval, a timer, the outcome of its own effect, is a read of a named key. A key that has no value yet is read as absent, and the run stops there. The engine records every key the run read with the value seen, and records what the run declared: the questions it wants answered, the child cases it wants to exist, and the external writes it wants made. The engine then validates the recorded read set the way optimistic concurrency control [1] does, with one change: validation never stops. When a recorded read stops matching the key's current value, because a row changed or an awaited answer arrived, the body is executed again from the top. Answers already recorded are read back by key, so a re-execution repeats no model call and asks no reviewer twice.

Unbounded re-execution is not what an author expects. A model's chosen remedy should not be re-decided because the refund it chose changed the refund total. The engine therefore stores one decision beside validity: an *acceptance*. The engine accepts a run, or one part of a run, after a second check, made strictly after the run was recorded, finds it still valid. An accepted step, loop iteration or choice is *sealed*: its reads stop counting and its result is fixed. An accepted run that asked to end its case is the *case seal*: the case is finished and nothing re-runs.

Withdrawal and compensation follow from one ownership rule. A case owns what its runs declared, from its newest accepted run to its latest run. Only an acceptance moves that boundary, so only an accepted run withdraws what it omits. A declaration that was withdrawn before it was admitted is dropped at no cost. A confirmed effect that no case owns is an *orphan*, and its declared undo reverses it. A run that is pending, failed or not valid withdraws nothing: what it omits is *held*, which means owned and frozen. A held effect that has not been admitted is not admitted, and one that has been admitted is not undone. External effects pass through a gate, one at a time, under a lock on their business key.

The second idea is where this logic lives. "Which runs read a value that has since changed" is a join between recorded reads and current values. A system that polls for it scans every run, and a system that pushes it maintains its own index from keys to readers. An incrementally maintained view is that index: Materialize [5], a streaming database built on Differential Dataflow [3, 4], updates the join's result at the cost of each change. The same holds for every other decision the engine makes: which cases are due to run, which runs may be accepted, which effects may be admitted and why the others wait, and which confirmed effects are orphans. Each is a SQL view over a handful of insert-only tables. Deadlines are predicates on the database's logical clock inside those views, so a timer is a row that appears at its instant, with no scheduler process.

**A case from start to end.** The body below is a cut of the running example of Section 4.2.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.get(payments, ticket.order_id, fields=("open_chargeback",)).open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    ev = await ctx.step(triage, ticket)          # a model and a carrier lookup
    remedy = await ctx.step(choose, ev)          # a model, and a person for large refunds
    if remedy.kind == "refund":
        await ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
    return remedy
```

The first run reads the chargeback flag, enters `triage`, and stops at a model answer that is absent. The answer arrives, the recorded read stops matching, and the body runs again from the top with the answer in its snapshot. Later runs stop at the reviewer's approval, then at the refund's outcome. Each run is recorded with what it read and what it declared. Once `triage` and `choose` have returned and been accepted they are sealed, and later runs read their results. The refund passes the gate once, and the next run returns the remedy. If a chargeback appears while the reviewer is deciding, the read of the flag stops matching, the approval request leaves the reviewer's queue, and the next run returns `reply_only` without declaring a refund. If the chargeback appears after the refund was paid, the run that returns `reply_only` omits the refund. Once that run is accepted, the refund is an orphan, and the reversal its action declared runs. Nothing in the body says "when the chargeback flag changes, do this".

**What the system is for.** The target is a back-office process that tracks data other systems write, makes a few model calls, waits hours for people and data, and performs effects that must not repeat. It is a poor fit for a conversational agent with many fast tool turns, for a tight loop, and for a workload with an uptime target: every awaited answer costs a pass through the dataflow, and the runtime is one process with no failover (Section 7).

This paper makes the following contributions.

- An execution model for durable, reactive workflows as transactions over recorded read sets with continuous validation, in eight rules (Section 3).
- One stored decision, the acceptance of a run by a strictly later recheck, from which ownership, withdrawal, the case seal and the seal of a step, iteration or choice all follow, and a chain of four levels of certainty that says what may be admitted for a case and when its work may be undone (Sections 3.5, 3.6 and 3.9).
- A gate for external writes with five stored states, in which the first request, a retry and recovery after a crash are one step, and the idempotency class of an action is the length of one window (Section 3.7).
- A programming model in which a workflow is one ordinary async function that reads through a context object and declares effects. It carries no ordering rule on commands and no versioning API. In exchange the body must be a function of what it reads, and the author keeps the rules listed in Section 7 (Section 4).
- A system design in which the engine is incrementally maintained SQL and the runtime is a restartable row mover, with an endpoint protocol under which user code is a function of its request (Section 5).
- A statement of what the model guarantees, under which assumptions, with the evidence for each guarantee and its limits, and a statement of what it does not guarantee and what the design costs (Sections 6 and 7).

## 2 Background

**Optimistic concurrency control.** Kung and Robinson [1] run a transaction in three phases: read, validate, write. The transaction records what it read. At commit, the validator checks that no committed transaction has written anything in the read set since the read phase. On conflict the transaction is aborted and restarted. The scheme needs a critical section around validation and write so that no conflicting commit slips between them.

**Incremental view maintenance and Materialize.** A materialized view is kept consistent with its base relations by propagating changes rather than recomputing [9]. Materialize [5] maintains views expressed in SQL over continuously changing inputs, on Timely and Differential Dataflow [3, 4]. Four features of Materialize matter here. Every query and subscription is answered at a logical timestamp, and under the `strict serializable` isolation level reads are strictly serializable with respect to writes [10, 11]. `mz_now()` is the logical time of the query, and a predicate on `mz_now()` is a *temporal filter*: a view with `WHERE mz_now() >= fire_at` gains a row at `fire_at` with no process involved, and the change propagates to every downstream view and subscriber. `SUBSCRIBE` streams a view's changes with progress messages, so a client can hold an exact copy of a view as of a closed timestamp. `WITH MUTUALLY RECURSIVE` views compute fixpoints, which the engine uses for case existence, settledness and reachability.

**Sagas.** A saga [2] is a long-lived transaction broken into sub-transactions, each with a compensating transaction. If a later sub-transaction fails, the committed ones are compensated in reverse. Compensation is semantic, and the application writes it.

**Durable execution by replay.** A durable workflow engine runs application functions that may wait for hours and must survive process failure. The function calls *activities*, units of work with side effects, and waits for timers and for *signals*, messages from outside. A replay-based engine makes a workflow a deterministic function of an event history. Each command and each result is appended to the history, and on recovery the code runs again with each command matched to the next history event [6, 7, 8]. The table maps this paper's terms onto the closest terms of such an engine.

| This paper | Closest term in a replay engine | Difference |
|---|---|---|
| case | workflow execution | exists while a row, a start or a parent declares it |
| run | workflow task | executes the body from the top against one snapshot |
| observation | activity that only reads | its recorded answer may expire and be fetched again |
| action, effect | activity that writes | identified by its content and shared across cases |
| step | none | a region of the body whose result is fixed once it is sealed |
| event | signal | read like any other key |

## 3 Execution model

Three kinds of process appear below. Materialize holds every table and view. Endpoints are stateless HTTP servers that host workflow code. The runtime is the one process that talks to both. It has four loops, each fed by one view. The **Invoker** runs the body of each case that is due and records the run. The **Caller** answers open observations, model calls among them. The **gate** sends admissible effects. The **Settler** writes acceptances. A view name in this section stands for the condition it computes, and Section 5.3 gives the views. The *execution model* is this section. The *engine* is the SQL that computes it, and the *runtime* is the process that drives it.

**The model in one paragraph.** Everything a body obtains from outside is a read of a key, and a key with no value yet is read as absent. A run executes the body from the top against one snapshot, and the engine records what it read and what it declared. A run stays valid while its recorded reads match current values. When one stops matching, because data changed or an awaited answer arrived, the body runs again. A run, a step, an iteration and a choice are accepted once a later check finds them still valid. A sealed part's reads stop counting, and a case whose accepted run asked to end is finished. Only an accepted run withdraws what it omits. Any other run holds it, so nothing is admitted for a case that does not stand and nothing is undone while a case that asked for it is still deciding. Effects are admitted one at a time through a gate, once per business key, and a confirmed effect that no case owns is undone by its declared undo.

**Objects.** The model has six kinds of object.

- A **key** names one readable value.
- A **case** is one instance of a workflow, and a **run** is one execution of its body.
- A **declaration** is something a run states that its case wants: an *effect*, a write to an external system. A *child*, another case. A *request*, a question for an outside service or a person.
- A **scope** is a part of a case that can be fixed on its own: the body of a run, one step, one iteration of a loop, or one *choice*, the first to resolve of several waits.
- An **acceptance** is the engine's record that a run's execution of a scope was found valid by a later check. The acceptance of a step, iteration or choice is its **seal**.
- An **outbox row** records one transition of an effect at the gate.

**Rules.** Eight rules govern them.

| Rule | Statement |
|---|---|
| K1 Record | A run is recorded after its read, with the exact values it read and with what it declared. The record accepts nothing. |
| K2 Validate | A run is valid while every live read of its case matches the key's current value. A case whose latest run is not valid runs again. |
| K3 Own | A case owns what its runs declared, from its newest accepted run to its latest run. Only an acceptance withdraws. |
| K4 Hold | No binding write is made for a case that does not stand. An undo also waits until every case that asked for its target is decided. |
| K5 Gate | An effect is admitted once under its business key, by an attempt step and a send step over five stored states. |
| K6 Compensate | A confirmed effect that no case owns is an orphan. Its declared undo is an effect and passes the same gate. |
| K7 Settle | One handler per case rechecks a run's scope strictly after the run's record, then writes one acceptance row. |
| K8 Time | Every stamp a view compares comes from Materialize's logical clock, and stamp order is commit order. |

The model assumes one runtime process at a time. The process may crash at any step and restart. Section 6.1 lists every assumption.

### 3.1 Cases and runs

A **workflow** has one body. A **case** is one instance of a workflow, identified by the pair (workflow, case ID). It is the unit the engine schedules, and nothing in the engine is finer. A *root* case comes from a row of a declared case relation or from a `start` written by application code. A *child* case comes from a declaration of a parent case. The engine also derives handler and undo cases from orphans (Section 3.8), and those are roots.

A **run** is one execution of the body for one case. Runs are numbered per case, and the number is the `version` column of the `runs` table. A run has one of three statuses.

| Status | Meaning |
|---|---|
| `done` | The body returned. A done run either asks to end the case or, under `ctx.keep_open`, leaves it open. |
| `pending` | The body reached an `await` whose key is absent. The run records the keys it waits on. |
| `failed` | User code raised. |

A run also records its output, its reads with the values seen, and its declarations.

### 3.2 A run is a transaction over a snapshot

The Invoker opens a read transaction in Materialize, takes `read_at = mz_now()`, and sends the body a **snapshot**: a map from keys to values, all read at `read_at`. The body runs from the top. Every `ctx.read` and every `await` looks one key up in the map. A key the snapshot does not hold ends the round with a `needs` response. The Invoker fetches the key at the same `read_at` and runs the body again from the top. After the last round it records the run in a later write transaction.

**K1 Record.** An invocation opens one read transaction, takes `read_at`, and reads every key the body needs at `read_at`. It records the run in a later write transaction: the run, its reads with the values seen, its declarations, and one row of the `declared` table per effect or child declared. The write reads nothing, accepts nothing and is never refused. A run recorded after one of its values changed is recorded rolled back. A run recorded after its case finished is recorded and never read.

**The read set is recorded with the values seen.** The endpoint reports which keys the body read, never what it saw. The runtime fills in the values from the snapshot it sent, so the recorded value equals what the engine's `current` view held at `read_at`. An absent key is recorded as a read with SQL `NULL`. Absence is a value: a model answer that has not arrived is a read of an absent key, and so is a timer that has not fired.

**The run is a function of its read set.** Its inputs are the snapshot, `read_at` (exposed as `ctx.now`), the deadlines the case has fixed (Section 3.9), and the code. It does not depend on an event history or on an earlier run. The SDK takes the wall clock, I/O and randomness away from user code.

**To declare is to state, during a run, something the case wants to exist.** A run declares three kinds of thing. An *effect* is an external write it wants made. A *child* is another case it wants to exist. A *request* is a question it wants answered by an outside service or a person. Nothing happens at the point of declaration. Each declaration is recorded with the run as a row, and views over those rows decide what is asked, started and admitted. Effects and children are subject to ownership (Section 3.5). A request needs no ownership rule: it is wanted exactly while the latest run of a case that stands reads its answer. The rows of requests and their answers are the *ledger*.

Four contracts between the runtime and the endpoint follow. The endpoint's response depends only on its invocation request, so the runtime may retry any invocation. The endpoint reports which keys it read, and the runtime supplies and records their values. The endpoint reads no clock: the invocation request carries `read_at` and the deadlines. The endpoint computes the IDs of calls, effects and scopes, because only user code sees their full content, and the runtime recomputes each ID from the response and rejects a mismatch.

### 3.3 Validation never stops

Optimistic concurrency control validates once, at commit. The engine validates for as long as the case is unfinished.

**K2 Validate.** A run is valid while every live read of its case matches `current`. Validation never stops for an unfinished case. The engine re-runs a case that is due. A run that executed a scope afresh is rolled back once another run's execution of that scope is sealed, and its re-run reads the seal.

A **live read** is a read of the latest run of an unfinished case, made outside every sealed scope. One read made inside a sealed scope stays live: a run that executed the scope itself, and so recorded the scope's `sealed:` key as absent, keeps that read live unless it is the run the seal names. A run is **rolled back** when a live read of its case differs from the key's current value, and **valid** otherwise. The term comes from optimistic concurrency control and undoes nothing: the declarations of a rolled back run stand, held, until another run replaces them. A case is **due** when it exists, is unfinished, and has no run or is rolled back. The Invoker runs each due case. The new run reads a fresh snapshot and declares afresh.

In the running example a chargeback appears on the order, the key `row:payments.payment_state/o-3/open_chargeback` changes from `false` to `true`, the latest run of the ticket is rolled back, and the next run reads the chargeback.

**A late record is harmless.** Materialize does not let one transaction read and then write, so a run is recorded after its read transaction closes. If an input changed in between, the run is recorded rolled back and the case is due. Optimistic concurrency control needs a critical section between validation and write. Here the record binds nothing, and validation is a view over the recorded reads, so the record has no window to close. Every binding write has its own later check (Section 3.6). The same holds on the far side of a seal. A run that was in flight when its case finished is recorded and never read. A run that executed a step afresh while another run's execution of the step was sealed is rolled back by the rule above and re-runs once, also when the two executions agree on the output.

**Waiting is reading.** A body that reaches `await ctx.observe(...)` and finds no answer does not enter a special state. It records a read of `result:<fingerprint>` as absent, and the run is recorded `pending`. The run is valid. It waits for exactly one invalidation: that key going from absent to present. When the runtime writes the answer, the recorded read stops matching, the run is rolled back, and the body runs again with the answer in its snapshot.

**A failed run keeps its reads as the trigger to retry.** Its reads are live, and its case does not stand (Section 3.6). A ticket whose body raises because its order row is missing re-runs when the row appears.

### 3.4 Everything a body waits for is a read

A **key** names one readable value. The view `current` gives each key its value and, for a key whose value arrives at an instant, a `since` time. Each kind of key changes on its own schedule, and that schedule decides when a run that read the key is rolled back. An observation without `expire_after` never changes, so reading it never causes a re-run. A row changes whenever its source does. *The world* is the set of relations the workflows read.

| The body waits for | Key | Who writes it | When it changes |
|---|---|---|---|
| a row | `row:<relation>/<id>/<field>` | the source system | whenever the row changes |
| the case input | `input:<wf>/<case>` | the case's source | never while the case exists |
| an observation, a model behind one included | `result:<fp>` | the Caller, once or when `expire_after` runs out | on expiry, when the new answer differs. Other arguments are a different key |
| a person | `result:<fp>` | the reviewer | each time an approver answers |
| a timer | `after:<wf>/<case>/<name>` | the clock | once, at its fixed deadline |
| a deadline race | `race:<wf>/<case>/<name>` | the raced key, or the clock | once: the answer if it is stamped before the deadline, else `timed_out` |
| its own effect | `outcome:<effect_id>` | the gate | at a final state, and once more if the effect is compensated |
| a child | `result:case:<wf>/<case>` | the child's case seal, or its failed run | when the child finishes |
| a sealed step or choice | `sealed:<wf>/<case>/<scope>` | the Settler | once |
| a loop's progress | `checkpoint:<wf>/<case>/<loop>` | the Settler | as each iteration is sealed |
| events | `events:<wf>/<case>/<name>` | application code | on each send |
| events not yet consumed | `events_since:<wf>/<case>/<name>/<n>` | application code | on each send |
| its code version | `version:<wf>/<case>` | a rollout | when the case is moved |
| what it has in flight and may undo | `undoable:<wf>/<case>` | the gate | as the effects it owns are attempted, end, confirm or are compensated |
| the issue of an effect it declares | `issue:<wf>/<case>/<effect_id>` | the gate | when the effect is compensated by an undo the case did not declare, unless its action sets `redo_after_undo=False` |
| an operator's decision | `decision:<effect_id>` | an operator, once | once, when the operator decides on an `unknown` effect |

**Observations** are reads of `result:<fp>`. The fingerprint hashes the request (observation name, version and arguments) and the case. A model is asked from an observation's body, so a model call is an observation whose arguments carry the prompt. An unanswered call is also a request: the Caller sees it in the `open_calls` view and writes the answer to `results`. An answered call is a plain read, so memoization is what a keyed read is. To fix an answer under a name, a body makes the observation from a step with `key=`, and a changed request under the same name raises `StepInputChangedError`. An error result expires after `RuntimeConfig.error_retry` (default 5 minutes), so a failed call opens again.

**`expire_after`** is the one place a recorded observation expires on purpose. Without it, an observation's answer is the case's memory of what it observed. With it, `open_calls` lists the call again once `expires_at` passes while a live read still names it. A new answer equal to the old changes nothing, so nothing re-runs.

**Approvals** are a request posted to a queue and a read of the answer. Showing a request to a person is a binding write (Section 3.6): the request is in the `approvals` view only while its case stands, and it leaves the view the moment the case stops standing. The identity hashes the *material* fields of what the reviewer sees. A re-run that rewords the request keeps an answer already given. A re-run that changes the amount opens another request with no answer.

**Timers** are reads whose writer is the clock. An `after:` key is a temporal filter: present once `mz_now()` reaches `fire_at`. The first run that records a timed read fixes its deadline, so a re-run cannot push it back (Section 3.9). A race key reads another key against a deadline: the answer if its `since` precedes `fire_at`, else `{"timed_out": true}`. The body reads only the race key. Only keys with a `since` can win a race: results, outcomes, child results, seals and events. A stamp is read just before its row is written, so it is a lower bound on the time the row becomes visible. An answer stamped before the deadline wins the race, including one that becomes visible up to one write after the deadline. `ctx.until(view, key, predicate, timeout=)`, which waits for a row to satisfy a predicate, is a read of the row plus a named timer and not a race.

**Children** are declared cases. An unfinished child exists while an owning run of an existing case declares it (Section 3.5), and its parent reads it through `result:case:`. It is shared: every parent that declares the same (workflow, case ID) waits on one case, and awaiting raises `ChildInputMismatchError` when the child ran on another parent's input. A child declared with `retain=` keeps its result for that long after it finishes. After the result expires, the next parent to declare the child runs it afresh.

**The input** is a key too. Every case has an `input:` key, JSON null when it was given none, and a run that finds it absent ends `pending` having declared nothing. A body never runs on an input it cannot see.

### 3.5 Acceptance and ownership

Validation says when a run is rolled back. Ownership says what its declarations mean. Ownership is defined from one stored table.

**Acceptance.** The table `accepted` holds rows (run, scope). A row with scope `''` accepts the body of the run. A row with scope `S` accepts the run's execution of scope `S` and is the seal of `S`. No row carries an output: an output is read from the run the row names. Rule K7 says when a row is written (Section 3.9). The definitions below read the rows.

| Term | Definition |
|---|---|
| **base** of a case | The newest run of the case whose body is accepted. |
| **finished** case | A case whose base asked to end it. That run is the *sealed run*, its acceptance is the *case seal*, and its output is the result of the case. |
| **latest run** | For a finished case, its sealed run. Otherwise the newest run that maintenance has not deleted. |
| **owning runs** | The runs from the base to the latest run, both included. Every run when the case has no base. |
| a run **reaches** a sealed scope | The run read the scope's `sealed:` key, or the checkpoint of the loop an iteration belongs to, or reaches a scope that contains it or an iteration that follows it. |
| a run **names** a declaration | The run declares it in its body, or it was declared in a sealed scope the run reaches. |
| a case **owns** a declaration | The case exists and one of its owning runs names the declaration. |
| a case **exists** | It is a root, or it is finished, or an owning run of an existing case declares it as a child. |

**K3 Own.** A case owns what its owning runs name. An acceptance moves the base to the accepted run, and that withdraws what the run omits. Any other run holds what an earlier owning run declared: a pending run, a failed run, and a done run that no recheck has accepted. A finished case owns exactly what its sealed run named, whatever was recorded after the seal. A parent that drops a finished child withdraws nothing of it: the child exists, is settled and keeps the effects of its sealed run.

The table reads the rule by the state of the latest run.

| Latest run | What it names | What earlier owning runs named and it omits |
|---|---|---|
| done, valid, not accepted | may be admitted | held, until the run is accepted |
| done, valid, accepted | may be admitted | withdrawn |
| pending, valid | may be admitted | held. A pending run is never accepted |
| failed, or rolled back | held | held |

A declaration is **held** when its case owns it and the case does not want it through a latest run that stands (Section 3.6). A held declaration is frozen: if it has not been admitted it is not admitted, and if it has been admitted it is not undone.

Three cases show the rule at work.

- A chargeback arrives while the body waits on the refund's outcome. The next run reads the flag and returns `reply_only`. Until that run is accepted, the refund is held. Once it is accepted, its omission of the refund is a withdrawal: a refund that has no outbox row is never attempted, and a confirmed refund is an orphan.
- A chargeback flag flips while the body waits on a person. The next run is pending at the approval again, or fails on a missing row. That run is never accepted, so whatever it omits is held: the effects earlier owning runs declared stay owned, and nothing is undone.
- A done run is recorded after the value it read changed back. It is recorded rolled back and is never accepted, so it withdraws nothing.

An acceptance is a stored row and not a view over the valid runs. A view would let a run that was never valid withdraw the moment a newer run replaces it. A record that accepted its own run would do the same.

**Voiding.** When an automatic undo compensates an effect that was declared inside a sealed scope, the engine marks the scope *voided*. The scope's `sealed:` key says `voided`, no run reaches it again, and a run that arrives at the step again runs it afresh under its next generation (`step:<fn>~1:...`), which is a different scope. The effect it declares there is the next issue of the compensated one (Section 3.7). An undo the body requested with `ctx.undo()` voids nothing and releases no issue, so a saga that undoes a step's booking does not book it again.

**Cancellation.** A `cancel` fact removes a case for good, finished or not. Its declarations stop owning, its children exist only through other parents or their own case seal, and every confirmed effect that only it owned becomes an orphan. Deleting the source row of a finished case cancels nothing: a finished case exists whatever its sources say.

### 3.6 Levels of certainty

Four levels say how certain a case is. Each is one condition added to the one before.

| Level | Condition | What it permits |
|---|---|---|
| The case **exists** | Section 3.5 | The case runs |
| The case is **settled** | It is a root, or finished, or a child that the latest run of a parent that stands declares | A scope of the case may be sealed |
| The case **stands** | It is settled, and its latest run is neither failed nor rolled back | An effect of the case may get its first `attempting` row or a retry. A request of the case may be shown to a person. A run of the case may be accepted |
| The case is **decided** | It stands, and its latest run is its base | An undo of an effect the case asked for may start |

A decided case stands, a case that stands is settled, and a settled case exists. The word *settled* names this level only. The *settle window* of Section 3.7 is a delay at the gate and is unrelated.

**K4 Hold.** No binding write is made for a case that does not stand. A binding write is an `attempting` row written for an idle effect or an idle undo, a request shown to a person, or an acceptance. Each binding write is taken at a read of the level it needs, in a transaction strictly after the run was recorded. An undo also waits until every case that asked for its target, itself or through a child, and still exists, is decided. A case that asks for the undo itself, by the latest run it stands on, is left out of that wait (Section 3.8). An effect declared in a sealed scope is admitted under the same rule as one declared in the body.

Three consequences shape how a body behaves.

**A pending run may have its effects admitted, and may not withdraw.** Awaiting an outcome is how a body waits, so an effect that a valid pending run names may be admitted. A pending run is never accepted, so it never moves the base.

**A parent settles its child with a pending run.** A child is settled when the latest run of its standing parent declares it. That run may be pending: a parent that awaits its child must settle it, or neither would ever finish. Until the parent's latest run declares the child, the child runs and makes no binding write.

**An undo waits for a decision, and nothing weaker.** An undo cannot be taken back, and a pending run is one its case has not decided on. So the undo of an effect waits while any case that asked for the effect stands on a run that is not its base. The wait holds while such a case is pending on anything, an approval that has nothing to do with the effect included. It also covers the parents of a case that declared the effect. A parent that is re-deciding may declare a dropped child again, and the child then owns the effect again. Section 3.8 defines the wait, and Section 7 states its cost.

### 3.7 External writes go through a gate

An **effect** is a declared write to a system the engine does not control. It cannot be rolled back, so it is the one declaration that needs an admission. The admission is the gate's `attempting` row.

**Identity.** An effect's ID is the hash of its action, business key, arguments and issue number. The *business key* is the tuple of argument fields the action names as its key, and the engine locks on the pair (action, business key). The *issue number* starts at 0 and counts reissues (see below). Identity JSON leaves out arguments equal to their declared default, so adding a defaulted field changes no ID. An effect is not scoped to a case. Two tickets for one order that both decide on a $40 refund declare the same effect, and it is admitted once. The effect ID is also the idempotency key handed to the action body.

**State.** The outbox holds one row per transition. An effect has five stored states, and a sixth that is read from its undo.

| State | Meaning |
|---|---|
| `idle` | The effect has no row, or its newest row is `retryable`. It is known not to have written. It holds no business key |
| `attempting` | A request for it may be in flight |
| `confirmed` | The target wrote |
| `failed` | The target refused, and no request for the effect wrote |
| `unknown` | The effect may have written, and the engine cannot tell |
| `compensated` | The effect is `confirmed` and the outbox has its undo `confirmed`. No row is written for the target |

Three facts qualify an `attempting` effect. It is **fresh** when this runtime process wrote its newest `attempting` row and has not yet sent the request. Freshness lives in memory and a crash erases it. It is **uncertain** when it is `attempting` and not fresh: a request for it may have written. It is **dirty** when one of its `attempting` rows is directly followed by another `attempting` row, and **clean** otherwise. A clean effect had every earlier request answered by a refusal.

**Validity and conflict.** An effect is **valid** when the latest run of some case that stands names it. Each distinct effect ID under one (action, business key) is a **version** of that business key. What a case **wants** for a business key is the versions its latest run names or, when that run names none, the versions the case owns. An effect is **contended** when some existing case wants another version of its business key that is `idle`. An effect has a **conflict** when its business key has an operator's resolution that names another effect, or has no resolution and the effect is contended. Under the default `on_conflict="hold"` neither version is admitted until an operator chooses one with `Client.resolve_conflict`. Under `on_conflict="first"` the version whose settle window ended first is chosen. A version contends only while it is idle. Once a version has an `attempting` row, the lock decides. A conflict counts what a case wants and not everything it owns, because a pending run that changes a version holds the old one, and the two would otherwise contend forever.

**Admissible.** An effect is **admissible** when every row of the table holds.

| Conjunct | View | Meaning |
|---|---|---|
| Its state is `idle` | `effect_state` | Only an effect known not to have written is attempted on this path |
| It is valid | `valid_intents`, `held_effects` | K4: the latest run of a case that stands names it |
| It has been declared for the action's settle window | `ready_at` in `versions` | A write is admitted only after its declaration survived validation for a while |
| It has no conflict | `wanted_versions`, `candidates` | No last-writer-wins on a business key |
| No other effect blocks its business key | `key_holders` | The lock, with the reissue exception below |
| Not paused | `blocked_admissions` | An operator can stop a class of writes |
| Cleared by `hold_while` | `blocked_admissions` | A circuit breaker that fails closed |
| Under budget | `blocked_admissions`, `over_budget` | Rate and value limits per action, as temporal filters that drain on their own |
| For an undo: its target is admissible for undo, or its owners ask for the undo | `undo_waits`, `asked_undo` | Section 3.8. This condition stands in for validity and conflict |

The settle window is a stabilization delay. Inputs arrive asynchronously, and a decision made at `read_at` may be about to be rolled back by an input in flight. The write is admitted only after it has been declared for the whole window, with `ready_at` carried forward across re-runs that declare the same effect. It is a heuristic and carries no guarantee. An input that arrives after the admission still rolls the run back, and the consequence is compensation.

**K5 Gate.** An effect is admitted once under its business key. The handler of a business key has two steps.

```
               admissible                    ok                 its undo is confirmed
  idle ----------------------> attempting --------> confirmed - - - - - - - - - - - -> compensated
    ^                           |  ^   |
    |   retryable refusal,      |  |   |   uncertain and window open:
    +-- clean, attempt left ----+  +---+   sent again
                                |
                                +------> failed     any other refusal, clean
                                +------> unknown    any other refusal, dirty
                                +------> unknown    uncertain and window closed
```

1. **Attempt.** Every request follows an `attempting` row of its own. The handler writes the row in two cases and in no other.
   - The effect is `idle`. The handler reads `admissible` and writes the row if the effect is there. If it is not, the handler writes nothing. The first request for an effect, a retry after a refusal, and a request after the effect was dropped and declared again are this one case.
   - The effect is uncertain. The handler writes the row if the window of the effect is open, whatever `admissible` says, because the earlier request may have written and the gate must find out. If the window is closed it writes `unknown`.
2. **Send.** The request is sent after its `attempting` row. A lost response writes nothing and leaves the effect uncertain. Any other answer writes one row by the table below. *Left* means the number of `attempting` rows of the effect is below the action's `max_attempts`.

   | Answer | The effect is clean | The effect is dirty |
   |---|---|---|
   | `ok` | `confirmed`, with the result | `confirmed`, with the result |
   | `retryable`, attempt left | a `retryable` row: the effect is `idle` | no row: the effect stays uncertain |
   | `retryable`, no attempt left | `failed` | `unknown` |
   | `permanent` | `failed` | `unknown` |
   | `unknown`, attempt left | no row: the effect is uncertain | no row: the effect stays uncertain |
   | `unknown`, no attempt left | `unknown` | `unknown` |

   A refusal says nothing about an earlier request: it may come from a gateway that never reached the target's deduplication. So a refusal that follows an uncertain attempt never writes `failed` and never makes the effect idle. The answer `unknown` says that this request may have written. It is what an action body answers when it raises `OutcomeUnknownError` or an exception that it does not classify and whose type its author listed nowhere. An exception of a type listed in the action's `retryable=` enters the table as `retryable`, and one listed in `permanent=` as `permanent`. The answer `unknown` is not a refusal: it never writes `failed` or `retryable`, and the next request for the effect is the uncertain case of step 1. Unlike a lost response it reached the runtime, so it is read against `max_attempts`.
3. **Count and window.** `max_attempts` is the number of `attempting` rows after which a `retryable` refusal ends the effect. It counts over the whole life of the effect ID and never restarts. It is read only when a `retryable` refusal or an `unknown` answer arrives, never before a request. The **window** bounds how long an uncertain effect is sent again. It opens at the first `attempting` row after the newest `retryable` row, and it is open while less than the action's `ttl` minus one request timeout has passed since. It is read only in the uncertain case of step 1. The idempotency class of an action is the length of its window: `Idempotent(ttl=)` has a window of `ttl`, and `NotIdempotent` has a window of 0, so an uncertain effect of a `NotIdempotent` action ends `unknown` at once.
4. **Lock.** An effect holds its business key while its state is `attempting`, `confirmed`, `failed` or `unknown`. A `retryable` row gives the business key back, and so does the `confirmed` row of its undo. A `failed` or an `unknown` effect yields its business key to its reissue while a valid run declares that reissue. A `failed` effect also yields it to the version an operator's conflict resolution names: it did not write, so the business key has no write to protect. An `unknown` effect yields to its reissue alone. Only an `idle` effect is admissible, so a `failed` or an `unknown` effect is never sent again, whether or not it yielded.
5. **One handler.** One handler works on a business key at a time, and each step reads the outbox state it acts on while it holds the in-process lock of the business key. The read of `admissible` and the `attempting` row that follows are one step of that handler. The gate writes no reservation row.

**What the body sees.** `outcome:<effect_id>` carries the state, the result and the error. `await ctx.act(...)` returns the result of a `confirmed` effect, so the reference a booking returns is a value the body reads. It raises `EffectFailedError` for `failed`. It raises `EffectSupersededError` for an idle effect whose business key another version holds in a final state. For an `unknown` effect it waits for an operator, and for a `compensated` one it awaits the next issue or raises `EffectUndoneError`. Both are described below.

**Reissue.** The *next issue* of an effect is the effect with the same action, business key and arguments and an issue number one higher. It has a different effect ID, so a different idempotency key, and its declaration records which effect it reissues. Three things declare it, one for each state in which an effect has stopped for good.

- *`failed`: the body decides.* A body that sees an effect fail decides whether its business key is used again. Passing the error as `reissue=` declares the next issue, and the failed effect yields its business key to it. Without that, no other version of the business key runs in its place unless an operator's conflict resolution names one.
- *`unknown`: an operator decides.* An `unknown` effect may have written, so what happens next is an operator's choice, and the choice is a key: `decision:<effect_id>`, written once with `Client.decide`. `await ctx.act(...)` on an `unknown` effect reads it. With no decision the read is absent and the run is pending, like any wait. On `reissue` the call itself declares the next issue and returns that issue's outcome once it has one. The original stays `unknown`, and the two effects may both have written. On `done` the operator found the write at the target, and the call returns the result the operator recorded. On `abandon` the call raises `EffectAbandonedError`, a subclass of `EffectFailedError`, and the body takes its failure path. In both, the effect stays `unknown`, keeps its business key, and is never undone. The `ctx.act` line that names the effect is the line that reissues it, so no body reissues an `unknown` effect on its own word: `reissue=` refuses the errors of an `unknown` effect. With `on_unknown="raise"` the call raises `EffectUnknownError` at once and reads no decision. The gate reads no decision either: it reads the valid declaration of the reissue.
- *`compensated`: the declaration decides.* A compensated effect holds no business key and never runs again under its ID. Every `ctx.act` reads `issue:<wf>/<case>/<effect_id>`, and the run declares the issue that key gives. The key moves to the next issue once the effect is compensated by an undo that this case did not declare. So an order that is recalled, released and recalled again with the same data is held again: the body's one line declares the hold, the engine undid the first hold as an orphan, and the declaration after that is the hold's next issue, awaited or not. The run that declares the next issue read the effect as compensated, so it is newer than the undo, and a run that read earlier is rolled back when the undo confirms. The next issue is admitted like any effect: for a case that stands, after its settle window. A case that itself asked for the undo, a saga, keeps the compensated issue: its body declares the same effect on every later run, and that declaration must not send what the saga undid. For such a case the await raises `EffectUndoneError`, and passing that error as `reissue=` declares the next issue.

  An action opts out with `redo_after_undo=False`. The `issue:` key of an effect of that action never moves past a compensated issue, for any case. A case that declares the effect again gets the compensated issue, as a saga does: a declaration that is not awaited sends nothing, an await raises `EffectUndoneError`, and the effect runs again only when the body passes that error as `reissue=`. This is the setting for a write that must not repeat on its own. A refund that the engine reversed after a chargeback is not paid a second time when the chargeback is withdrawn, unless the body says so.

**The unit of admission is the effect, not the run.** A run that declares a refund and an email has not declared an atomic write set. The email can be admitted while the refund waits on a budget, and a withdrawal between the two leaves one admitted and one withdrawn. External systems offer no two-phase commit across a payment provider and a mail server.

### 3.8 Compensation

**K6 Compensate.** A confirmed effect that no case owns is an orphan. An orphan with a declared undo gets an undo case while the conditions below hold. The undo is an effect on a business key of its own, and K5 applies to it without change. The `confirmed` row of the undo is what compensates its target. An undo that ends `failed` or `unknown` leaves its target `confirmed` with its business key, and nothing starts it again. Orphans one case declared are undone newest confirmed first.

An effect is an **orphan** when its state is `attempting` or `confirmed`, it compensates nothing, and no existing case owns it. Held declarations own, so a case that is still deciding orphans nothing. Because effects are shared across cases, one case dropping an effect another still owns orphans nothing.

The undo order and the undo wait read the stored table `declared`, which has one row for every effect and every child a recorded run of a case declared. A row is written with the run and deleted only when the case is archived, so the table outlives the runs that maintenance deletes.

- Two effects are **related** when `declared` has effect rows of one case for both.
- An orphan **has an undo case** when it is `confirmed`, its action declares `undo=`, and no related orphan with a declared undo is in flight or was confirmed later.
- The **askers** of an effect are the cases with an effect row in `declared` for it, and every case with a child row for an asker, to any depth.
- An orphan is **admissible for undo** when it has an undo case and every asker that still exists is decided.
- A case **asks for the undo** of an effect when it stands and its latest run declares that undo.

The undo case is a case of the derived workflow `undo:<action>`, keyed by the effect ID, with input `{effect_id, args, result}`. Its body declares the undo action with `compensates=<effect_id>` and arguments `undo_args(args, result)`. The undo passes the gate like any effect, and its `admissible` reads "admissible for undo" of its target in place of validity and conflict. So an idle undo, before its first request or between two attempts, is not sent while a case owns its target again, while an asker is not decided, or out of the undo order. It is sent once the condition holds again. A clean `retryable` refusal of an undo is a `retryable` row and counts toward `max_attempts`, and an uncertain undo is sent again inside its window, like any effect.

An orphan behind a related orphan whose undo ended `failed` or `unknown` waits, because that orphan stays `confirmed`. Both appear in the `stuck_compensations` view for an operator.

An orphan whose action declares no undo goes to the workflow's `@wf.revisit` handler, a derived `revisit:<wf>` case whose input lists the orphans. The handler is a full body with its own reads and effects, and it decides what "unwanted" means. An effect it declares with `compensates=` waits for the askers of its target like a derived undo. The handler may not declare the effect ID of an orphan it was given: the SDK raises `UsageError`. Without a handler, the orphan stays in the `orphans` view for an operator.

`ctx.undo()` is the explicit form, for sagas. It reads `undoable:<wf>/<case>`, which has two lists over the effects the case owns, those of the scopes it reaches included.

1. *What is in flight.* An effect that is `attempting` may still confirm. An idle effect that the calling run names may still be attempted for the case. An effect that is `unknown` and has no operator's decision may have written. While any of these exists the round ends pending. So a saga does not finish while an effect it never awaited can still land. An idle effect that only an earlier run named is not waited for: it is held, and nothing starts it for this case.
2. *What may be undone.* The confirmed effects with a declared undo, newest confirmed first. `ctx.undo()` declares the undo of the first with `compensates=` and awaits its outcome, so each run declares one undo and the next run reads the lists again. It returns when both lists are empty.

The undo it declares is the effect an undo case would declare for the same target: the ID hashes the undo action, the target and the arguments, and no case. One effect, one business key and one set of outbox rows serve both forms, so a target is undone at most once.

The target of an asked undo is owned, so it is no orphan, and the run that awaits the undo is pending, so its case is not decided. The undo therefore has a second way to be admissible. **Its owners ask for it** when all of the following hold.

- The target is `confirmed`.
- Every existing case that owns the target asks for the undo. Effects are shared, so a saga does not undo a booking that another case still owns. It keeps waiting, pending on the undo, until that case asks too or stops owning the booking. It does not skip the booking and it does not return.
- Every other asker that still exists is decided. A case that asks is left out of this wait. So is a parent that is an asker only through children that ask: such a child stands, so the parent's latest run declares it.

The order needs no condition at the gate. A case asks only while it stands, so while its reads hold: nothing of the case is in flight, and the target is the newest entry of the list.

The bar for the asking case is that it stands, and not that it is decided, because the undo is a declaration of its latest run like any effect, where the undo of an orphan is inferred from an omission. A run that is rolled back before the undo's `attempting` row withdraws the request at no cost. After that row the undo runs to its end. A compensated effect that the case asked to undo, awaited again, raises `EffectUndoneError`, a subclass of `EffectFailedError` that carries the original result. A saga whose `except EffectFailedError` calls `ctx.undo()` therefore reaches it again on every later run and finds nothing left. A body that wants the effect after all passes the error as `reissue=`.

`ctx.undo()` undoes confirmed effects only. For an owned effect that is `unknown` it waits for the operator's decision and then leaves the effect in place, whatever the decision: the outbox has no `confirmed` row for it, also when the operator chose `done`. The effect stays listed for the operator with its decision.

### 3.9 Acceptance and seals

**K7 Settle.** One Settler handler per case has one job, for a scope: recheck that the latest run of the case is acceptable for the scope, then write one row of `accepted` with that run and the scope.

- The recheck is in a transaction strictly after the one that recorded the run. The verdict is held in memory and dies with the process. The write reads nothing. No reservation row exists.
- The acceptance of the body of a run that asked to end its case is the case seal. It is final: from that row on the case is finished, its latest run is that run, and no later run of the case is read.
- The acceptance of a scope is the seal of the scope. The seal's output is the output its run recorded for the scope.

A case is **acceptable** for a scope under one of two conditions.

| Scope | Acceptable when |
|---|---|
| `''` (the body) | The case stands, is not decided and not finished, and its latest run is done |
| a step, iteration or choice `S` | The case is settled and unfinished, `S` is not sealed, the latest run ended `S`, and every read made in `S` or under it is current |

One recheck and one row serve the acceptance of a run and the case seal: a case seal needs exactly what an acceptance needs plus the run's own request to end the case, which is a field of the run. A state "accepted, asked to end, not yet finished" does not exist. One handler per case means an acceptance and a scope seal of one case never overlap.

A scope seal is a row of its own and is not read off the acceptance of a body. A step is fixed by its own reads, so a step may be sealed for a run whose body is rolled back and never accepted. That is the run-once contract of a step.

| Scope | Sealed when | What it fixes |
|---|---|---|
| `''` of a run that asked to end | the body returned and the run was accepted | the case's output. Reads stop counting, nothing re-runs, and the case exists whatever its sources say |
| `step:<fn>:<key or args hash>` | the step returned | its output and the arguments its identity was checked against |
| `each:<name>:<i>`, `loop:<name>:<i>` | the iteration ended, after the iteration before it was sealed | the state it left, and the loop's checkpoint |
| `first:<name>` | one of several waits resolved | the winning index and value |

A step, an iteration and a `ctx.first` choice run inline, in their case's own runs: each read and declaration carries the scope it was made in, and a run records each scope that ended in it with its output. A step's scope name hashes its arguments, so a step reached with different arguments is a different scope. With `key=` the scope is named by the key instead, the run records the arguments, and reaching it with other arguments raises `StepInputChangedError`.

Once a scope is sealed, its reads stop being live. A later run of the body that reaches the step reads its `sealed:` key and gets the same result without running it, whatever the step's reads have become.

**Loop checkpoints.** A run of `ctx.loop` or `ctx.each` reads one key per loop, `checkpoint:<wf>/<case>/<loop>`: the newest sealed iteration's index and output. It starts after that iteration with the state it left, and reads only the events its sealed iterations have not consumed (`events_since:`). The number of rows a run writes stays constant as the loop grows. The seal of the next iteration moves the checkpoint and, at the same timestamp, takes the read out of the live reads, so a seal never rolls back the run that read the checkpoint.

**Deadlines** are fixed differently, with no recheck. The Invoker stores a deadline row with `fire_at` when a run first records a timed read, and passes every deadline of the case to the endpoint on every later run. A named sleep, an approval timeout or a `keep_open` window is therefore fixed by the first run that reached it. `sleep_until` and `keep_open(until=)` take their deadline from data, so a run that records a different one stores it again.

**`ctx.keep_open`** is a done run with a timer read. The body returns and the run is done, but it does not ask to end the case. Its acceptance moves the base and withdraws what it omits, and the case is decided and unfinished, so its reads stay live. When the timer fires the run is rolled back, the body runs once more, and that run asks to end the case.

### 3.10 Time

**K8 Time.** Every stamp a view compares comes from Materialize's logical clock, and stamp order is commit order for the rows of one case, one scope and one effect.

Every durable row carries a stamp `at`, read from `mz_now()` just before the row is written. Settle windows, timers, budget windows, `expire_after` deadlines, error-result expiry and the window of an effect are comparisons of those stamps on the logical clock. No rule compares a process clock with a logical one. Where a view picks the newest row of a case, a scope or an effect by `at`, it needs the stamps of those rows to be in commit order. That holds because one runtime writes them and a write commits after every time already read.

### 3.11 Maintenance and recovery

**Maintenance.** A run is **stale** when it is not an owning run of its case and no scope acceptance names it. Maintenance deletes stale runs with their reads and declarations. It keeps the owning runs of every case and every run a scope acceptance names, because a seal's output is read from that run. It deletes no row of `declared`, `accepted` or the outbox of an unarchived case. Deleting a stale run changes no relation of this section.

**Recovery.** A restart runs the loops. Nothing else is needed. An invocation in flight recorded nothing, so its case is still due. A Settler verdict in memory wrote nothing, so its case is still acceptable. The two outbox states that are not final name their step: an `idle` effect is attempted when it is admissible, and an `attempting` effect is uncertain after a restart and takes the uncertain case of the attempt step. The periodic sweep is the same handler.

## 4 Programming model

The SDK is a Python library. Everything in it is declarative until a body runs: declaring views, workflows, actions and observations runs no user code. An `Endpoint` collects the declarations into a manifest and serves them over HTTP.

### 4.1 Declarations

```python
class Payment(BaseModel):
    open_chargeback: bool
    refunded_cents: int

tickets  = view("support.open_tickets",   key="case_id",  row=Ticket)   # rows start cases
orders   = view("support.orders",         key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
policy   = view("support.refund_policy",  key=None,       row=Policy)

wf = Workflow("order_exception", cases=tickets)
fraud_review = Workflow("fraud_review")                                 # cases come only from parents
```

A **view** binds a relation for point reads by its key column, with a pydantic model as its row. Only the model's fields can be read, and each field read is one key, so a change to an unread column of the row re-runs nothing. Views are declared once at module level and registered on the endpoint.

An **observation** is an external read. Its body runs only when the case has no recorded answer for the call. Observations must be safe to repeat, and must not change anything: a change is an action. A model is an observation whose body calls it: the return annotation is the structured output, and the observation's `version` names the model and prompt, so bumping it asks again.

```python
@observation("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=await carrier.status(tracking_no))
```

An **action** is a side effect. The decorator names the business key fields, the settle window, the idempotency class, the retry policy, exception types that are refusals (`retryable=`, `permanent=`), an optional budget and conflict policy, the action that undoes it, and whether an effect the engine undid runs again when it is declared again (`redo_after_undo=`, `True` by default). `changes=` names the view fields the action changes. It predicts nothing: it is metadata for a lint that fails a body that reads such a field outside a step while declaring an effect that changes it.

```python
@action("payments.reverse", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=24)),
        retry=Retry(max_attempts=5))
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

The action body classifies the outcome of each request. Returning is `ok`, and the return value is recorded with the confirmed effect. `RetryableError` and `PermanentError` are refusals: they say that this request did not write. So is an exception whose type the decorator lists: `retryable=[ConnectError]` is the author's promise that a `ConnectError` means no request was sent, and it is answered `retryable`, counted toward `max_attempts`, and ends the effect `failed` when the attempts run out. `permanent=` is the same promise for a failure that a retry will not cure. A type may be in one list only. `OutcomeUnknownError` and any other exception are the answer `unknown`, for every idempotency class: the request may have written, and the effect is uncertain. The SDK cannot do better, because it sees the body start and end and nothing of the requests the body sends. An author who knows that a failure wrote nothing says so, by a list or in the body: a body raises `PermanentError` for a failure in its own code before its first request. An effect whose body answers `unknown` is sent again with the same idempotency key inside its window, at most `max_attempts` times, and then ends `unknown`. It never ends `failed`. A timeout and a transport failure between the runtime and the endpoint are a lost response, which leaves the effect uncertain and is not counted. The idempotency class is the length of the window in which an uncertain effect is sent again with the same idempotency key. `Idempotent(ttl=)` promises that the target deduplicates by idempotency key and replays the first result for at least `ttl` plus one request timeout. `NotIdempotent` promises nothing, and its window is 0. `Retry(max_attempts=)` bounds the requests of one effect ID over its whole life. An undo action is an action like any other and takes the same parameters. An undo with `max_attempts` of 1 leaves its target in place after one transient refusal. `redo_after_undo=True`, the default, gives a declaration of a compensated effect its next issue (Section 3.7): the write happens again. `redo_after_undo=False` keeps the compensated issue: nothing is sent, an await raises `EffectUndoneError`, and `reissue=` with that error is the one way to run the effect again. The refund above keeps the default, so a refund that was reversed and is declared again is paid again. With `redo_after_undo=False` on `payments.refund` it is not.

```python
ENDPOINT = Endpoint([wf, fraud_review], actions=[refund, reverse, send_email],
                    observations=[track, classify, decide, write_reply],
                    views=[tickets, orders, payments, policy], code_version="v1")
```

`mz-agents deploy` creates the engine's tables and views from the endpoint's manifest, `mz-agents serve` serves the endpoint, and `mz-agents run` starts the runtime.

### 4.2 The running example

```python
@wf.step
async def triage(ctx: Ctx, ticket: Ticket) -> Evidence:
    order = ctx.get(orders, ticket.order_id)
    category, tracking = await ctx.all(          # one round: the model and the carrier in parallel
        ctx.observe(classify, classify_prompt(ticket)),
        ctx.observe(track, order.tracking_no, expire_after=timedelta(minutes=10)) if order.tracking_no else None,
    )
    return Evidence(order_id=ticket.order_id, customer_id=ticket.customer_id, total_cents=order.total_cents,
                    category=category, tracking=tracking.status if tracking else None)


@wf.step
async def choose(ctx: Ctx, ev: Evidence) -> Remedy:
    paid = ctx.get(payments, ev.order_id, fields=("refunded_cents",))
    rules = ctx.get(policy)
    remedy = guard(await ctx.observe(decide, decide_prompt(ev.category, ev.tracking)), ev, paid)
    if remedy.kind == "refund" and remedy.amount_cents > rules.fraud_review_over_cents:
        try:
            verdict = await ctx.child(fraud_review, ev.customer_id, FraudInput(customer_id=ev.customer_id),
                                      output=FraudVerdict, timeout=timedelta(hours=1), retain=timedelta(days=30))
        except ChildTimeoutError:
            return Remedy(kind="escalate", rationale="the fraud review did not finish in time")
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
    ctx.keep_open(timedelta(days=120))         # stay reactive to chargebacks, then end the case
    if ctx.get(payments, ticket.order_id, fields=("open_chargeback",)).open_chargeback:
        ctx.act(send_email, Email(case_id=ctx.key, purpose="chargeback", customer_id=ticket.customer_id,
                                  body=CHARGEBACK_NOTICE))
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    ev = await ctx.step(triage, ticket)
    remedy = await ctx.step(choose, ev)
    if remedy.kind == "refund":
        try:
            await ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents))
        except EffectFailedError as e:
            remedy = Remedy(kind="escalate", rationale=f"the payment provider refused the refund: {e}")
    body = await ctx.observe(write_reply, f"Write a short reply. remedy={remedy.kind} why={remedy.rationale}")
    await ctx.act(send_email, Email(case_id=ctx.key, purpose="resolution", customer_id=ticket.customer_id,
                                    body=body))
    return remedy
```

The code is straight-line Python with ordinary control flow. It may branch on anything it read and may change between code versions. Nothing says "when the chargeback flag changes, do this": the body read `open_chargeback`, so it re-runs when the flag changes, and the run that returns `reply_only` omits the refund, which the engine withdraws or undoes once that run is accepted. The same holds in the other direction: if the chargeback is withdrawn after the refund was reversed, the body declares the refund again, and that declaration is the refund's next issue, so the refund is paid again. The body says "refund unless a chargeback is open", and the engine keeps the world at what the body says. A body that must not pay twice reads the fact that says so and does not declare the refund. `choose` reads the policy, but once it is sealed, a later policy change does not re-ask the reviewer about a refund already made. `guard` applies invariants the model is not trusted with, such as a refund that exceeds what remains of the charge. A step is also the place to read a field the body's own effect changes. `refund` declares that it changes `refunded_cents`. `choose` reads that field inside the step, so the refund it chose does not re-decide it. A body that read the field outside a step would be rolled back by its own refund, and the `changes=` lint rejects it.

Prompts are memo keys. A recorded model answer is read back only while the observation, its version and the prompt are unchanged, so each prompt holds only what the answer should depend on. `decide_prompt` takes the category and the tracking status, not the whole evidence object.

### 4.3 The context API

| Call | Returns | Reads or declares |
|---|---|---|
| `ctx.read(view, key, fields=)` | a typed row or `None`, at once | one `row:` key per field |
| `ctx.get(view, key, fields=)` | a typed row, pending until it exists | the same |
| `await ctx.until(view, key, predicate, timeout=)` | the row once the predicate holds, or `None` at the deadline | the row and an `after:` timer |
| `await ctx.observe(observation, *args, expire_after=, timeout=)` | the observation's result | `result:<fp>`, and a request if unanswered, or a `race:` key with a timeout |
| `await ctx.approval(name, show=, material=, queue=, timeout=)` | a `Decision` | `result:<fp>`, or a `race:` key with a timeout |
| `await ctx.act(action, args, timeout=, reissue=, compensates=, on_unknown="wait")` | the action's result | `issue:` and `outcome:<id>`, and declares the effect. `decision:<id>` when the effect is `unknown`. Unawaited, fire and forget |
| `await ctx.step(fn, *args, key=, timeout=)` | the step's result | `sealed:` once sealed, else the step's own reads |
| `await ctx.child(workflow, key, input, output=T, timeout=, retain=)` | the child's result | `result:case:`, and declares the child |
| `async for it in ctx.each(name, items, init=)` | one iteration per item, with state | `checkpoint:` and the iterations after it |
| `async for it in ctx.loop(name, init=)` | iterations until `it.stop()` | the same |
| `await ctx.first(*waits, name=)` | `(index, value)` of the first to resolve | `sealed:` once sealed |
| `await ctx.all(*waits)` | a tuple | every item, in one round |
| `await ctx.sleep(duration, name=)`, `ctx.sleep_until(when, name=)` | `None` at the deadline | `after:`, with a fixed deadline |
| `await ctx.signal(name, timeout=)` | the first event's payload | `events:`, or a `race:` key with a timeout |
| `ctx.events(name)` | every payload sent under `name`, oldest first | `events:` |
| `await ctx.undo()` | `None` once nothing is in flight and every undo confirmed | `undoable:`, and declares the undo of its newest entry |
| `ctx.keep_open(duration, until=, name=)` | nothing | an `after:` timer |
| `ctx.now`, `ctx.key`, `ctx.log(msg, **fields)` | `read_at` as a datetime, the case ID, a log row | |

Awaiting a `Pending` is what records its declaration and looks its key up. If the key is present, the value is returned. If absent, the round ends `pending`. If the snapshot does not hold the key, the round ends `needs`. `ctx.all` looks up every item before it stops, so independent reads and calls cost one round together. The exceptions that end a round are `BaseException` subclasses, so `except Exception` in user code cannot swallow them. A `Pending` that is created and never awaited fails the run, except an effect handle, which is fire and forget.

Errors are typed. `EffectFailedError`, `EffectUndoneError(EffectFailedError)`, `EffectAbandonedError(EffectFailedError)`, `EffectUnknownError` and `EffectSupersededError` come from awaited effects. `ChildFailedError`, `ChildInputMismatchError` and `StepInputChangedError` come from identity checks. `ChildTimeoutError`, `ObservationTimeoutError`, `SignalTimeoutError` and `EffectTimeoutError` come from deadlines, and a `ctx.step` timeout raises `ChildTimeoutError`.

`reissue=` takes the error of the effect it reissues, an `EffectFailedError` of a `failed` effect or an `EffectUndoneError`. It takes the `EffectUndoneError` whatever `redo_after_undo` says: a body can always run an undone effect again by choice. The SDK raises `UsageError` for the two errors of an `unknown` effect, `EffectUnknownError` and `EffectAbandonedError`. An `unknown` effect is reissued by `ctx.act` itself, on the operator's decision and on nothing else.

```python
receipt = await ctx.act(refund, args)
```

If the refund ends `unknown`, this line is pending until an operator decides. On `reissue` it declares the refund's next issue and returns that issue's receipt. The operator who chooses `reissue` accepts that the refund may be paid twice. On `done` it returns the receipt the operator recorded. On `abandon` it raises `EffectAbandonedError`, which an `except EffectFailedError` catches. A body that wants to act on the doubt itself opts out per call:

```python
try:
    receipt = await ctx.act(refund, args, on_unknown="raise")
except EffectUnknownError:
    return Remedy(kind="escalate", rationale="the refund's outcome is unknown")
```

With `"raise"` the call reads no decision and never waits for one. A later `ctx.act` of the same effect with the default waits as above.

### 4.4 A worked trace

The body above, with a $300 refund over a $200 auto limit. `t0` is when the ticket row appears.

1. **Ticket arrives.** The case exists and has no run, so it is due. The Invoker warms the snapshot with the case's `input:` and `version:` keys.
2. **Run 1.** The body reads `open_chargeback` (false), fixes the 120 day `keep_open` deadline, and enters `triage`, which reads the order and asks the model and the carrier at once. The response is `pending` on two `result:` keys. The Invoker records the run, has the Caller answer both calls inline, and runs the case again at once.
3. **Run 2.** `triage` returns, so its scope ended in this run. The body enters `choose`, which asks the model for a remedy. Pending on that call, answered inline.
4. **Run 3.** `choose` reaches the approval. The response is `pending` on a `race:` key with `fire_at = t + 4h`, and the deadline is fixed. The case is a root and its latest run is valid, so the case stands and the request appears in `approvals`. The Settler finds `triage` acceptable, with every read made in it current, and writes its seal.
5. **Chargeback.** `open_chargeback` turns true. Run 3 is rolled back, the case stops standing, the request leaves the queue at once, and the case is due. Run 4 reads the flag, declares the notice mail and returns `reply_only`. The run is done and valid, so the case stands: the notice mail is valid, passes its settle window and is sent. The Settler rechecks run 4 and accepts it. Run 4 is the base, and the case is decided and unfinished. No refund was ever declared, so the acceptance withdraws nothing that was admitted.
6. **The flag clears.** Run 4 is rolled back. Run 5 reaches `triage`, which answers from its seal, and `choose`, which runs again with its model answer recorded and finds the same approval request with the deadline that was fixed. Run 5 is pending. The owning runs are runs 4 and 5. The notice mail, which run 4 declared and run 5 omits, is held: it stays owned and is not an orphan.
7. **Approval.** The reviewer approves. Run 6 gets the decision, `choose` returns, and the body declares the refund and awaits its outcome. Pending. The Settler seals `choose`.
8. **The gate.** Run 6 is pending and valid, so the refund is valid. After the settle window the refund is admissible. The gate handler reads `admissible`, writes `attempting`, sends `POST /act`, receives a receipt and writes `confirmed` with the result. `outcome:` appears and run 6 is rolled back. The next runs obtain the reply text, declare the reply mail and await it, and the mail passes the gate. The run after returns the remedy. It is done, and the Settler accepts it. The base moves to that run, which omits the notice mail, so the notice mail is withdrawn. It is `confirmed` and no case owns it: an orphan. Its action declares no undo and the workflow has no revisit handler, so it stays in the `orphans` view. The case stays open under `keep_open`.
9. **A late chargeback.** On day 30 the flag turns true again. The next run declares the chargeback notice, which is the effect that confirmed in event 5, so the case owns it again and no second mail is sent. The run returns `reply_only` and omits the refund and the reply mail. Until it is accepted, both are held. Once the Settler accepts it, the refund is a confirmed orphan whose action declares `undo=reverse`. Its undo case `undo:payments.refund` declares the reversal. The only asker of the refund is this case, and it is decided, so the reversal is admissible and passes the gate. When the reversal is `confirmed`, the refund is `compensated` and its business key is free. Had the flag cleared before the acceptance, the refund would never have been an orphan. If the flag clears after the reversal, the next run declares the refund again, reads its `issue:` key, and declares the refund's next issue, which is paid after its settle window. That is the default. With `redo_after_undo=False` on `payments.refund` the key stays, the await of the refund raises `EffectUndoneError`, and no second payment is requested unless the body passes the error as `reissue=`.
10. **Day 120.** The `keep_open` timer fires, the latest run is rolled back, and the body runs once more and asks to end the case. The Settler accepts that run. The acceptance is the case seal: the case is finished and owns exactly what its sealed run named.

### 4.5 Handlers and checks

```python
@shipping.revisit
async def recall(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall_shipment, Recall(order_id=e.args.order_id), compensates=e.effect_id)

@payout.hold_while
def bank_down(ctx: Ctx, args: Payout) -> bool:
    row = ctx.read(health, "bank", fields=("healthy",))
    return row is None or not row.healthy          # fails closed
```

Each is a workflow the SDK derives and lists in the manifest. `revisit:<wf>` is a full body that receives the orphans whose action declares no undo. `compensates=` names the orphan. When the recall is `confirmed`, the shipment is `compensated`, leaves the next `Revisit` and frees its business key. `hold:<action>` is a check: its cases are effects, its input is `{effect_id, args}`, its output is a bool, and it may only read. An effect is admissible only while its check returned `false` on current data.

### 4.6 Applications, operators and tests

Application code talks to the engine with SQL, wrapped by `Client`. `client.start(wf, key, input)` returns a `CaseHandle` with `result(timeout=)`, `send(name, payload)`, `cancel()` and `describe()`. `client.approvals(queue)` and `client.respond(request, outcome, approver=)` serve a reviewers' UI. `client.pause`, `client.resume` and `client.resolve_conflict` act on the gate. A resolution names the version that gets a contended business key, and it also opens a business key that a `failed` effect holds to the version it names. `client.unknown_effects()` lists the effects that ended `unknown`, and `client.decide(effect_id, choice, by=, result=)` records the one decision of an effect as `reissue`, `done` or `abandon`. It refuses an effect that is not `unknown` and an effect that has a decision. `client.rollout(wf, to, plan=True)` previews a code change (Section 5.9). Every write is a row that the runtime sees as soon as Materialize ingests it, and none of these calls waits for the workflow to react. The client sets `transaction_isolation = 'strict serializable'` on its connection.

`mz-agents why <workflow> <case>` prints what a case waits on, including the steps, iterations and children under it, the approvals it asks, the effects that wait at the gate with the first reason each waits, the effects it holds, the undos that run or wait for it, and the timer that ends a `keep_open`.

Three test tools cover three grains. `run_step(fn, *args, rows=, answers=, now=)` runs a step or a whole body in memory through the endpoint's own invoke handler. `check_stable(wf, input, world, answers, apply)` runs a body, lets each declared effect happen in an in-memory world, runs again, and fails naming the first declaration that went away, which is the instability that would make an accepted run withdraw its own effect. `Simulation` runs the real engine and runtime against a scratch database on a compressed clock.

## 5 System design

### 5.1 Architecture

```
  source systems ──CDC──▶ ┌──────────────────────────────────────────┐
  (orders, payments, ...) │ Materialize                              │
                          │   tables:  runs intents accepted declared│
  Client (SQL) ──────────▶│            requests results facts outbox │
                          │   views:   cases owning_runs current     │
                          │            rollback due standing decided │
                          │            admissible acceptable         │
                          └───┬─────────────────────────────┬────────┘
                   SUBSCRIBE  │ due, open_calls,            │ INSERT
                              │ admissible, acceptable      │
                          ┌───▼─────────────────────────────┴────────┐
                          │ runtime (one per engine schema)          │
                          │   Invoker  Caller  gate  Settler         │
                          │   sweep    maintenance                   │
                          └───┬───────────┬──────────┬───────────────┘
                 POST /invoke │  POST /tool│          │ POST /act
                          ┌───▼───────────▼──────────▼───────────────┐
                          │ endpoints (stateless HTTP, one per code  │
                          │ version): workflow, observation, action  │
                          └──────────────────────────────────────────┘
```

Three kinds of process exist. **Materialize** holds all durable state and computes every validity, ownership and admission decision. The **runtime** is the only process that connects to Materialize besides clients. It subscribes to four views, point-reads others, and moves rows. It runs as one process per engine schema, and a restarted runtime starts after the one before it has stopped. **Endpoints** host user code behind HTTP, hold no state between requests, and never connect to Materialize. One runtime can talk to many endpoints, each serving one code version of a set of workflows. `mz-agents dev` runs an endpoint and a runtime in one process for development, still talking HTTP.

### 5.2 Durable state: insert-only tables

The engine's state is a small set of tables, all insert-only. Rows are never updated. Views read the newest row per identity, and maintenance deletes only rows no view reads, or moves the rows of an archived case. Every row carries a stamp `at` from the logical clock.

| Table | One row per |
|---|---|
| `runs` | run: (workflow, case, version, status, finished, output, error, reason, suspended_on, read_at, code_version). `version` is the run number, and `finished` says the run asked to end the case |
| `intents` | thing a run read or declared, with the scope it was made in: kind `read` (key, value seen or NULL, `fire_at`, race `ref`), `effect` (action, business key, args, issue, `reissue_of`, `ready_at`), `child` (workflow, case, input, retention), `scope` (output and arguments of a scope that ended in the run) |
| `accepted` | acceptance: (run, scope, at). Scope `''` accepts the body, and any other scope is that scope's seal |
| `declared` | (case, kind, ref): one for every effect and every child a recorded run of the case declared. Written with the run, deleted only when the case is archived |
| `requests`, `results` | observation (kind `tool`) or person request by fingerprint, and each answer, with `expires_at` for `expire_after` and error results |
| `facts` | client write: `start` with the input, `event` with a payload, `cancel` |
| `outbox` | effect transition: `attempting`, `retryable`, `confirmed`, `failed` or `unknown`, with `result`, `compensates` and `retired` |
| `seals` | fixed deadline of a timed read (`timer:`, with `fire_at`), and the `expires_at` of a retained child's result |
| `approval_responses` | reviewer's answer |
| `pauses`, `conflict_resolutions`, `rollout` | operator input |
| `logs` | `ctx.log` entry, written with the run |
| `archive_runs`, `archive_intents`, `archive_outbox`, `archive_seals` | rows of archived cases, with `archived_at`. No view reads them |

The rules of Section 3 read six of these tables: `runs`, `intents`, `accepted`, `declared`, `outbox` and `conflict_resolutions`. No transaction writes two outbox rows together.

### 5.3 The engine as views

The views are organized in layers. Each file reads only the ones before it: generated relations from the manifests, then cases and ownership, then current values and validity, then the agenda, then the gate, then operations. Below are representative definitions, trimmed.

**Acceptance and ownership.** `base` is the run of the newest body acceptance per case. `finished` is `base` joined to `runs` where the run asked to end, with the run's output. `latest` is `base` for a finished case and the newest run otherwise. `owning_runs` is K3. No other view has an arm of its own for a finished case.

```sql
CREATE VIEW base AS
SELECT DISTINCT ON (r.workflow, r.case_id) r.workflow, r.case_id, r.run_id, r.version, r.finished
FROM accepted a JOIN runs r ON r.run_id = a.run_id
WHERE a.scope = ''
ORDER BY r.workflow, r.case_id, a.at DESC;

CREATE VIEW owning_runs AS
SELECT r.workflow, r.case_id, r.run_id, r.version
FROM runs r
JOIN latest l ON l.workflow = r.workflow AND l.case_id = r.case_id
LEFT JOIN base b ON b.workflow = r.workflow AND b.case_id = r.case_id
WHERE r.version BETWEEN coalesce(b.version, 0) AND l.version;
```

`seal_state` gives, per (case, scope), the `accepted` row joined to its run, with the output from the run. `reached` is the recursive view of the sealed scopes an owning run reaches.

**Which cases exist** is a `WITH MUTUALLY RECURSIVE` view over three relations. `sourced` is the union of case-relation rows, `start` facts, child declarations of owning runs of found cases, handler and undo cases derived from orphans, and finished cases. `found` removes cancelled cases. `orphaned` is the effects in state `attempting` or `confirmed` that compensate nothing and that no found case owns. The recursion is needed because a child exists only while its parent does, and an undo case exists only while its target is an orphan. The recursion passes through negation, so it has a unique fixpoint only under a condition: no handler case, undo case or descendant of one declares an effect that can be an orphan, and child nesting is acyclic. The SDK enforces the first for revisit handlers, and `cases` fails with `ERROR AT RECURSION LIMIT` otherwise.

**Every key's current value.** `current_base` unions the world's live keys, events, event tails, loop checkpoints, call results, approval answers, timers as temporal filters, effect outcomes from `effect_state`, child results and scope seals from `seal_state`, version assignments, the lists of `undoable:`, operator decisions and issues. `current` adds race keys.

```sql
UNION ALL SELECT DISTINCT i.key, jsonb_build_object('fired_at', i.fire_at), i.fire_at
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'after:%' AND mz_now() >= i.fire_at      -- a timer
```

The timer arm is the whole timer implementation. At `fire_at`, Materialize's temporal filter adds the row, `current` changes, the recorded absent read stops matching, and the case is due.

**The world as live keys.** `world_rows` turns every declared relation's columns into `row:` keys and is not indexed. `world` keeps only the rows some live read names, by semi-joining each relation on its key column against the row IDs parsed from live reads, so `current` grows with the unfinished cases and not with the user relations. The Invoker reads a key no live read names yet from `world_rows`, and recording the read brings it into `current` at the same timestamp.

**Validation** is one join.

```sql
CREATE VIEW rollback AS
SELECT DISTINCT rd.run_id
FROM live_intents rd
LEFT JOIN current cur ON cur.key = rd.key
WHERE rd.kind = 'read' AND cur.val IS DISTINCT FROM rd.val;
```

`live_intents` is the intents of the latest run of each unfinished case, minus everything made in a sealed scope, plus the absent read of a sealed scope's own `sealed:` key for every run but the one the seal names, plus the effects of reached sealed scopes.

**Levels.** `unsettled` is the recursive view of the cases that are not settled. `standing` is the settled cases whose latest run is neither failed nor in `rollback`. `decided` is the cases in `standing` whose latest run is their base.

```sql
CREATE VIEW decided AS
SELECT s.workflow, s.case_id
FROM standing s JOIN base b ON b.workflow = s.workflow AND b.case_id = s.case_id AND b.run_id = s.run_id;
```

`held_effects` lists the effects no case in `standing` names through its latest run, for body and sealed-scope effects alike. `undo_waits` lists the effects whose askers include an existing case that is not in `decided`. Askers are a positive recursion over the stored table `declared`, so the view adds no negation to the recursion of `cases`. `asked_undo` lists the confirmed effects whose owners ask for the undo, by the three conditions of Section 3.8.

**Scheduling.** `due` is the Invoker's work queue: an existing, unfinished case that never ran or whose latest run is in `rollback`, with the first changed key as its reason. `acceptable` is the Settler's queue: for scope `''`, the cases in `standing` and not in `decided` whose latest run is done, and for a step, iteration or choice, the scopes of settled cases whose reads are current, an iteration once the iteration before it is sealed.

**The gate.** `effect_state` reports `compensated` for an effect when the newest row of an effect that compensates it is `confirmed`, `idle` for an effect with no row and for one whose newest row is `retryable`, and the newest row otherwise. `wanted_versions` is, per case and business key, the effects the latest run names, else the effects the case owns, while they are idle.

```sql
CREATE VIEW admissible AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow, c.compensates
FROM candidates c
JOIN effect_state s ON s.effect_id = c.effect_id AND s.state = 'idle'
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (SELECT FROM held_effects h WHERE h.effect_id = c.effect_id)
  AND NOT EXISTS (SELECT FROM blocked_admissions b WHERE b.effect_id = c.effect_id)
  AND (c.compensates IS NULL
       OR EXISTS (SELECT FROM asked_undo a WHERE a.effect_id = c.compensates)
       OR (EXISTS (SELECT FROM orphans o WHERE o.effect_id = c.compensates)
           AND NOT EXISTS (SELECT FROM undo_waits w WHERE w.effect_id = c.compensates)))
  AND NOT EXISTS (SELECT FROM key_holders k
                  WHERE k.action = c.action AND k.key = c.key AND k.effect_id <> c.effect_id
                    AND NOT (k.state IN ('failed', 'unknown') AND c.reissue_of = k.effect_id)
                    AND NOT (k.state = 'failed' AND c.chosen));
```

`candidates` carries `chosen`, which is true for the effect an operator's resolution of the business key names. `key_holders` lists every effect that is not idle and not compensated, so a `failed` effect keeps its business key against every version but its reissue and the one an operator chose. The operator's view of the gate lists, for every wanted business key with no holder, the first reason it is not admissible: no valid version, a held declaration, a conflict, a pause, `hold_while`, a budget, the settle window, or for an undo the wait for its askers. The engine names this view `held`. The name covers every reason an effect waits at the gate and is wider than the held state of Section 3.5. `stuck_compensations` lists the orphans whose undo is `failed` or `unknown`.

### 5.4 Why views

**One definition, evaluated continuously.** "Is this run still valid" is a join of recorded reads with current values. Written once as `rollback`, it is evaluated for every live read on every change to any input, by the dataflow, at the cost of the change rather than the cost of a scan. A scheduler that polled would either scan everything or maintain its own index of who read what. A rolled back run still costs a full execution of the body over HTTP and two transactions.

**Time is data.** Timers, settle windows, budget windows, `expire_after` deadlines and retained-child expiry are all `mz_now()` predicates. Each becomes true at its instant and propagates. The runtime has no timer wheel and no cron. A restart loses no deadline because no deadline lives in a process.

**Consistency comes from the database.** Every view is consistent as of one logical timestamp, and every runtime read is strictly serializable with respect to every write. Every binding write relies on exactly this: a read issued strictly after a run's record sees the record and every invalidation committed before the read. The recursive views make a child's existence depend on its parent's owning runs, and an undo's existence depend on its target being an orphan, without any process tracking either.

**The runtime is restartable.** It holds three things in memory: the snapshot of an invocation in flight, the verdict of a Settler recheck, and the set of fresh effects. A crash erases all three, and the tables say what to do next. The runtime does own some timing and accounting: the window check and the answer table of the gate, retry backoff, inline answering of calls, and the maintenance schedule.

**Operators get the engine's reasoning as queries.** What is due and why, what waits at the gate and why, what is held, what conflicts, what is an orphan, which compensations are stuck, what each case returned: each is a view, queryable with any SQL client, exact as of a timestamp.

### 5.5 Runtime loops

The runtime runs four subscription loops, an effect sweep and a maintenance timer.

```
due          -> Invoker  run a case's body, record the run
open_calls   -> Caller   answer an observation, record the result
admissible   -> gate     attempt and send an effect, record outbox rows
acceptable   -> Settler  recheck a run's scope, record the acceptance
```

**Watching.** A `Watcher` holds `SUBSCRIBE (<select>) WITH (PROGRESS)` on its own connection and keeps the view's rows in memory, applying updates only once a progress message closes their timestamp. A `WorkQueue` hands each row to a handler, at most once in flight per row key, with bounded concurrency and exponential backoff on failure. When a handler returns, the queue reads the logical time after its writes and does not offer that row again until the watcher's frontier has passed it. A subscription is needed for liveness only. Every handler takes its decision at a read of its own, so a stale row in a watcher's copy causes no binding write.

**Invoking.** For a due case the Invoker opens a read transaction, takes `read_at`, and warms the snapshot with the case's input keys, every key its previous run read and its `version:` key, which picks the endpoint and is recorded as a read. It does not read `due` in that transaction: a run recorded for a case that is not due is recorded rolled back or is never read. It passes the case's fixed deadlines and the previous run's effect `ready_at` values, then runs the round loop:

```
runtime                                         endpoint
   │ BEGIN read txn; read_at := mz_now()            │
   │ fetch warm keys at read_at                     │
   │──── invoke(round=1, snapshot) ───────────────▶ │ run the body from the top
   │◀─── needs(missing=[k1,k2]) ──────────────────── │ touched k1 (not in the snapshot)
   │ fetch k1,k2 at read_at                         │
   │──── invoke(round=2, snapshot ∪ {k1,k2}) ─────▶ │ run the body from the top
   │◀─── pending | done | failed ─────────────────── │
   │ COMMIT read txn                                │
   │ write txn: runs, intents, declared, requests, deadlines, logs
```

Every response is verified before it is used: fingerprints, effect IDs and scopes are recomputed from the invocation request, and a violation records nothing. The `declared` rows are one `INSERT ... SELECT` over the run's effect and child intents, in the transaction that records the run. A transaction that runs out of rounds (`max_rounds`) or time (`max_hold`) restarts at a fresh `read_at` with every key learned so far, for as long as each transaction learns a new key, up to `max_keys`.

**Calls answered inline.** When a run waits only on observations it asked for the first time, the Invoker records the run and its requests, has the Caller answer them exactly as it would from `open_calls`, and runs the case again at a fresh `read_at` without waiting for `due`. One invocation answers at most `RuntimeConfig.eager_calls` calls (default 4) in at most `eager_time` (default 30 s). `eager_calls=0` leaves every call to `open_calls`. A runtime that stops mid-call leaves a request with no result, which `open_calls` lists, and the call is made again.

**Calling.** The Caller answers observations on the endpoint that declares them, with each one's retry policy. A model runs inside an observation's body, in the endpoint, so the runtime holds no model credentials. A call stays in `open_calls` until a result lands.

**The gate** has one handler per (action, business key) and two steps, as in Section 3.7.

- `attempt(e)` takes the in-process lock of the business key and reads the state of `e`. If `e` is idle, it reads `admissible` and inserts `attempting` if `e` is there. If `e` is `attempting` and not in the process's set of fresh effects, it compares the window against `ttl` minus the client timeout, and inserts `attempting` inside the window and `unknown` outside. In any other state it does nothing. After an `attempting` row it adds `e` to the fresh set and calls `send`.
- `send(e)` removes `e` from the fresh set, sends `POST /act`, and writes the answer by the table of Section 3.7: `confirmed`, `retryable`, nothing, `failed` or `unknown`. Dirty is one query, an `attempting` row of `e` directly followed by another. Left is a count of the `attempting` rows of `e` against `max_attempts`. An undo's `confirmed` row is one row like any other.

The subscription to `admissible` delivers the idle effects. A sweep, on start and every `RuntimeConfig.sweep` (default 60 s), queries the effects in state `attempting` that are not fresh and passes each to `attempt`. The retry policy's backoff delays the next attempt step of an effect that was refused. It is runtime timing and no rule reads it.

**Settling.** The Settler's queue is keyed by (workflow, case), so one handler is in flight per case. The handler rechecks `acceptable` for the scope and inserts one row into `accepted`. It does not ask whether the run ends the case. When it accepts the ending run of a child that every parent declared with `retain=`, it stores the result's `expires_at`.

**Maintenance** runs every `maintenance_every` (default 5 minutes) and executes the statements of Section 5.8.

### 5.6 The endpoint protocol

The endpoint serves five routes. `GET /manifest` returns the declarations. `POST /invoke` runs one round of one case. `POST /tool` and `POST /act` run an observation or action body. `GET /healthz` answers liveness. Every route but `/healthz` requires the protocol version header, and a shared bearer secret when one is set. The protocol version is 1, and it is the only one supported.

**Manifest.** The manifest lists workflows (case relation, steps, children, revisit handlers), views with their key columns and fields, actions (business key fields, args schema, settle window, idempotency window, retry, budget, conflict policy, undo, `redo_after_undo`), observations (the wire's `tools`), and the derived check, handler and undo workflows. `mz-agents deploy` generates the engine's DDL from the union of the manifests of every served code version.

**Invoke.** The invocation request carries the workflow, case, reason, `read_at`, the snapshot (`values` for present keys, `absent` for absent ones, and a key in neither is not in the snapshot), and the case's fixed deadlines. The response carries a status (`needs`, `pending`, `done`, `failed`), the reads (keys only, with `fire_at`, `ref` and scope), unanswered calls, approvals, effects with the effect each reissues, children, the scopes that ended in the round, the output, `finished`, `suspended_on`, an error, and log entries. The endpoint never sees `ready_at`, budgets, pauses or conflicts.

**Values and identity.** Values are JSON exactly as Materialize's `jsonb` renders them, with numbers parsed as arbitrary-precision decimals. Identities are hashes over canonical JSON (RFC 8785 [12]): `H(tag, doc)` is the first 32 hex characters of `sha256(JCS([tag, 1, doc]))`, where the tag separates kinds of identity and `1` is the protocol version. A conformance vector file lets an SDK in any language check its hashing.

**Act.** `POST /act` carries the action, effect ID, idempotency key (equal to the effect ID), arguments and attempt number. The response is `ok` with a result, or an error classified `retryable`, `permanent` or `unknown`. The gate writes each by the table of Section 3.7. A timeout and a transport failure are a lost response.

### 5.7 Recovery

A restart runs the loops, and the runtime has no recovery path of its own. On start it sets `transaction_isolation = 'strict serializable'` on every connection and refuses to start if the setting does not take. It loads manifests and pins the rollout row of each workflow it serves at exactly one code version (Section 5.9). Then the loops start, and the views say what is due, open, admissible and acceptable. An invocation that was in flight recorded nothing, so the case is still due. A call that was in flight is still open and is made again. An acceptance whose recheck passed and whose row was not written left nothing behind, so the case is still acceptable. An effect whose `attempting` row was written is uncertain, and the first pass of the sweep hands it to the attempt step: sent again inside its window, `unknown` outside it. A timer that fired during the outage is present in `current` the moment the subscription starts.

### 5.8 Maintenance, archiving and export

Because tables are insert-only, maintenance is a set of statements, each derived from a view. The model treats each statement as one step.

**Deletes.** Stale runs and their intents go: `stale_runs` is the runs that are not in `owning_runs` and that no scope acceptance names. Results replaced by a newer result go. The calls, approvals, answers, logs and event facts of cases finished more than `RuntimeConfig.retention` ago (default 7 days) go. Maintenance deletes no row of `declared`, `accepted` or the outbox of an unarchived case.

**Archiving.** A case finished more than `retention` ago whose effects are all final moves to the `archive_` tables: every effect it owns is `confirmed`, `failed` or `compensated`, none it declared is `attempting`, `unknown` or inside a budget window, no orphan it declared awaits an undo or a handler, and every child it declares is finished. Its runs, intents and deadline rows move, its `accepted` and `declared` rows are deleted, and its `start` fact is deleted, so the case ID is free. A case that another source still names stays until a later pass. A retained child whose result expired is archived whatever names it. The statements run in an order under which every intermediate state reads correctly: effects are retired before declarations leave, so none becomes an orphan.

**Compaction of the outbox.** An effect that only archived cases declared and that is no orphan is compacted. A `confirmed` or `failed` one gets a copy of its newest row with `retired` set, which keeps its business key and its outcome readable, and its earlier rows move. A compensated one moves whole, with the rows of its undo.

**Export.** `mz-agents export --since <time>` writes the runs, intents, outbox rows and deadline rows stamped at or after a time, from the hot tables and their archives, as JSON lines `{table, archived_at, row}`.

### 5.9 Code versions and rollout

Each endpoint serves one code version. A `rollout` row per workflow names the served version, an optional canary and its percentage, and whether the rollout is draining. `assigned_version` assigns each case a code version, and every run records its `version:` key as a read, so changing the rollout re-runs the affected cases on the other code version. Derived cases run the code version of the workflow they act for. Every `/invoke` carries its code version, and an endpoint serving a different one refuses the request.

The engine keeps no history to version. Another code version re-executes against the same keys and declares whatever its code declares. Observations whose name, version and arguments did not change are read from the ledger, sealed steps answer from their seals, and approval requests whose material did not change keep their answers and deadlines. What the other code stops declaring is withdrawn once its run is accepted and, if confirmed, undone by the ordinary rule.

Because that last clause can reverse confirmed work, a rollout is previewed. `client.rollout(wf, to, plan=True)` and `mz-agents rollout plan` invoke the target version's endpoint for each case the rollout would move, with the reads its latest run recorded, through the same round loop, and write nothing. The plan reports, per case, what the target code withdraws, newly declares, asks again and would undo or revisit. `rollout apply` raises `RolloutRefused`, writing nothing, when the plan would undo or revisit a confirmed effect, unless forced. A runtime that serves a workflow at exactly one code version moves its rollout row to that version on start, so a single endpoint redeployed with changed code re-runs every unfinished case on it without a plan.

### 5.10 Tracing

With the `otel` extra installed (`opentelemetry-api`), the runtime emits spans through the tracer provider its process configures: one around each invocation of a due case, each attempt step, each `/act` call and each acceptance. Attributes are prefixed `mz_agents.`. Without a configured provider the spans are no-ops.

## 6 Correctness

The guarantees below are properties of the execution model of Section 3, under the assumptions of Section 6.1. Section 6.3 says how each is checked and where the checks stop. The link from the model to the SQL and the Python is a refinement map written by hand, and no proof covers it.

### 6.1 Assumptions

**Scope.** One runtime process at a time. It may crash at any step and restart. Several runtimes at once, failover, upgrades of the engine and throughput are out of scope.

| # | Assumption |
|---|---|
| H1 | Materialize is strictly serializable for the runtime's statements, and a read transaction reads every key at one timestamp. Every connection sets `transaction_isolation = 'strict serializable'`, and the runtime refuses to start otherwise. This rests on Materialize's documented behavior, which this work does not check. |
| H2 | At most one runtime process runs against an engine schema. A restarted runtime starts after the one before it has stopped. Nothing in the system enforces this: whoever supervises the runtime must. |
| H3 | A body is a function of its snapshot, `ctx.now` and the code version. It does no I/O outside `ctx`, reads no other clock and uses no randomness. The SDK enforces what it can and documents the rest. |
| H4 | An observation may be made more than once. |
| H5 | An action body classifies the outcome of a request honestly. `ok` means the write happened. `retryable` and `permanent` mean that this request did not write. `unknown` means either. An exception type listed in `retryable=` or `permanent=` is the author's promise that such an exception sent no request or wrote nothing. An exception the body does not classify and the author does not list is `unknown`. A lost response, where no answer reaches the runtime, also means either. A refusal says nothing about an earlier request for the same effect: a target, or a gateway in front of it, may refuse a request for an effect it already wrote. The target of an action with a window deduplicates by idempotency key, and replays the first result, for at least `ttl` plus one request timeout. |
| H6 | Rows of one table that a view orders by `at` carry stamps in commit order. This holds because one runtime writes them and a write commits after every time already read. |
| H7 | No handler case, undo case or descendant of one declares an effect that can be an orphan, and child nesting is acyclic. The SDK enforces the first for revisit handlers. The `cases` view fails with an error at a recursion limit otherwise. |
| H8 | For liveness only: every runtime loop that has work takes its next step, a dead runtime restarts, the endpoint answers, the world's rows reach Materialize, and inputs change finitely often. |
| H9 | An `unknown` effect is reissued only on an operator's decision to reissue it. An effect has at most one decision, written while it is `unknown` and never taken back. The SDK enforces the first: the only path to that reissue is `ctx.act` applying the decision it read, and `reissue=` refuses the errors of an `unknown` effect. `Client.decide` enforces the second. |

### 6.2 Guarantees

Each guarantee carries the number of the property in `formal/MODEL.md` that states it. Safety properties hold in every reachable state, with crashes at every step. Recovery has no property of its own.

**Seals.**

- A seal, once written, never changes. A finished case stays finished with the same sealed run, a sealed scope keeps its run, and the run a seal names is kept with its output (S1).
- A finished case is owned by its sealed run and by no other run, whatever is recorded after the seal (S2). No effect of a sealed run is an orphan, whatever the parent of the finished case declares (S3). A finished case exists and stands, and the effects that may be admitted for it are exactly those of its sealed run (S4).
- A run recorded after a seal it does not agree with never stands (S5). The run that stands for a case computed with the sealed output of each of its sealed steps (S6).
- Every accepted run, the sealed run of a case included, was at some instant after its record the latest run of its case, done, valid, and of a settled case (S7, O1).

**Ownership and hold.**

- If an effect is an orphan and an existing case declared it, a run of that case that was valid omits it, and so does every later run (O2). A child that was declared and has stopped existing was dropped by a run of its parent that was valid, and by every later run (O3). So a run that was never valid withdraws nothing.
- An `attempting` row is written for an idle effect only if the newest run of a settled case names it, is valid and did not fail (O4). This covers the first request and every retry after a clean refusal.
- An `attempting` row is written for an idle undo only if every case that asked for its target, itself or through a child, and still exists, is decided. A case does not count when its newest run names the undo, is valid and did not fail, and the case is settled. A parent does not count when it is an asker only through such cases (O5).
- An `attempting` row is written for an idle undo while an existing case owns its target only if the newest run of every such case names the undo, is valid and did not fail, and the case is settled. So an undo is never sent for an effect another case still owns, and never on the word of a run that was rolled back before the row (O6).
- The levels nest (X1), and the base of a case only moves to a newer run (X2).

**The gate.** Every property holds for effects and undos alike. An `unknown` effect is *replaced* once its reissue is not idle.

- A write happens at a target only for an effect that is not idle and has an `attempting` row (G1). The write of an effect with a window of 0 happens at most once (G2). The write of an effect with a window happens at most once, under H5 (G3).
- At most one effect of a business key is `attempting`, `confirmed` or `unknown`, not counting a replaced effect. No effect gets an `attempting` row while another effect of its business key is idle between two attempts, valid and without a conflict (G4). Of the effects of one business key, at most one is written and not compensated, not counting a replaced effect (G5).
- A `confirmed` or `compensated` effect was written, and a `failed` effect was not, against a target that may refuse a request for an effect it already wrote and an action body that answers `unknown` after a write (G6). An effect is `unknown` only after an attempt whose outcome the runtime did not see as clean (G8). An `unknown` answer with no attempt left ends the effect `unknown` (G16). An effect with a window is final only after a request for it was sent, or its window closed (G9).
- A `confirmed`, `failed` or `unknown` row never changes, and a compensated effect stays compensated (G7). A `failed` or an `unknown` effect is never admissible or sent again, whether or not it yielded its business key to a reissue (G12).
- No request is sent for an effect that the runtime knows did not write and that is not admissible. For an undo, no retry is sent after its target is owned again or an asker stopped being decided (G10).
- An `attempting` row is written for an idle effect only if no existing case wants another version of its business key that is idle, or an operator chose it (G11).
- A request starts for an effect while another effect of its business key is `failed` only if it is the reissue of that effect, or the version an operator's conflict resolution names (G15). A request starts for an effect while another effect of its business key is `unknown` only if it is the reissue of that effect and the operator's decision is `reissue`. No conflict resolution opens that business key (G13).
- A clean `retryable` refusal with an attempt left never ends an effect or an undo `failed` (G14).

**Compensation and maintenance.**

- An `attempting` row is written for an idle undo of a target no case owns only if no orphan that one case declared with its target is in flight or was confirmed later. For a target a case owns, only if no effect with an undo that a case asking for the undo owns is in flight or was confirmed later (U1).
- Only a confirmed effect is undone. Its target is compensated exactly when the undo is confirmed, and the undo writes at most once (U2).
- A case that an accepted run ended or decided by returning from `ctx.undo()` owns no effect that is idle or `attempting`, no `unknown` effect without an operator's decision, and no `confirmed` effect with a declared undo. So no effect of a saga lands after the saga ended and stays in place (U3).
- A run declares the next issue in place of an effect only if it read that effect `compensated`, so only after the undo confirmed, only if its case did not declare that undo, and only if the action has `redo_after_undo` true. A `failed` or an `unknown` effect gets no next issue this way. For a compensated effect of an action with `redo_after_undo` false, a request starts for the next issue only if the newest run of a settled case names it by `reissue=`, is current and did not fail (U4).
- Deleting a stale run changes no relation of Section 3 (M1).
- Under H7 the recursion of `cases` has one fixpoint, reached in a number of rounds bounded by the nesting depth (R1).

**Liveness.** All under H8, once the environment has gone quiet.

- Every loop runs out of work: no invocation, recheck or request stays offered or in flight, and no effect stays admissible (L1).
- The newest run of every unfinished case that exists becomes valid (L2).
- A done, valid run of a settled case is accepted, and its case is finished if it asked to end. A run that executed a step afresh, while another run's execution of the step was sealed, re-runs once first (L3).
- No effect and no undo stays `attempting`, and none stays admissible between two attempts (L4).
- An idle effect that is valid, has no conflict, and whose business key is free, or held only by the `failed` or `unknown` effect it reissues, or by a `failed` effect while an operator's resolution names it, is attempted (L5).
- An orphan with an undo whose askers are decided is compensated, unless its undo ended `failed` or `unknown` (L6).
- An undo reaches a final state when every case that owns its target stands on a run that names the undo, every other asker is decided, and the target is next in the undo order. So a run that awaits `ctx.undo()` does not stay pending on it (L7).
- A case does not stay on a run whose `ctx.undo()` waits only for effects that are `attempting`, or idle and entitled in the sense of L5 (L8).
- For an action with `redo_after_undo` true, a case that did not declare the undo does not stay on a run that names a compensated effect: it runs again and declares the next issue, which L5 admits (L9). The property says nothing for an action with `redo_after_undo` false, where that run is current and stays.

L5 to L9 state exactly what is attempted and undone. They promise nothing for an effect that is held, contended or blocked, for an undo whose asker is not decided, for an asked undo whose target another case owns, or for a `ctx.undo()` that waits for an operator (Section 6.4).

**Contracts outside the model.** The following are contracts of the SDK and the protocol. The model takes them as given and checks none of them. The same invocation request produces the same response, and a round that reports `needs` records nothing. Equal (action, business key, arguments, issue) from any number of cases is one effect ID. An approval answer counts only for the material fields hashed into its fingerprint. A conforming SDK keeps the deadline of a named sleep, a timeout and a `keep_open` duration as the first run fixed it. The runtime does not check a deadline an endpoint reports.

### 6.3 Evidence

Two artifacts check the model. Both are transcribed from the rules by hand.

**One TLA+ specification, checked by TLC.** `formal/spec/Model.tla` [33, 34] states the dynamic rules as one transition system: input changes, invocations that snapshot and record later, revalidation and rollback, acceptance with the case seal and a step seal through one Settler handler per case, ownership with withdrawal and hold across a parent and a child, the gate with its two steps, business keys, conflicts and an operator's resolution, attempts with refusals, `unknown` answers, lost responses, retries and the window for effects and undos alike, the reissue of a failed effect, an operator's decision on an `unknown` effect with its three choices and the reissue the call awaits, an operator's resolution that opens the business key of a failed effect, the next issue of a compensated effect and the action that opts out of it, undo with its wait, its order and its retries for an orphan and for a target its owners ask to undo, the wait of `ctx.undo()` for effects in flight and for a decision, maintenance as a deletion, and crash and restart. The spec has two cases, a root and one child, and four effects, three on one business key and one on its own. One of the three is the next issue of another. A scenario config sets what each body declares for each input value. Every config runs the one spec with every rule on.

TLC checks 49 properties in one run: the 35 invariants and 5 action properties of Section 6.2 for safety, and the 9 liveness properties. Weak fairness is assumed for each loop and for the restart. Input changes, window expiry, crashes, lost responses, `unknown` answers, operator resolutions, operator decisions and maintenance are not fair and stop at their bounds. Every config allows 3 runs per case, except `Deep`, `SagaLive`, `Recall`, `RecallAwait` and the three `NoRedo` configs with 4.

| Config | It exercises | Input changes | Crashes | Properties | Distinct states |
|---|---|---|---|---|---|
| `Tree` | conflict, withdrawal, undo, a failed effect that keeps its business key, a child dropped and declared again | 2 | 1 | all 49 | 141,518 |
| `Await` | pending and failed runs, outcome keys, the three ways to the next issue, the three choices of an operator's decision | 2 | 1 | all 49 | 359,311 |
| `Order` | the undo order, acceptances that are not case seals | 2 | 1 | all 49 | 335,680 |
| `Step` | the step seal, the case seal, acceptance | 3 | 1 | all 49 | 303,242 |
| `Pend` | a child settled by a pending parent, an await with `on_unknown="raise"` | 2 | 1 | all 49 | 657,801 |
| `Operator` | `Tree` with an operator's resolution and an undo refused until it fails | 2 | 0 | all 49 | 159,328 |
| `Reissue` | a business key yielded to the reissue alone | 1 | 1 | all 49 | 152,958 |
| `Saga` | a child saga that awaits `ctx.undo()`, an effect its parent also owns, the wait for an effect in flight | 2 | 0 | all 49 | 185,787 |
| `SagaRoot` | a root saga, and the wait for another asker that is undecided | 3 | 0 | all 49 | 131,201 |
| `SagaPend` | a saga that ends while its parent stays pending | 0 | 0 | all 49 | 1,584 |
| `SagaLive` | `Saga` with a crash, a lost response, an `unknown` answer and a refused undo | 1 | 1 | all 49 | 564,308 |
| `SagaDecide` | a saga that waits for an operator's decision on an `unknown` effect it owns, and keeps the issue it undid | 1 | 1 | all 49 | 173,166 |
| `Recall` | recall, release, recall again: the next issue of a compensated effect, not awaited | 3 | 1 | all 49 | 74,654 |
| `RecallAwait` | the same with a body that awaits the effect, and an operator's decision | 2 | 1 | all 49 | 96,062 |
| `NoRedo` | `Recall` with `redo_after_undo=False`: the compensated effect is declared again and nothing is sent | 3 | 1 | all 49 | 34,986 |
| `NoRedoAwait` | the same with a body that awaits the effect and fails on `EffectUndoneError` | 2 | 1 | all 49 | 90,142 |
| `NoRedoReissue` | the same with a body that passes the `EffectUndoneError` as `reissue=` | 2 | 1 | all 49 | 109,134 |
| `Deep` | `Tree` with more input changes, runs and crashes | 3 | 2 | safety 40 | 1,693,588 |
| `Stale` | `Tree` where an invocation may start for a case that is not due | 2 | 0 | safety 40 | 632,348 |
| `Full` | every feature at once but the saga | 2 | 0 | safety 40 | 156,153 |
| `SagaCrash` | `Saga` with a crash, a lost response and an `unknown` answer | 2 | 1 | safety 40 | 2,546,044 |

Every result is "holds". `max_attempts` is 2, except 1 in `Full`. Lost responses and `unknown` answers are bounded at 1 together, and at 0 in `Order`, `Stale`, `Full`, `Saga`, `SagaRoot` and `SagaPend`. `SagaLive` and `SagaDecide` check the saga's liveness with a crash and a lost response. The runs used TLC 2.19 on 16 cores. The longest, `SagaCrash`, took 817 seconds, and `SagaLive` 666 seconds.

**Mutations show that each rule is needed.** 53 mutation configs each switch one rule off on the scenario where it matters. Each must violate a named property, and each does. Examples: with acceptance written at the record, or read as a view over the valid runs, a run that was never valid withdraws (`Mut_A2`, `Mut_A2V`, property O2). With the undo wait off, or reduced to cases that stand, or without the parents of a declarer, an undo runs while an asker is undecided (`Mut_C1`, `Mut_L2`, `Mut_C3`, property O5). With the count read before an uncertain effect is sent again, an effect with a window ends without a request (`Mut_F3`, property G9). With a refusal after an uncertain attempt ending `failed`, a `failed` effect wrote (`Mut_U`, property G6). With the window off, an effect with a window of 0 writes twice (`Mut_W`, property G2). With maintenance free to delete the run a scope seal names, a seal changes (`Mut_M2`, property S1). With an `unknown` answer read as a `retryable` refusal, an effect that wrote is idle (`Mut_UK`, property G1). With a body that reissues an `unknown` effect without the decision, a request starts that no operator chose (`Mut_H9`, property G13). With an undo sent on the word of one owner, or of a run that no longer stands, an undo starts for an effect a case owns and did not ask to undo (`Mut_E3`, `Mut_E4`, property O6). With a `ctx.undo()` that does not wait for an effect in flight, or for a decision on an `unknown` effect, a saga ends and owns an effect that can still land (`Mut_E7`, `Mut_E8`, property U3). With a `failed` effect that yields to a version no resolution names, or an `unknown` effect that yields to a resolution, a business key opens that no operator opened (`Mut_FR`, `Mut_FRU`, properties G15 and G13). With the next issue declared before the undo confirmed, for a case that asked for the undo, or past a `failed` effect, a run declares an issue it has no claim to (`Mut_R1`, `Mut_R2`, `Mut_R3`, property U4). With `redo_after_undo=False` ignored, a run declares the next issue of an effect whose action opted out, and a request starts for it that no body asked for (`Mut_R4`, `Mut_R4S`, property U4). Seven mutations violate a liveness property. Without the next issue, a case stays on a run that names a compensated effect, and an order recalled a second time is never held (`Mut_R0`, property L9). An admission that needs `decided` and not `stands`, and a `failed` or an `unknown` effect that does not yield to its reissue, each leave an entitled effect unattempted (`Mut_L1`, `Mut_F1`, `Mut_F8`, property L5). Without the rule for an asked undo, with the wait of an orphan applied to the case that asks, or with the parent of that case waited for, a saga that awaits `ctx.undo()` stays pending for good (`Mut_E0`, `Mut_E1`, `Mut_E2`, property L7).

**Witnesses show that the properties are not vacuous.** 116 witnesses each name a behavior a config must reach, and TLC finds a trace for each. They include a compensated effect, two compensated effects, an undo that waits, a held confirmed effect, a `failed` effect that keeps its business key from a valid version, a reissue of a failed and of an `unknown` effect, an effect and its reissue that both wrote, a step sealed for a run whose body is rolled back and never accepted, a finished child that its parent dropped with its effect still confirmed, a case that stands on a pending run and is not decided, a saga finished after its undo, an asked undo that waits because another case owns its target, one undo effect asked for by a case and then sent for the target as an orphan, a run that waits for an operator's decision, a case finished on the decision `done`, a `ctx.act` that returned the result of the reissue it declared on the decision, a `ctx.undo()` that waits for an effect in flight and one that waits for a decision, a `failed` effect whose business key a resolution hands on, the next issue of a hold confirmed after recall, release and recall again, and with `redo_after_undo=False` the same cycle ending with no request for the next issue, an await that fails on `EffectUndoneError`, and a next issue confirmed for a body that passed that error as `reissue=`.

**Lean proofs of the rules that do not depend on time.** `formal/lean/Model.lean` [35] defines the relations of Section 3 over one state and proves 93 theorems in Lean 4.31.0 with no `sorry` and no axiom beyond the three of Lean core. They hold for every state of the Lean model and not only for bounded instances. They cover the nesting of the levels, ownership of a finished case, the invisibility of a run recorded after a case seal, the undo wait over `declared` for declarers and parents at any depth, the undo order, maintenance, the conflict rule, the lock with the reissue exception, the attempt step as a function of the outbox state, the answer table for all inputs with the answer `unknown` and the lists `retryable=` and `permanent=`, the rule for an asked undo with its wait, one round of `ctx.undo()`, what `ctx.act` does with an `unknown` effect in both modes, the issue a declaration gets with and without `redo_after_undo`, and the convergence of `cases` under H7. Three rules are proved in Lean and not checked by TLC: the `on_conflict="first"` policy, because the spec has no clock, the hold of an effect declared in a sealed scope, because the spec has no such effect, and the convergence of the recursion.

**Limits.** These are the limits of the evidence.

- The model checks are bounded. They cover two cases, one child, nesting depth one, one step, at most four runs per case and the bounds of the table. A violation that needs a larger instance is not excluded.
- The spec has no clock. The settle window, timers, budgets, pauses, checks and the `first` policy are not in it. Each only removes admissions.
- The spec does not model loops and checkpoints, nested scopes, effects declared in a sealed scope, voiding, cancellation, retained children, approvals and observations (an answer is an input change), revisit handlers, a body that passes `compensates=` without `ctx.undo()`, the lists `retryable=` and `permanent=`, a second next issue, a change of `redo_after_undo` between code versions, a decision on any effect but one, or a child's result read by its parent. A parent that awaits its child is stood in for by a parent that stays pending on an effect of its own. No property of Section 6.2 is checked for these features.
- One statement is one step. The spec builds the gate's one-handler rule into its steps and does not model a second task that acts on a stale row.
- Two facts about reachable states are checked by TLC alone: an accepted run is done, and acceptances are written in run-number order. The retention of the run a scope seal names is also TLC's alone.
- The spec and the Lean file are transcriptions by hand. Nothing ties either to the SQL views or to the Python runtime. The refinement map in `formal/MODEL.md` names, per rule, the tables, views and loops that implement it. Validating recorded traces of the insert-only tables against the spec [38] would narrow this gap and has not been done.
- The correctness of incremental view maintenance and the isolation level of Materialize are assumed.

The accurate summary is: model-checked at small bounds, and proved for a hand-written model of the static rules.

### 6.4 What is not guaranteed

- **The residue after a read.** An `attempting` row and an acceptance each stand on a read. A change committed after the read does not stop the write that follows, and a change after an `attempting` row does not stop its request. An undo whose request started before a case owns its target again runs to its end. So does an undo a case asked for whose request started before the run that asked was rolled back.
- **A re-run between the acceptance of an ending run and the end of its case.** They are one row. A run that asked to end and passed its recheck finishes its case, also when an input changes between the recheck and the write.
- **First through the gate.** A version that does not exist yet cannot contend. Of two versions declared at different times, the first to get its `attempting` row takes the business key.
- **Liveness under hold.** A case that stays pending, failed or rolled back keeps what it holds, keeps a contended business key contended, and keeps the undos of what it asked for waiting. This includes a case that waits on an approval unrelated to the effect, and a parent of a child that was dropped.
- **A saga under a shared effect.** `ctx.undo()` waits while another case owns the target and while another asker is undecided.
- **A saga that waits for its own effects.** `ctx.undo()` waits while an idle effect its run names is held at the gate, by a conflict, a pause, a budget or a business key another version holds, and while an `unknown` effect its case owns has no decision.
- **What `ctx.undo()` leaves in place.** It undoes confirmed effects. An owned effect that is `unknown` is not undone, whatever the operator decided, also on `done`.
- **A write repeated after an undo.** With the default, `redo_after_undo=True`, an undone effect that is declared again runs again: the body gets the next issue and the write happens a second time. This can repeat a money movement. A refund reversed after a chargeback is paid again when the chargeback is withdrawn and the body declares it. `redo_after_undo=False` on the action is the way to prevent it. The engine does not know which writes are safe to repeat, and the default repeats them.
- **What `redo_after_undo=False` leaves to the body.** A declaration of the undone effect that is not awaited sends nothing and reports nothing. A body that needs to know awaits the effect and handles `EffectUndoneError`. The flag is per action: it has no per-call and no per-case form, and a change of the flag between code versions is outside the model.
- **The next issue for a case that asked for the undo.** A case that once declared the undo of an effect keeps that issue, also when the undo was in the end sent for an orphan. It reissues with `reissue=`.
- **A business key after a failure.** A `failed` effect keeps its business key against every version but its reissue and the version an operator's resolution names. A case that wants another version of the business key declares it as the reissue, uses another business key, or waits for an operator.
- **One write per business key after the reissue of an `unknown` effect.** The effect and its reissue may both have written. The operator who decides the reissue accepts that.
- **An undo that ends `failed` or `unknown`.** Its target stays `confirmed` and keeps its business key. An `unknown` undo may have written, so the target may be undone at its system while the outbox says `confirmed`. An operator decides from `stuck_compensations`.
- **An uncertain undo is sent again.** An undo whose attempt is uncertain is sent again inside its window even when a case owns its target again. It may have run, so the gate finishes it.
- **A fresh budget of attempts.** `max_attempts` bounds the requests of an effect ID over its whole life. An effect that was refused, dropped and declared again does not start a new count.
- **At least once for a window of 0.** A crash between the `attempting` row and the request cannot be told from one after it. A `NotIdempotent` effect ends `unknown`, possibly without having been sent.
- **Atomic effects.** The effects of one run are not admitted together.
- **Several runtimes.** Every property assumes H2. The model has no reservation row for a business key or an acceptance that a design with several runtimes could start from.
- **Availability.** While the one runtime is down, nothing is invoked, attempted or accepted. No deadline or decision is lost.
- **Decisions about to be rolled back.** The settle window reduces, and does not eliminate, admissions of decisions an input in flight would change. The answer to those is compensation, which needs a declared undo or a handler.
- **A timeout against a late answer.** An answer stamped before the deadline wins a race, including one that becomes visible shortly after the deadline. A run that read the timeout in between is rolled back.
- **Cancellation, voiding and retained children.** A `cancel` fact removes a finished case, a voided scope runs again under its next generation, and a retained child's result expires. Each is outside the model, and the seal properties are not stated for them.
- **Rollout of a single endpoint.** A runtime serving a workflow at one code version moves every unfinished case to it on start, with no plan and no refusal.
- **Level-triggered waits.** `ctx.until` reports the row's current state on every run. A predicate that held briefly between two runs is not seen, and a row that satisfies it after the deadline is returned by later runs.
- **Archiving is partial.** Calls, approvals, answers, logs and events of archived cases are deleted, not archived. Each confirmed effect keeps one retired outbox row for as long as the engine runs, so its business key stays taken.
- **Trace linkage.** Spans are not linked to the endpoint's traces, because the protocol carries no trace context.

## 7 Costs and limitations

This paper reports no performance measurements. The costs below follow from the design. Each is stated without a number.

**Availability.** One runtime per engine schema, with no standby, no failover and no fencing. While it is down nothing is invoked, attempted or accepted. Settle windows keep elapsing and timers keep firing during an outage, so a restart meets the work that queued behind it. A supervisor must guarantee that the old process is dead before it starts another. This is the main reason not to run the system for a workload with an uptime target.

**Re-execution from the top.** A body re-runs whole whenever a live read changes or an awaited key appears. A body with k awaited keys that arrive one at a time runs at least k + 1 times. Observations, model answers among them, are read from the ledger, so re-execution costs endpoint compute and not external calls. Sealed steps and loop checkpoints bound what a run reads: a step answers from its seal, and a loop iteration reads one checkpoint.

**Latency per hop.** Every awaited answer is at least one pass through the dataflow: a write, a subscription tick, a fresh read and a recorded run. Answering calls inside the invocation removes the subscription round trip for calls a run asked for the first time. Every other wake-up takes the subscription path: an approval answer, an event, an effect outcome, a child result, a timer and a change to a source row. Every effect also waits out its action's settle window before its first request, 30 s for the refund of the running example, and an undo waits out the settle window of the undo action. This design is for processes that run for minutes to days, not for tight loops or interactive chat.

**Acceptance is a step of its own.** A done run withdraws nothing until the Settler accepts it, which is one more recheck and one more write per done run. A run that executed a step afresh while another run's execution of that step was sealed re-runs once, also when the two agree.

**Liveness under hold.** Holding is safe and it is not free. A case that stays pending, failed or rolled back keeps every effect it holds from being undone and keeps a contended business key contended. An undo waits until every case that asked for its target is decided. A case that withdrew an effect and then waits four hours on an approval that has nothing to do with the effect keeps the reversal of that effect waiting for four hours. While a parent is pending or rolled back, no confirmed effect of a child it dropped is undone. A saga that calls `ctx.undo()` is not held by its own pending run. It waits while another case owns the effect, while an effect of its own is in flight, and for an operator while an effect it owns is `unknown`. With the weaker bar, a case that merely stands, every other property of Section 6.2 holds at the bounds of three of the scenario configs, so this cost is the cost of the one guarantee that no undo runs for a case that has not decided.

**A failed effect keeps its business key.** A `failed` effect did not write, and no property about writes needs its lock. The hold is a decision about what an author sees after a failure: the body that awaits the effect sees `failed` and decides, by `reissue=`, whether the business key is used again. Until it does, no other version of the business key runs on its own. An operator's conflict resolution that names another version hands the business key to that version.

**An undone effect that is declared again runs again, unless its action opts out.** The next issue makes a cyclic effect, a hold placed and released as an order is recalled and cleared, need no extra field and no `reissue=`. It also repeats irreversible steps: each cycle is one request and one undo, and a refund that is reversed and declared again is paid again. So the default suits a write that tracks the data and is wrong for a write that moves money once. `redo_after_undo=False` on the action reverses the default for that action: the compensated effect stays compensated for every case, and running it again takes a `reissue=` in the body. The choice is per action, so an author makes it once where the write is defined, and a body that forgets to make it gets the repeating behavior. Every declaration costs one more read, of its `issue:` key, under either value.

**The attempt budget lasts an effect's whole life.** `max_attempts` counts every `attempting` row of an effect ID and never restarts. An effect that was refused, dropped and declared again continues its count. A fresh budget needs another effect ID, which a reissue provides.

**Uncertainty ends at an operator.** An uncertain effect is sent again only while its window is open, and the window closes one request timeout before the target's `ttl`. A `NotIdempotent` effect whose runtime crashed between the `attempting` row and the request ends `unknown` without having been sent. An undo that ends `failed` or `unknown` is not started again. An action body that raises an exception it does not classify ends its effect `unknown`, also when the exception was a bug raised before any request, because nothing but the body's own classification tells the two apart. Each of these needs a person. By default a case that awaits an `unknown` effect, and a saga that owns one, wait until that person decides.

**Retention.** Maintenance keeps the owning runs of every case, so a case whose latest run stays pending keeps every run since its base. It keeps every run a scope seal names, because the seal's output is read from that run: a loop of n sealed iterations keeps up to n runs until the case is archived. Each iteration's record stores the loop state, so a loop that accumulates, such as a transcript, stores bytes quadratic in its length. Rows of `declared` and `accepted` live until their case is archived. Each confirmed effect keeps one retired outbox row for as long as the engine runs.

**View maintenance.** `rollback` is a join of live reads with `current`, with a working set proportional to the number of live reads. `current` holds only keys some live read names. The recursive views are bounded by nesting depth, scope depth and loop length. The views are maintained continuously, whether or not any case is active. A deploy drops and recreates them and pays their hydration, with the runtime stopped throughout. Under strict serializability a read of a view over a source waits for that source, so one stalled source delays every recheck.

**Fan-out.** A change to a widely read key, such as a single-row policy relation, rolls back every run with a live read of it, and every one re-runs. The settle window keeps such a burst from reaching the targets if the decisions flap. Reading the key inside a step confines the fan-out to cases whose step is not sealed.

**Withdrawal is free, compensation is not.** A declaration that has no `attempting` row is withdrawn by an accepted run that omits it, at no cost. After that row, compensation needs a declared undo or a handler, may not be possible (an email), and may itself fail.

**Rules an author keeps.** The body must be a function of what it reads: no clock but `ctx.now`, no I/O outside `ctx`, no randomness. Returning lets the engine withdraw and waiting holds, so a body that changed its mind should return rather than wait: a case that is pending keeps the undos of what it dropped waiting. A decision that reads a field its own effect changes belongs in a step, which `check_stable` and the `changes=` lint help find. A prompt holds only what the answer should depend on. Identity has three ranges: effects are global, calls are per case, and approvals are per case and material, each being the range at which its writer deduplicates. A lint checks one of these rules. A violation of the others is silent: the system holds a refund or repeats a model call, and raises no error.

**Footprint.** A deployment is a Materialize cluster that runs continuously, replication from each source system into Materialize, which the team that owns the source must grant, a runtime process and the endpoints. It does not shrink to a library on Postgres or a single binary.

## 8 Related work

**Optimistic concurrency control** [1] gives the read, validate, write structure. The engine's departures are that validation is a continuously maintained view and not a one-time check, that a failed validation triggers re-execution and not abort, and that the only checks that must be later than a record are the ones a binding write stands on. Multi-version and snapshot isolation [10] give each transaction a consistent read timestamp, as `read_at` does here.

**Re-execution on a changed read set.** The closest ancestor of "everything a body waits for is a read" is the `retry` of composable memory transactions [16]: a transaction that retries blocks until a variable in its read set changes and is then executed again from the start. Build systems with verifying traces [17] record the dependencies a task read with their values, discover them during execution, re-run the task when a recorded value stops matching, and stop propagation with early cutoff, which is what a seal does for a step. Self-adjusting computation [18] generalizes the idea. The contribution here is to apply it to a body that declares irreversible external effects, and to bound it with acceptances written after a later check.

**Reconciliation and truth maintenance.** A case declares what it wants, the engine compares that with what exists, and what stopped being declared is withdrawn. That is the reconciliation loop of cluster managers [19] and the retraction of a truth maintenance system [20], with a gate where a controller would act directly. Data-centric process models, in which stages open and milestones are invalidated as data conditions change [30], are the workflow form of the same idea. The half of the rule that holds an omission while a case is undecided has no antecedent that we found. Helland and Campbell's guesses and apologies [21] describe the stance: act on a guess, and compensate when later knowledge contradicts it.

**Sagas and compensation.** A saga [2] decomposes a long-lived transaction into compensable sub-transactions, and saga calculi give the reverse order a formal semantics [25]. Declared compensation handlers are old in process languages [39]. The engine offers both triggers: `ctx.undo()` compensates on a failure the body catches, as in the classic saga, and the orphan rule compensates on a difference between confirmed effects and what cases own, computed as a view. Stonebraker et al. [29] argue for transactional guarantees at workflow level in a database-oriented workflow system, which is the nearest current statement of "a run is a transaction".

**Effects done once.** Helland's argument that cross-system atomicity is unavailable and must be replaced by idempotent, keyed messages [13, 14] motivates per-effect admission, effect IDs as idempotency keys, and the outbox as the admission record. A lock on a key with a durable intent record that survives the holder's crash is the "lock with intent" of Olive [22], which Beldi [23] extends to serverless workflows. Ramalingam and Vaswani [24] give the formal treatment of fault tolerance by idempotence. The gate differs in two ways: effect identity is the content of the write, so equal effects from different cases share one admission, and two versions of one business key wait for a person and are never resolved by last-writer-wins.

**Durable execution.** Replay-based engines make a workflow a deterministic function of an event history and replay it on recovery: Temporal [6], Azure Durable Functions [7], whose semantics Burckhardt et al. formalize [8], Restate [26] and DBOS [27]. Other families carry no replay rule on user code: engines that interpret a declared state machine, such as AWS Step Functions [36], and engines that memoize steps or snapshot the process. mz-agents asks for determinism in the inputs and puts no ordering rule on commands, compares declarations and does not match commands against a history, and makes reacting to data the default. To our knowledge it is the first durable-execution system in which a read is a subscription and a completed run's omissions withdraw or undo its earlier effects. Three neighbors come close and differ. Inngest [40] invokes a handler again from the top for every step, but on a step's completion and not on a changed read, and earlier step results are memoized and never revalidated. Convex [41] re-runs a query when its tracked read set is invalidated, but its workflows replay a history. Camunda [42] re-evaluates a BPMN conditional event when process variables change and can interrupt running work, but it reacts to variables of the process and not to external data a body read, executes no body again, and draws compensation by hand. What reacting costs in this setting is the subject of Sections 3.5 to 3.8: a re-execution may omit an effect that already reached the world, so when an omission withdraws, holds or undoes an effect has to be a rule, and the reconciliation and truth maintenance systems above, whose effects are cheap to destroy, need no such rule. The seals of mz-agents play the role history plays in a replay engine: a sealed step is a recorded result. The cost it pays is re-execution from the top, a pass through the dataflow per awaited answer, a single runtime, and the absence of in-memory state across waits.

**Systems logic as queries.** The engine is built on Materialize [5] and inherits the model of Timely and Differential Dataflow [3, 4]: views consistent as of a timestamp, incrementally maintained, with progress tracking that the runtime relies on to keep an exact copy of a view. DBSP [32] gives incremental view maintenance a general theory beyond the classic work [9]. Writing a system's control logic as declarative queries goes back to BOOM [31], and keeping scheduler state in a transactional database is the thesis of DBOS [28]. Noria [15] kept application state as partially stateful dataflow over a write log. The engine applies these ideas to a workflow scheduler, validator, settler and effect gate, with temporal filters as timers.

**Checked models of workflow engines.** Burckhardt et al. [8] give Durable Functions a formal semantics. Resonate publishes a Lean specification of its execution model [37]. We found no public TLA+ specification of a replay-based engine. The model of this paper is checked at small bounds and is not tied to the implementation, so it is a design artifact and not a verification of the system.

## 9 Conclusion

mz-agents treats a run of a workflow body as a transaction whose validation lasts until its case is finished. The engine records what each run read and re-executes the body when a read stops matching. One stored decision, an acceptance written after a strictly later recheck, fixes what should stop changing: a step's result, a loop's progress, the first of several waits, what a case owns, and the end of the case itself. Only an accepted run withdraws, and every other run holds, so the engine makes no binding write for a case that does not stand and reverses confirmed work only when every case that asked for it has decided. External writes pass through a gate with five stored states, once per business key. The decisions are SQL views maintained incrementally by Materialize, and the runtime that drives them is a restartable mover of rows between the database and HTTP endpoints hosting user code.

The system is a proof of concept. It runs one runtime at a time, the paper reports no measurements, and the model is checked at small bounds by a specification that is transcribed by hand. Within those limits, the model's guarantees are stated as properties, each rule is shown to be needed by a mutation that breaks a property, and what the model does not guarantee is listed beside what it does. The design aims at processes that must track data other systems write and whose effects must not repeat.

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

[16] T. Harris, S. Marlow, S. Peyton Jones, and M. Herlihy. Composable memory transactions. In *Proceedings of the ACM SIGPLAN Symposium on Principles and Practice of Parallel Programming (PPoPP)*, 2005.

[17] A. Mokhov, N. Mitchell, and S. Peyton Jones. Build systems à la carte. *Proceedings of the ACM on Programming Languages*, 2(ICFP), 2018.

[18] U. A. Acar. *Self-adjusting computation*. PhD thesis, Carnegie Mellon University, 2005.

[19] B. Burns, B. Grant, D. Oppenheimer, E. Brewer, and J. Wilkes. Borg, Omega, and Kubernetes. *ACM Queue*, 14(1), 2016.

[20] J. Doyle. A truth maintenance system. *Artificial Intelligence*, 12(3):231-272, 1979.

[21] P. Helland and D. Campbell. Building on quicksand. In *Proceedings of the 4th Biennial Conference on Innovative Data Systems Research (CIDR)*, 2009.

[22] S. Setty, C. Su, J. R. Lorch, L. Zhou, H. Chen, P. Patel, and J. Ren. Realizing the fault-tolerance promise of cloud storage using locks with intent. In *Proceedings of the 12th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*, 2016.

[23] H. Zhang, A. Cardoza, P. B. Chen, S. Angel, and V. Liu. Fault-tolerant and transactional stateful serverless workflows. In *Proceedings of the 14th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*, 2020.

[24] G. Ramalingam and K. Vaswani. Fault tolerance via idempotence. In *Proceedings of the 40th ACM SIGPLAN-SIGACT Symposium on Principles of Programming Languages (POPL)*, 2013.

[25] R. Bruni, H. Melgratti, and U. Montanari. Theoretical foundations for compensations in flow composition languages. In *Proceedings of the 32nd ACM SIGPLAN-SIGACT Symposium on Principles of Programming Languages (POPL)*, 2005.

[26] Restate GmbH. Restate documentation. https://docs.restate.dev/.

[27] DBOS Inc. DBOS Transact documentation. https://docs.dbos.dev/.

[28] A. Skiadopoulos et al. DBOS: a DBMS-oriented operating system. *Proceedings of the VLDB Endowment*, 15(1), 2021.

[29] M. Stonebraker, X. Zhou, P. Kraft, and Q. Li. Consistency and correctness in data-oriented workflow systems. In *Proceedings of the Conference on Innovative Data Systems Research (CIDR)*, 2026.

[30] R. Hull et al. Introducing the Guard-Stage-Milestone approach for specifying business entity lifecycles. In *Web Services and Formal Methods (WS-FM 2010)*, LNCS 6551, 2011.

[31] P. Alvaro, T. Condie, N. Conway, K. Elmeleegy, J. M. Hellerstein, and R. Sears. BOOM Analytics: exploring data-centric, declarative programming for the cloud. In *Proceedings of the 5th European Conference on Computer Systems (EuroSys)*, 2010.

[32] M. Budiu, T. Chajed, F. McSherry, L. Ryzhyk, and V. Tannen. DBSP: automatic incremental view maintenance for rich query languages. *Proceedings of the VLDB Endowment*, 16(7), 2023.

[33] L. Lamport. *Specifying Systems: The TLA+ Language and Tools for Hardware and Software Engineers*. Addison-Wesley, 2002.

[34] Y. Yu, P. Manolios, and L. Lamport. Model checking TLA+ specifications. In *Correct Hardware Design and Verification Methods (CHARME)*, LNCS 1703, 1999.

[35] L. de Moura and S. Ullrich. The Lean 4 theorem prover and programming language. In *Automated Deduction (CADE 28)*, LNCS 12699, 2021.

[36] Amazon Web Services. AWS Step Functions developer guide. https://docs.aws.amazon.com/step-functions/.

[37] Resonate HQ. Resonate specification. https://github.com/resonatehq/resonate-specification.

[38] H. Cirstea, M. A. Kuppe, B. Loillier, and S. Merz. Validating traces of distributed programs against TLA+ specifications. In *Software Engineering and Formal Methods (SEFM)*, 2024.

[39] OASIS. Web Services Business Process Execution Language version 2.0. 2007.

[40] Inngest. Steps and workflows. https://www.inngest.com/docs/features/inngest-functions/steps-workflows.

[41] Convex. OCC and atomicity. https://docs.convex.dev/database/advanced/occ.

[42] Camunda. Conditional events. https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/.
