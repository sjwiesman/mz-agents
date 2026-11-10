# Durable execution as transaction processing

Durable execution is usually explained through its mechanism: a workflow is a deterministic function of an event history, and the framework replays that history to rebuild the workflow's state after a crash. The explanation fits Temporal and its relatives, and it puts the hardest part of the model, control-flow determinism and code versioning, in front of every user from the first day.

mz-agents has a different mechanism, and it admits a simpler explanation. A step run is a transaction. It reads a snapshot, and the engine records what it read. It declares what it wants: an output, calls, questions for people, timers, children, and effects on the outside world. The engine validates the read set the way optimistic concurrency control does, with one change: validation never stops. When a read no longer holds, the transaction is not aborted. It is re-executed, and its new declarations replace the old ones. Internal declarations are provisional and are withdrawn for free. Effects are external writes, which cannot be rolled back, so each one commits through a gate. When a re-execution no longer wants a write that already committed, a compensating transaction runs.

That is the whole model. Approvals, timers, model and tool calls, `fresh_for`, children, settle windows, conflicts and revisit handlers are special cases of four ideas: a recorded read set, continuous validation, a commit gate for external writes, and compensation. This essay states the model, tests it against the engine's SQL and the protocol, folds in a pending change to how a step sees its own writes, and lists the places where the implementation or the spec should move to match.

## The running example

A support workflow handles order exceptions. Each open ticket is a case. The `resolve` step picks a remedy, asks a person when the refund is large, and carries the remedy out. This is the example from `examples/refunds/app.py`, trimmed:

```python
@wf.step(after=triage)
async def resolve(ctx: Ctx, ev: Evidence) -> Remedy:
    pay = ctx.read(payments, ev.order_id, into=Payment)   # refunded_cents, open_chargeback
    rules = ctx.read(policy, into=Policy)                 # auto_limit_cents
    remedy = guard(await ctx.model(decide_prompt(ev), output=Remedy), ev, pay)
    if remedy.kind == "refund" and remedy.amount_cents > rules.auto_limit_cents:
        decision = await ctx.approval("refund", show=remedy, material=("kind", "amount_cents"),
                                      queue="refunds", timeout=timedelta(hours=4))
        if decision.outcome != "approved":
            remedy = Remedy(kind="reply_only", rationale="a reviewer declined")
    if remedy.kind == "refund":
        await ctx.confirmed(ctx.act(refund, Refund(order_id=ev.order_id, amount_cents=remedy.amount_cents)))
    return remedy


def guard(remedy: Remedy, ev: Evidence, pay: Payment) -> Remedy:
    if remedy.kind == "refund" and pay.open_chargeback:
        return Remedy(kind="reply_only", rationale="a chargeback is in progress")
    if remedy.kind == "refund" and remedy.amount_cents > ev.total_cents - pay.refunded_cents:
        return Remedy(kind="escalate", rationale="exceeds what remains refundable")
    return remedy
```

The refund is an action. It names the business key its effects act on, how long a decision must stand before the refund goes out, and what the refund will do to the world:

```python
@action("payments.refund", key=("order_id",), settle=timedelta(seconds=30),
        writes=[Writes(view=payments, key_arg="order_id", field="refunded_cents",
                       value=lambda current, r: (current or 0) + r.amount_cents)],
        idempotency=Idempotent(ttl=timedelta(hours=24)))
async def refund(args: Refund, idempotency_key: str) -> None:
    await provider.refund(args.order_id, args.amount_cents, idempotency_key=idempotency_key)
```

Note the second guard clause. It reads `refunded_cents`, which the refund itself changes. Under the spec as it stands today that clause is a bug, and the example ships with a comment forbidding it. Under the model in this essay it is the natural thing to write. The reason is the subject of the section on own writes.

## A run is a transaction over a snapshot

The runtime decides that `resolve` is due for case `case-3`. It opens a read transaction in Materialize, takes `read_at = mz_now()`, and sends the step a snapshot: a map from keys to values, all read at `read_at`. The step runs from the top. Every `ctx.read`, every `await`, looks one key up in that map. A key the snapshot does not hold ends the round with `needs`, the runtime fetches it at the same `read_at`, and the step runs again. After the last round the runtime records a `runs` row and one `intents` row per thing the step read or declared.

Three properties make this a transaction in the database sense.

**The read set is recorded with the values seen.** The endpoint reports which keys it read. The runtime fills in the values from the snapshot it sent, so the recorded value is byte-identical to what `current` held at `read_at`. The record is `intents` rows of `kind = 'read'`, with `val` SQL NULL for a key that was absent. Absent is a value: a model answer that has not arrived is a read of an absent key, and so is a timer that has not fired.

**The step is a function of its read set.** Not of an event history, not of a previous run. The protocol states the inputs exactly: the snapshot, `read_at`, the deadlines of timers the step fixed earlier, the model aliases, and the code. The SDK takes the wall clock, I/O and randomness away from user code. A step that needs the time uses `ctx.now`, which is `read_at`.

**What the step declares is its write set, loosely speaking.** The run row holds the step's output. Intents hold its effects, their predicted writes, and the children it starts. Calls it needs answered go into a ledger. Approvals it asks for go on the run. All of these are the run's declarations, and the engine treats them as the complete statement of what this (case, step) wants. That last clause matters later: anything a run does not declare, it does not want.

The `runs` and `intents` tables are insert-only. Views read the newest row per identity, so the latest run of each (case, step) is the live transaction, and older runs are garbage that maintenance deletes once nothing refers to them.

## Validation never stops

Optimistic concurrency control validates once. The transaction reads, computes, and at commit checks that nothing it read has changed. If something has, the transaction aborts and the application retries. The engine keeps the check and drops the "once".

`rollback` is a view. For every read of every live run it compares the recorded value with the key's current value. A run with any mismatch is rolled back. `due` lists the (case, step) of every rolled-back run with the first key that changed as its reason, and the runtime re-executes it. The new run reads a fresh snapshot and declares a fresh want set. That is the entire reactivity story. A chargeback appears on the order, `row:payments.payment_state/o-3/open_chargeback` flips, run 1 of `resolve` is rolled back, run 2 reads the chargeback and returns `reply_only`.

Three consequences follow, and the engine depends on each of them.

**There is no commit of the internal declarations, only validity.** A run's output, calls, approvals and effects are live while the run is its step's latest and is not rolled back (`live_intents`, `valid_intents`). The moment a read fails, every declaration of that run stops counting: its effects leave the gate, its approval requests leave the reviewers' queue, its children stop being wanted. Withdrawal is free. A re-run that no longer declares something has simply not declared it. Compare `test_cancel_withdraws_an_effect_before_admission`: a case cancelled inside the settle window runs no action.

**A late commit is harmless.** Materialize does not let a transaction read and then write, so the run is recorded in a second transaction after the read transaction closes. If an input changed in between, the recorded run is born rolled back and the case is due again. OCC needs a critical section between validation and commit. Here validation is a view over the recorded reads, so no window needs closing.

**Waiting is reading.** A step that reaches `await ctx.model(...)` and finds no answer does not enter a special state. It records a read of `result:<fingerprint>` as absent and the run is recorded as `pending`. The run is valid. It is waiting for exactly one kind of invalidation: that key going from absent to present. When the runtime writes the answer into `results`, the recorded read no longer matches, the run is rolled back, and the step re-executes with the answer in its snapshot. `pending` means "valid and blocked on an absent read", nothing more.

A failed run (user code raised) is an aborted transaction that keeps its read set as the trigger to retry: its reads count, its declarations do not. In the example, a ticket that arrives before its order row fails in `triage`, and re-runs when the row appears.

A step that calls `ctx.finish()` ends the case. From then on its reads stop counting and nothing re-executes. That is the only way a transaction in this model stops validating.

## External writes commit through a gate

An effect is a declared write to a system the engine does not control. It cannot be rolled back, so it is the one declaration that needs a real commit. The commit is admission at the gate, and everything in `05_gate.sql` is a conjunct of "may this write commit now".

An effect's identity is the hash of its action, business key, arguments and issue number. It is not scoped to a case. Two tickets for one order that both decide on a $40 refund declare the same effect, and it commits once. That is write deduplication, and `test_two_tickets_for_one_order_share_one_refund` pins it.

An effect is wanted while some valid latest run declares it (`versions`). A wanted effect commits when all of the following hold (`admissible`, then `eligible`):

| Conjunct | View | What it means in the model |
|---|---|---|
| Wanted continuously for the action's settle window | `ready_at` | A write commits only after it has survived validation for a while |
| Only one version wants the key, or an operator chose one | `candidates`, `conflicts` | Write-write conflict on an external key is never resolved by last-writer-wins |
| The key is unclaimed | `claims` | The external key is a lock, held by whichever effect committed or is trying to |
| Not paused | `pauses` | An operator can stop a class of writes |
| Not held by `hold_while` | `hold_clear` | A circuit breaker that fails closed |
| Under budget | `over_budget` | Rate and value limits per action, as temporal filters that drain on their own |
| Not depending on an uncommitted ancestor write | `depends` | A transaction that read a provisional value may not commit |
| Upstream step not re-deciding | `step_blocked` | Same rule, for a step whose input is another step's output |

The settle window deserves a word. In OCC, commit follows validation at once. Here inputs arrive asynchronously (CDC lag, a model answer, a reviewer), and a decision made at `read_at` may be about to be invalidated by an input in flight. The settle window is a stabilization delay: the write commits only after it has been wanted, under continuous validation, for the whole window. `ready_at` is carried forward from the previous run when a re-run declares the same effect, so the window measures continuous emission, not time since the latest re-run (`test_settle_window_survives_reruns`). It is a heuristic, not a guarantee. An input that arrives after commit still rolls the run back, and the consequence of that is compensation.

Admission itself is reserve-then-recheck. The runtime writes an `admitted` row to the outbox, which claims the key so `eligible` stops offering the effect, then reads `admissible` in a strictly later transaction. If the effect no longer holds (its run was rolled back in the meantime), it writes `released` and nothing runs. Otherwise it copies the predicted writes into `admitted_writes` and calls the action. The point of no return is between that recheck and the `/act` request. The outbox is the durable commit record. After a restart, an `admitted` row is rechecked and an `attempting` row with no outcome is treated as "may have run": retried under the same idempotency key for an idempotent action, handed to an operator as `unknown` otherwise (`test_a_restart_recovers_effects_left_mid_flight`).

Two things about this commit differ from a database commit, and the model has to say them plainly.

**The unit of commit is the effect, not the run.** A run that declares a refund and an email has not declared an atomic write set. The email can commit while the refund waits on a budget, and a rollback between the two leaves one committed and one withdrawn. Each effect is its own transaction at the gate. This is by design: external systems offer no two-phase commit across a payment provider and a mail server, and pretending otherwise would be worse than saying so.

**The write's result reaches the transaction as a read.** `await ctx.confirmed(handle)` reads `outcome:<effect_id>`. Before a final state it is absent and the run is pending. When the outbox reaches `confirmed`, `failed`, `unknown` or `superseded`, the key appears, the run is rolled back, and the step re-executes with the outcome in its snapshot. A step learns that its own write happened the same way it learns anything else: by re-reading. There is no "resume after the await". This is the fact that makes the own-writes question unavoidable, and it is taken up below.

The lock on the external key also explains conflicts and supersede. Two cases that want different arguments under one `(action, key)` are two versions. Neither commits until an operator picks one (`test_a_conflict_waits_for_an_operator`), and the loser's outcome is `superseded`. A failed effect keeps its claim, so no one can retry it under a fresh key by accident, until a transaction deliberately supersedes it with `ctx.act(..., supersedes=failed)`. The new effect has `issue + 1`, hence a new idempotency key the target will not deduplicate away, and the failed one gives up its claim (`test_a_failed_effect_is_reissued_under_a_fresh_key`).

### Predicted writes are the committed write's stand-in

A committed refund changes `refunded_cents` in the payments system, and the CDC feed shows that change some seconds later. In between, every reader of that field would see a world the engine knows to be stale. `Writes` closes the gap. Declaring the effect reads the field's current value (a premise, so a change to it before admission rolls the run back) and computes the predicted post-value. At admission the prediction goes into `admitted_writes`, and `overlay` substitutes it for the world's value while the world still shows the snapshot value and an observe window is open. When the source catches up, or the window closes, the world wins again. `unobserved` flags a confirmed effect whose prediction the world never showed, which is the reconciliation alert a write-behind cache needs.

Before admission the prediction is visible only to the case's descendants (`visible`). A child reading its parent's tentative write is reading an uncommitted value, and `depends` holds the child's effects and approvals until the parent's effect commits. If the parent is rolled back, the write disappears and the child's read of it fails validation, which is a cascading abort, computed recursively inside `rollback`. Children are nested transactions in the ordinary sense.

## A committed write a re-execution no longer wants is compensated

Here the model has to leave transaction processing proper, because no database lets you un-commit. The engine does the next best thing, and the rule is mechanical.

A run's declarations are the full statement of what the (case, step) wants. An effect that is past the gate and that the step's latest run does not declare is an orphan (`orphans`). If the latest run is still pending it is still deciding and nothing happens. Once it is done, the engine opens a `revisit:<workflow>:<step>` case whose input is the list of orphans, and the step's `@wf.revisit` handler runs:

```python
@shipping.revisit(decide)
async def undo(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall, Recall(order_id=e.args.order_id))
```

The handler is a full step: its own read set, its own calls, its own effects through the same gate. It is a compensating transaction, and the engine's part ends at telling it what is unwanted. What "unwanted" means is the handler's decision. A recall for a shipment is one answer. Doing nothing is another. `test_revisit_compensates_an_effect_the_step_no_longer_wants` pins the shape: a `ship.decisions` row flips from `ship = true` to `false` after the shipment went out, `decide` re-runs and returns `{"shipped": False}`, and the handler issues the recall.

Cancellation is the same path. A case whose row retracts has no live runs, so every committed effect of every step is an orphan at once.

This is a saga. The difference from the usual presentation is the trigger. A saga compensates when a later step throws. Here compensation is the diff between what is committed and what the latest valid run wants, computed as a view, with no exception anywhere.

## Everything a step waits for is a read

The protocol's key grammar is the list of things a transaction can read. Each key has a writer, and the writer's behavior is the policy for when a recorded observation is replaced by a newer one:

| The step waits for | Key | Who writes it | When it changes |
|---|---|---|---|
| a row | `row:<relation>/<id>/<field>` | the source system | whenever the row changes |
| the previous step | `output:<wf>/<case>/<step>` | that step's latest done run | when it re-decides |
| a model | `result:<fp>` | the runtime, once | never: a different prompt is a different key |
| a tool | `result:<fp>` | the runtime, once or on `fresh_for` expiry | on expiry, when the new answer differs |
| a person | `result:<fp>` | the reviewer | each time an approver answers |
| a timer | `after:<wf>/<case>/<step>/<name>` | the clock | once, at `fire_at` |
| a deadline race | `race:...` | the raced key, or the clock | once: the answer if it came first, else `timed_out` |
| its own effect | `outcome:<effect_id>` | the gate | once, at a final state |
| a child | `result:case:<wf>/<case>` | the child's finishing run | once |
| events | `events:<wf>/<case>/<name>` | application code | on each `Client.send` |

Everything the SDK offers falls out of this table and the gate.

**Model and tool calls** are reads of `result:<fp>` where the fingerprint hashes the full request. An unanswered call is also a request: the runtime sees it in `open_calls`, makes the call, and writes the answer to `results`. An answered call is a plain read. Memoization is not a feature on top. It is what a keyed read is. The identity includes the case, so two steps of one case asking the same question share one answer.

**`fresh_for`** is the one place a recorded observation expires. Without it, a tool answer is the step's memory of what it observed, and nothing but a changed request replaces it. With it, `open_calls` reopens the call once `expires_at` passes and a live run still reads it. A new answer that equals the old changes nothing, so nothing re-runs (`test_fresh_for_refreshes_and_reruns_only_on_a_new_answer`). `fresh_for` turns a one-shot read into a polled subscription, which makes the tool answer behave like a view row.

**Approvals** are two things at once: a request posted to a queue, and a read of the answer. The request is cheap to withdraw (it leaves `approvals` the moment its run is rolled back or an upstream step is re-deciding), so it is an external write that needs no settle window and no lock. The identity hashes the material fields of what the reviewer sees, so a re-run that rewords the request keeps an answer already given, and a re-run that changes the amount opens a new request with none.

**Timers** are reads whose writer is the clock. `after:` is a temporal filter in `current_base`: present once `mz_now()` reaches `fire_at`. The deadline is part of the read's identity, carried back to the step in `timers` on every later run, so a re-run cannot push its own deadline back (`test_a_rerun_keeps_the_approval_deadline`). A race key reads the raced key with a deadline: the answer if it appeared before `fire_at`, else `{"timed_out": true}`, and a late answer never replaces a timeout because the race key is the only key the step reads.

**Children** are nested transactions: started by a `child` intent (provisional, like every declaration), reading their parent's tentative writes through `visible`, blocked from committing by `depends`, and read by the parent through `result:case:`.

**Steps** are the same rule applied to a chain. A step with `after=x` reads `output:<wf>/<case>/x`. While `x` is pending, failed or rolled back, its latest done output stays visible so downstream does not flicker, and `step_blocked` holds downstream effects and approvals until `x` is done again. `depends` and `step_blocked` are one rule stated twice: a transaction that read a provisional value may not commit.

**Checks** are read-only transactions whose output gates commit. `hold_while` runs as a virtual workflow per effect, and its `false` on current data is what `hold_clear` reads. `confirm_when` makes commit two-phase: `ok` from the action body is `executed`, not `confirmed`, until a check that reads the target system's record returns `true` on current data (`test_hold_while_and_confirm_when`).

## The own-writes invariant

The model so far has a gap, and the current implementation falls into it. The gap is what a step sees of the keys its own effects change.

In a database transaction, read-your-writes is the obvious contract: after you write X, reading X returns your write. The intuition does not carry over, because there is no "after" inside a step. A step that acted and awaited the outcome runs again from the top once the write has committed. If its snapshot now shows the post-state, the step is not reading its own uncommitted write within one execution. It is evaluating its decision function at the state that decision produced. For "refund unless already refunded", or any "do X unless X is done", the second evaluation decides the opposite.

The trace for the example, with an order of $400 and a model that proposes $300:

| Run | `refunded_cents` seen | Guard | Declares |
|---|---|---|---|
| 1 | 0 | 300 <= 400 - 0, passes | the refund, then pending on `outcome:` |
| gate | | | refund admitted and executed, overlay shows 30000 |
| 2 | 30000 | 300 > 400 - 300, fails | escalate, no refund |

Run 2's declarations no longer include the refund. It is an orphan. The revisit handler reverses it. The case ends as an escalation with the customer's money taken back.

The implementation half-knows this. `own_admitted` exempts a run's read of its own predicted write from `rollback` and `due` while `current` shows the prediction: the engine has decided that a change the step itself declared is not a reason to re-decide. But the runtime's `_fetch` serves the re-run from `current` and `visible`, so the step is handed the very change the engine said does not count. Validation and the snapshot disagree about what the transaction's inputs are. The spec papers over this with a rule: a decision must rest on facts its own effects leave unchanged. Every natural guard violates it.

The fix is to state the invariant the engine was already reaching for and make both halves honor it:

> For every key in a run's read set, the value a re-run sees is the value validation compared the recorded read against.

Validation does not count a step's own declared writes as invalidation, so the snapshot must keep showing those keys at the value the step decided on. Concretely (the design in `docs/plans/2026-11-06-own-writes.md`): at admission, for every key the effect's `Writes` names, the engine records the value the declaring run read. For the life of the case, that (case, step) reads the recorded value, and changes to that key never roll its runs back. Everyone else sees the overlay, then the world. The rule as an author reads it: your step re-decides whenever something it read changes, unless the change is one your own action declared it would make.

`Writes` also names tools. A balance is more often behind an API than a CDC feed, and a step that reads it through a tool with `fresh_for` and then refunds has the same hazard once the answer expires and the refetch shows less. `Writes(tool=get_balance)` says the action changes what that tool reports. It has no prediction, since bystanders refetch on expiry anyway. For the declaring step, the recorded answers of that tool are frozen like a view field, and the call stops reopening on that step's behalf.

The trace under the invariant: run 2 reads `refunded_cents = 0`, the guard passes, the same effect id is declared again, `ctx.confirmed` returns, the output is `refund`. It stays stable when CDC catches up to 30000, and when another case refunds the same order later. The guard in the example is correct as written.

What it costs. A step cannot read the post-state of its own action from the world, since it sees the pre-state. It derives the post-state from its arguments. The freeze is per field for that step and holds against every writer, so a step that refunded does not re-decide on a later change to `refunded_cents` caused by someone else. A second step of the same case still sees the live value, and a chargeback still reaches the step through `open_chargeback`, which the refund does not declare. Two effects on one field in one step predict from the same base. The declaration is on the action, once, rather than reasoning in every step.

The name for the contract is read-your-snapshot, not read-your-writes. A transaction's reads are its inputs, its writes are its outputs, and in no OCC scheme does a transaction conflict with itself. Its writes reach it as outcomes, through `outcome:`, which is how it learns the commit happened.

## Where the implementation and the spec do not fit the model

Each item says which side should move.

1. **`own_admitted` and `_fetch` disagree.** Validation exempts a step's own predicted writes while the snapshot serves the post-state. The implementation should change: replace `own_admitted` with a `frozen` relation keyed by (case, step, key), excluded from `rollback` and `due` outright, and served by `_fetch` over `current` and `visible`. The exemption today is also timing-dependent (it lapses once the world moves past the prediction), which no invariant can be stated over.

2. **The protocol's determinism rules, the `Ctx.act` docstring and the `Writes` docstring state the fixed-point rule.** The spec should change to the invariant above. The refunds example should read `refunded_cents` again and lose the comment forbidding it.

3. **A re-run re-derives its prediction from the overlaid value.** Run 2 today records `refunded_cents = 60000` for a $300 refund, masked only by the rollback exemption. The freeze fixes it as a side effect: the prediction is always `0 + 30000`.

4. **`Writes` has no tool form.** The SDK should gain `Writes(tool=...)`, and `open_calls` should not reopen a call that only frozen runs read.

5. **The unit of commit is the effect.** The spec says this only implicitly, in the gate being keyed by `(action, key)`. The model should say it outright so no one expects a run's effects to commit together. No implementation change.

6. **The settle window is a heuristic.** The spec describes it as the mechanism that keeps a flapping decision from reaching the target, which is right, but it should also say that it buys probability, not a guarantee, and that the guarantee is compensation. No implementation change.

7. **Three identity scopes.** Effects are global, calls are per case, approvals are per step. Each scope is the scope at which its writer deduplicates (a target sees one idempotency key, a case shares a model answer across steps, a reviewer's answer binds to one request). It is coherent but it has to be learned. Not worth changing.

8. **`output:` serves a rolled-back run's output.** Downstream reads a provisional value and is held by `step_blocked` rather than rolled back. This is a cascading hold instead of a cascading abort, chosen so a re-run that suspends does not re-run its downstream for nothing. The model accommodates it as the same rule `depends` applies. The spec should name the rule once, in one place, rather than describe the two views separately.

## Against replay of an event history

The replay model says: a workflow is code plus an append-only history of commands and results. On recovery, re-run the code, match each command it issues to the next history event, and hand back the recorded result. The code must therefore issue the same commands in the same order given the same prefix. That is control-flow determinism, and it is why changing workflow code mid-flight needs a versioning API, why a stray `if` on the date is a production incident, and why reacting to the world after a step completed is a separate mechanism (signals, queries, updates) rather than the default.

The transaction model asks for less and gives more.

**Determinism is in the inputs, not the control flow.** A step must be a function of its snapshot. It does not have to issue the same commands as last time, because the engine never matches commands against a history. It diffs want sets. A new code version re-executes against the same snapshot and declares whatever it now wants. Anything it stops wanting is withdrawn or compensated by the same rule that handles any re-decision. There is no history to version.

**Reacting is the default.** Every read is a subscription. The chargeback case needs no signal handler: the step read `open_chargeback`, so it re-runs when it changes. Waiting for a person, a timer, a child, a tool refresh or your own effect's outcome is one mechanism.

**The state is a table, not a log.** Per (case, step) the engine keeps the latest run's reads and declarations. Superseded runs are deleted. What is due, what is held and why, what is waiting on a person, what conflicts, and what is orphaned are views an operator can query. The history that matters is in the outbox, where irreversible things are recorded.

**No critical sections.** Validation is a view. The runtime holds no lock between reading and recording, and a stale record is simply rolled back.

What it costs.

**The step holds no state across waits.** Everything it knows is in its reads. A loop that accumulates history has to put that history into something the snapshot holds: the prompt of a model call, the full event list, a child's input. The engine re-executes from the top on every change, so an agent loop recomputes over its whole history each time, and prompts that are memo keys grow with it.

**Compensation is yours.** The engine computes what is unwanted. It cannot know that a recall undoes a shipment, or that nothing undoes an email. Sagas have the same cost, but a saga author chooses where compensation can happen. Here any re-decision after commit can trigger it, and the settle window only makes that rarer.

**Commit is per effect, delayed, and not atomic across effects.** Every external write waits out its settle window. A run's effects commit independently.

**No read-your-writes.** The post-state of your own action comes from your arguments. Fields and tools your action changes must be declared, and an undeclared one reaches the step like any input and reverses the decision.

**Observation policy is per key kind.** When a recorded observation is replaced is a table (above), not a theorem. `fresh_for` and `Writes` are the author's two knobs on it, and both are declarations the author has to remember.

**The snapshot travels.** Every invocation ships the step's read set to the endpoint. Steps with large read sets pay for it on every re-run.

## The model in five sentences

A step run is a transaction: it reads a snapshot, the engine records what it read, and it declares what it wants. The engine validates the read set forever and re-executes the step when a read fails, replacing its declarations, which are provisional and withdrawn for free. Effects are external writes, so each commits through a gate, under a lock on its business key, after a settle window and whatever checks and budgets the action declares, and the step learns of the commit by reading its outcome. A committed effect that a later run no longer declares is compensated by a handler that is itself a transaction. A step never sees its own writes in the world: for keys its action declared it would change, it keeps reading what it decided on, because the transaction's reads are its inputs and its writes are its outputs.
