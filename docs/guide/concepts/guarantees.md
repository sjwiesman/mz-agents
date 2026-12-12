# Guarantees

This page states what mz-workflows promises, in plain words, under which assumptions, and what it does not promise. It is for anyone deciding whether the engine fits a workload, and for operators who need to know what can and cannot go wrong. Each guarantee names the property of the execution model that states it precisely, such as (S1), defined in [`formal/MODEL.md`](../../../formal/MODEL.md).

## Assumptions

The guarantees hold when these are true. Some are yours to keep.

| Assumption | Who keeps it |
|---|---|
| **One runtime at a time.** At most one runtime process runs against an engine schema, and a restarted runtime starts only after the old one has stopped. The runtime may crash at any point. | You, or whatever supervises the runtime. Nothing in the system enforces it. |
| **Strictly serializable reads.** Every connection uses `transaction_isolation = 'strict serializable'`, and a read sees every key at one instant. | The runtime and `Client` set it, and the runtime refuses to start otherwise. |
| **A body is a function of what it reads.** It reads no clock but `ctx.now`, does no I/O outside `ctx`, and uses no randomness. | You. The SDK enforces what it can. |
| **Observables are safe to repeat.** An observable may be called more than once. | You. |
| **Action bodies classify honestly.** Returning means the write happened. `RetryableError`, `PermanentError` and the types in `permanent=` mean this request did not write. Anything else means it may have. An `Idempotent(ttl=)` target deduplicates by idempotency key and replays the first result for at least `ttl` plus one request timeout. | You. |
| **No handler cycles.** An undo case does not declare an effect that can itself become an orphan, and child nesting has no cycle. | A cycle fails with an error. |
| **A body never reissues an `unknown` effect.** | The SDK: `reissue=` takes only a failed or undone effect's error. |
| **For progress only:** the runtime keeps working and restarts if it dies, a worker of each code version is connected and answers, source data reaches the database, and inputs eventually stop changing. | Your deployment. |

## Seals

- **A seal never changes.** A case that ended with `ctx.end` stays ended with the same result. A sealed step keeps its result. (S1)
- **A case that ended with `ctx.end` owns exactly what its sealed run declared,** whatever is recorded after the seal. A run in flight when the case ended changes nothing. (S2, S4)
- **No effect of a case that ended with `ctx.end` is undone because its parent dropped it.** (S3)
- **A run that disagrees with a seal never counts.** The run that stands for a case used the sealed result of each of its sealed steps. (S5, S6)
- **Every accepted run was, at some instant after it was recorded, the latest run of its case, done and valid.** (S7, O1)

## Maintain and commit

- **A committed effect, once sent, is never undone by the engine.** No run, departure or stop takes it back. Only an operator can.
- **A maintained effect is undone when its reason goes away:** an accepted run stops declaring it, or its case ends because its row left or it was stopped. It is done again when a run declares it again, unless the case undid it itself with `ctx.undo()`.
- **Ending commits.** Every effect the run that returned `ctx.end` maintains is committed, sent or not.
- **A commit is once for its obligation**: (action, business key) in the scope `once_per` names, the row by default. Declared again with other args after it was sent, it sends nothing and is listed in `notices`. A returning row finds its commit made.

## Ownership and hold

- **Only a valid run withdraws.** If an effect became an orphan, a run of its case that was valid omitted it, and so did every later run, or the case ended because its row left or it was stopped. A run that was never valid withdraws nothing. (O2)
- **A child stops existing only if a valid run of its parent dropped it,** and so did every later run. (O3)
- **Nothing is admitted for a case that is still deciding.** An effect is sent, or retried, only if the newest run of a settled case declares it, is valid and did not fail. (O4)
- **No undo runs while a case that asked for the effect is undecided,** itself or through a child. A case that asks for the undo itself, by the run it stands on, is the exception. (O5)
- **No undo runs for an effect another case still owns,** unless every owning case asks for it by the run it stands on. (O6)
- **The levels of certainty nest:** a decided case stands, a case that stands is settled, a settled case exists. (X1)
- **A case's base only moves forward.** (X2)

## The gate

These hold for undos as well as effects.

- **A write happens only for an effect the gate recorded as attempting.** (G1)
- **A write happens at most once:** for a `NotIdempotent` effect always, and for an `Idempotent` one when the target deduplicates as promised. (G2, G3)
- **One write per business key among live cases.** At most one effect of a business key is attempting, confirmed or `unknown` for live cases. A confirmed or failed effect of an ended case that stays (committed, or ended with `ctx.end`) releases its key. (G4, G5)
- **States tell the truth.** A `confirmed` or compensated effect wrote. A `failed` effect did not, even against a target that refuses a request for an effect it already wrote. (G6)
- **`unknown` is honest.** An effect is `unknown` only after an attempt whose outcome the runtime did not see cleanly. An `unknown` answer with no attempt left ends the effect `unknown`. (G8, G16)
- **An idempotent effect is not given up without trying.** It ends only after a request was sent, or its window closed. (G9)
- **Final is final.** A `confirmed`, `failed` or `unknown` effect never changes state, a compensated one stays compensated, and a `failed` or `unknown` effect is never sent again. (G7, G12)
- **No stale retries.** No request is sent for an effect known not to have written that is no longer wanted. An undo is not retried after its target is owned again. (G10)
- **No last writer wins.** An effect is sent only if no case wants another unsent version of its business key, or an operator chose it. (G11)
- **A failed effect keeps its business key** against every other version but its reissue, unless an operator's conflict resolution chooses another version. (G15)
- **An `unknown` effect keeps its business key** among live cases, and is never sent again. (G13)
- **A retryable refusal is retried.** A clean retryable refusal with an attempt left never ends an effect `failed`. (G14)

## Compensation and maintenance

- **Undo runs newest first** among the orphans one case declared, and among the effects a saga asks to undo. (U1)
- **Only a confirmed effect is undone, and at most once.** (U2)
- **A saga leaves nothing behind.** A case that ended by returning from `ctx.undo()` owns no effect still idle or attempting, and no confirmed maintained effect that is not committed. No effect of the saga confirms after it ended and stays in place, except what it committed. (U3)
- **A next issue follows a real undo.** A run maintains the next issue of an effect only if it read the effect compensated, and only if its case did not ask for that undo. A `failed` or `unknown` effect gets no next issue this way. (U4)
- **Cleaning up old runs changes nothing** the engine decides. (M1)
- **Case existence converges** in a number of rounds bounded by the nesting depth of children. (R1)

## Progress

Under the progress assumption, once inputs stop changing:

- **Work runs out.** No run, check or request stays in flight. (L1)
- **Every live case catches up** with the current data. (L2)
- **A done, valid run is accepted,** and ends its case if it returned `ctx.end`. A run that executed a step afresh while another run's execution was sealed re-runs once first. (L3)
- **No effect stays in flight.** (L4)
- **A wanted effect is sent** when it is valid, has no conflict, and its business key is free or held only by the `failed` effect it reissues. (L5)
- **An orphan is undone** once its askers are decided, unless the undo ends `failed` or `unknown`. (L6)
- **A saga's `ctx.undo()` does not wait forever** once every owner of the target asks, every other asker is decided, and the target is next in order. (L7)
- **A saga does not wait forever for its own effects** when what it waits for is attempting, or idle and entitled to be sent in the sense of L5. (L8)
- **An undone effect that is maintained again is sent again.** A case that did not ask for the undo and maintains the effect again runs again and declares the next issue, which the gate then admits. (L9)

These say exactly what is sent and undone. They promise nothing for an effect that is held, contended or blocked by an operator control.

## What is not guaranteed

- **The moment after a check.** A send and an acceptance each act on a check. A change that lands after the check does not stop them. An undo whose request started before a case owns its target again runs to its end.
- **First through the gate.** Of two versions declared at different times, the first to be sent takes the business key. A version that does not exist yet cannot contend.
- **Progress while a case holds.** A case that stays pending, failed or rolled back keeps what it holds, keeps a contended business key contended, and keeps undos of what it dropped waiting, even when it waits on something unrelated.
- **A business key after a failure.** A `failed` effect keeps its key against every other version until your body reissues it, or an operator's conflict resolution chooses another version.
- **An undo that fails.** Its target stays `confirmed`. An `unknown` undo may have written at the target. A person decides.
- **A fresh attempt budget.** `max_attempts` covers an effect ID's whole life.
- **At least once for `NotIdempotent`.** A crash just before sending ends the effect `unknown`, possibly unsent.
- **Telling a bug from a lost write.** An unclassified exception ends an effect `unknown`, even if it was raised before any request.
- **Atomic groups of effects.** The effects of one run are admitted one at a time.
- **What `ctx.undo()` leaves.** An `unknown` effect is not undone. If the write should go, an operator reverses it by hand. A committed effect is not undone. An effect that only an earlier run of the saga named, and that another case sends later, belongs to that case.
- **A write that stays undone.** A case that maintains an undone effect again gets its next issue, and the write happens again, for example a refund paid again after its reversal. Commit the effect, or end the case, where a repeat is wrong.
- **Decisions about to change.** The settle window reduces, and does not prevent, admissions of decisions an input in flight would change. Compensation handles the rest, for maintained effects.
- **Availability.** One runtime, no standby, no failover. While it is down nothing runs or is sent. No deadline or decision is lost. This is the main reason not to use mz-workflows for a workload with an uptime target.
- **Several runtimes.** Every guarantee assumes one.
- **Voided steps and retained children** are outside the seal guarantees. A voided step runs afresh when a run reaches it again. A retained child's result expires.
- **Memory across stays.** A row that comes back after its grace starts a new case with no approvals, sealed steps or timers of the last one. Only observable answers are shared across the stays of a row.

## How we know

The execution model is defined in [`formal/MODEL.md`](../../../formal/MODEL.md), with every property above, the assumptions and the design decisions behind them. Two artifacts check it:

- a TLA+ specification, `formal/spec/Model.tla`, checked with the TLC model checker over small scenarios, with crashes at every step. For each rule, a mutation that switches the rule off makes a named property fail, which shows the rule is needed
- Lean proofs, in `formal/lean/`, of the rules that do not depend on time, for every state rather than bounded instances.

Know the limits. The checks are bounded to small instances. Some features, such as loops, timers and settle windows, are outside the specification. The specification and the proofs are written by hand from the rules, and nothing ties them mechanically to the SQL or the Python. Treat them as strong evidence for the design, not as a verification of the code. The paper, [mz-workflows: Durable, Reactive Workflows as Transactions over Incrementally Maintained Views](../../papers/mz-workflows.md), explains the model, the evidence and its limits in full.
