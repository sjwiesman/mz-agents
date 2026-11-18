# The mz-agents execution model, with the least stored state

This is a definition of the execution model in which every durable fact is stored once. A fact that follows from other rows is a view, not a row. Three artifacts check it, all in this directory:

- `Model.tla`: the dynamic rules, checked by TLC, safety and liveness together.
- `Model.lean`: the static rules, proved for every state, over the record files of `formal/lean`.
- This file: the definition, the design decisions and the refinement map.

Section 12 lists what differs from `formal/MODEL.md`.

## 1. Scope and assumptions

**In scope.** One runtime process at a time. It may crash at any step and restart.

**Out of scope.** Several runtimes at once, failover, upgrades, throughput.

The model guarantees its properties under these assumptions.

| # | Assumption |
|---|---|
| H1 | Materialize is strictly serializable for the runtime's statements. A read transaction reads every key at one timestamp. Every connection sets `transaction_isolation = 'strict serializable'` and the runtime refuses to start otherwise. |
| H2 | At most one runtime process runs against an engine schema. A restarted runtime starts after the one before it has stopped. |
| H3 | A body is a function of its snapshot, `ctx.now` and the code version. It does no I/O outside `ctx`. |
| H4 | A tool may be called more than once. |
| H5 | An action body classifies its outcome honestly: `ok` means the write happened, `retryable` and `permanent` mean it did not, a lost response means either. The target of an `Idempotent` action deduplicates by idempotency key, and replays the first result, for at least `ttl` plus one request timeout. |
| H6 | Rows of one table that a view orders by `at` carry stamps in commit order. This holds because one runtime writes them and a write commits after every time already read. |
| H7 | No handler case, undo case or descendant of one declares an effect that can be an orphan, and child nesting is acyclic. The SDK enforces the first for revisit handlers. `cases` fails with an error at a recursion limit otherwise. |
| H8 | For liveness only: every runtime loop that has work takes its next step, a dead runtime restarts, the endpoint answers, and inputs change finitely often. |
| H9 | A body declares the reissue of an `unknown` effect only after it reads an operator's decision to reissue that effect. The decision is a fact: it is never taken back. |

## 2. State

All durable state is rows of insert-only tables, except where maintenance deletes. Every row carries a stamp `at` from the logical clock.

| Name | Content |
|---|---|
| **Keys** | Every value a body can read is the current value of a key: an input row, a result, an outcome, a seal, a timer. `current(k)` is a view. An absent key has the value `NULL`. |
| **Cases** | A case is (workflow, case ID). A root case comes from a case relation or a `start` fact. A child case comes from a declaration of a parent. |
| **Runs** | `runs[c]` is the sequence of recorded runs of case `c`, in version order. A run has a status (`done`, `pending`, `failed`), a flag `ends` (it asked to end the case), its output, its reads with the values seen, and its declarations: effects, children, scopes that ended with their outputs, requests. |
| **Reads** | One row per key read, with the value at `read_at` and the scope it was made in. |
| **Accepted** | `accepted`: rows (run, scope). Scope `''` accepts the run's body. Scope `S` accepts the run's execution of step or iteration `S`. A scope of a case has at most one row. This is the only table the Settler writes. |
| **Declared** | `declared`: rows (case, kind, ref), one for every effect and every child a recorded run of the case declared. Written when a run is recorded and deleted only when the case is archived. |
| **Outbox** | The rows of an effect: `attempting`, `retryable`, `released`, `confirmed`, `failed`, `unknown`. `state[e]` is the newest row, and `open` when there is none or it is `released`. `attempts[e]` counts the `attempting` rows since the last `released` row. The idempotency window of `e` opens at the first of those rows. An undo is an effect and has the same rows, each carrying the effect it compensates. |
| **Resolutions** | `resolution[key]` is the effect an operator chose for a contested key. |
| **Requests** | A tool call (a model is asked from a tool body) or an approval is a read of a `result:` key plus a ledger row. An answer is a write to that key. |
| **Time** | The logical clock of Materialize. No rule compares it with a process clock. |
| **Runtime memory** | The snapshot of an invocation in flight. The verdict of a Settler recheck. For each effect, whether this process wrote its newest `attempting` row and has not yet sent the request. A crash erases all three. |

What is not stored, because it is a function of the rows above:

| Fact | Derivation |
|---|---|
| The case seal and the case's result | The `accepted` row of scope `''` whose run asked to end the case, and that run's output. |
| The output of a sealed scope | The output the accepted run recorded for the scope. |
| `compensated` | The outbox has the effect's undo `confirmed`. |
| A reservation of a key | Not needed: see DD7. |

## 3. Derived relations

Each is a function of the state at one timestamp. `Model.lean` defines them over the record files, and `Model.tla` as operators.

| Relation | Definition |
|---|---|
| `accepted(r)` | `accepted` has the row (`r`, `''`). |
| `finished(c)` | Some kept run of `c` is accepted and asked to end the case. That run is the *sealed run* of `c`, and its output is the result of the case. |
| `sealed(c, S)` | `accepted` has a row (`r`, `S`) for a kept run `r` of `c`. Its output is the output `r` recorded for `S`. |
| `compensated(e)` | `state[u]` is `confirmed` for the undo `u` of `e`. |
| `state(e)` | `compensated` when `compensated(e)`, else `state[e]`. Every relation below, and the outcome key of `e`, read the outbox through it. |
| `visible(c)` | The runs of `c` that maintenance has not deleted. For a finished case: the sealed run alone. |
| `latest(c)` | The newest visible run. |
| `completed(r)` | `r` is done and accepted. |
| `owning(c)` | `latest(c)` and, while it is not completed, every visible run since the newest completed run, that one included. |
| `live_reads(c)` | The reads of `latest(c)` of an unfinished case, except those made in a sealed scope. One exception to the exception: the read of a scope's own `sealed:` key, recorded absent, by a run the seal does not name, stays live. |
| `rolled_back(c)` | Some live read of `c` differs from `current`. |
| `cases` | A root, a finished case, or a child that an owning run of a case in `cases` declares. A finished case is in `cases` whatever its parent declares. Derived undo and handler cases are roots. |
| `owned(c)` | For `c` in `cases`: the effects and children the runs of `owning(c)` declare, in the body or in a sealed scope the run reaches. |
| `stands(c)` | `c` is in `cases` and settled, and `latest(c)` is neither failed nor rolled back. |
| `settled(c)` | A root, a finished case, or a child that `latest(p)` declares for a parent `p` that stands. |
| `valid(e)` | `latest(c)` names `e` for some `c` that stands. |
| `wants(c, k)` | The effects of key `k` that `latest(c)` names. When it names none: the effects of key `k` in `owned(c)`. |
| `contended(e)` | Some case in `cases` wants another effect of `e`'s key whose state is `open`. |
| `conflict(e)` | The key has a resolution that is not `e`, or it has none and `e` is contended. |
| `yields(f, e)` | `state[f]` is `failed` or `unknown`, `e` is declared as the reissue of `f`, and `valid(e)`. |
| `blocks(f, e)` | `f` is another effect of the key of `e`, `state(f)` is neither `open` nor `compensated`, and not `yields(f, e)`. |
| `admissible(e)` | `valid(e)`, not `conflict(e)`, and no pause, check, budget or settle window blocks it. For an undo, `undo_admissible` of its target stands in for `valid` and `conflict`. |
| `eligible(e)` | `admissible(e)`, `state[e]` is `open`, and no effect blocks `e`. |
| `orphaned(e)` | `state(e)` is `attempting`, `retryable` or `confirmed`, `e` compensates nothing, and no case in `cases` owns it. |
| `related(a, b)` | `declared` has one case for both effects. |
| `undo_case(e)` | `e` is an orphan, confirmed, with a declared undo, and no related orphan with an undo is in flight or was confirmed later. |
| `decided(c)` | `c` is settled, and `latest(c)` is accepted and not rolled back. |
| `askers(e)` | The cases with an effect row in `declared` for `e`, and every case with a child row for an asker. |
| `undo_admissible(e)` | `undo_case(e)`, and every asker of `e` that is in `cases` is decided. |
| `due(c)` | `c` is in `cases`, unfinished, and has no run or is rolled back. |
| `acceptable(c, '')` | `c` stands, is unfinished, and `latest(c)` is done and not accepted. |
| `acceptable(c, S)` | `c` is settled and unfinished, `S` is not sealed, `latest(c)` ended `S`, and every read made in `S` or under it is current. |
| `stale(r)` | `r` is a run of a finished case other than its sealed run, or a visible run older than a completed run of its case. A run that an `accepted` row of a scope names is never stale. |

A declaration is *held* when it is owned and its case does not want it through a latest run that stands.

## 4. Rules

The eight rules of the paper. A name in parentheses is the switch that turns the rule off in a mutation config.

**K1 Record.** An invocation opens one read transaction, takes `read_at`, and reads every key the body needs at `read_at`. It records the run in a later write transaction: the run, its reads with the values seen, its declarations, and one row of `declared` per effect and per child declared (C2). The write reads nothing and is never refused. A run recorded after one of its values changed is recorded rolled back. A run recorded after its case finished is recorded and never read (A1).

**K2 Validate.** A run is valid while every live read of its case matches `current`. Validation never stops for an unfinished case. The engine re-runs a case in `due`. A run that executed a scope afresh is rolled back once another run's execution of that scope is sealed (B1), and its re-run reads the seal. This holds even when the two executions agree on the output, which costs one re-run.

**K3 Own.** A case owns what the runs of `owning(c)` declare. A completed run withdraws what it omits. Any other run holds it: a pending run, a failed run, and a done run that no recheck has accepted (A2). A finished case owns exactly what its sealed run declared, whatever was recorded after (A1). A parent that drops a finished child withdraws nothing of it: the child exists, is settled and keeps the effects of its sealed run (A4).

**K4 Hold.** Nothing commits for a case that does not stand. A commit is an admission, a request shown to a person, an acceptance, or the admission of an undo. Each commit is taken at a read of `stands`, in a transaction strictly after the run was recorded. An undo also waits until every case that asked for its target, itself or through a child, and still exists, is decided (C1, C3). The wait holds while such a case is pending on anything, an approval that has nothing to do with the target included. An effect declared in a sealed scope commits under the same rule as one declared in the body (A3).

**K5 Gate.** An effect commits once under its key.

1. *Admit.* The handler of a key reads `eligible(e)` and writes the first `attempting` row. The row takes the key.
2. *Attempt.* The request is sent after its `attempting` row. `ok` writes `confirmed` with the result. `permanent` writes `failed`. `retryable` with an attempt left writes `retryable` (F6), else `failed`. After an uncertain attempt of the effect, a `retryable` refusal with an attempt left leaves it uncertain (step 4), and any other refusal ends it `unknown`, not `failed`.
3. *Retry.* Before a retry from `retryable` the handler reads `admissible(e)`. If it holds, it writes the next `attempting` row. If not, it writes `released` (F2): the effect is open again, the key is free, and `attempts` and the window restart.
4. *Uncertain attempt.* An `attempting` effect whose request this process did not send, or whose response was lost, is uncertain. An `Idempotent` effect inside its window is sent again with the same key, whatever its attempt count (F3). The window check uses `ttl` minus the request timeout (F7). Any other uncertain effect is written `unknown`.
5. *Lock.* `attempting`, `retryable` and every final state keep the key. `compensated` frees it. A `failed` or an `unknown` effect yields it to its reissue, and to no other effect, while a valid run declares that reissue (F1, F8, F10). The reissue of an `unknown` effect is an operator's choice (H9), and the two effects may both have written. An effect that has been through the gate is never eligible again (F9), so an effect that yielded its key is never sent again.
6. *One handler.* One handler works on a key at a time, and every step reads the outbox state it acts on while it holds the key's in-process lock (F4, F5). Recovery and the sweep are the same steps, started from whatever the outbox says.

**K6 Compensate.** A committed effect that no case owns is an orphan. An orphan with a declared undo gets an undo case while `undo_case` holds. The undo is an effect on a key of its own, and every step of K5 applies to it: the admission, the attempt count, the durable `retryable` row, the retry recheck, the window and the uncertain re-send (UR, UF2, UF3, UF6). Its `admissible` is `undo_admissible`, at the admission and at every retry recheck, so a retry of an undo whose target a case owns again, or whose askers are no longer decided, is released. A released undo is admitted again once `undo_admissible` holds again. The `confirmed` row of the undo is what compensates its target: no second row is written. An undo that ends `failed` or `unknown` leaves its target confirmed with its key, and nothing starts it again. Orphans one case declared are undone newest confirmed first, and the order reads `declared`, which maintenance does not delete (C2).

**K7 Settle.** One Settler handler per case (B2) accepts runs. An acceptance is a recheck of `acceptable(c, scope)` for the latest run, followed by one row (run, scope) in `accepted`.

- *Scope `''`.* The run is completed. If it asked to end the case, the case is finished from this row on: the row is the case seal, and it is permanent.
- *Scope `S`.* The scope is sealed with the output the run recorded for it.

The recheck is in a transaction strictly after the one that recorded the run. The verdict is held in memory and dies with the process. No `reserved` row exists.

**K8 Time.** Every stamp a view compares comes from the logical clock, and stamp order is commit order for the rows of one case, one scope and one effect (assumption H6).

**Maintenance.** Maintenance deletes stale runs with their reads and declarations. It deletes no row of `declared`, `accepted` or the outbox of an unarchived case, and no run that an `accepted` row of a scope names (M2).

**Recovery.** A restart runs the loops. Nothing else is needed: an invocation in flight recorded nothing, a Settler verdict in memory wrote nothing, and every outbox state names its next step. `open` is offered again when eligible. `retryable` goes to the retry recheck. `attempting` is uncertain and follows K5.4.

## 5. Properties

S is safety, L is liveness. "TLC" names the property in `Model.tla`. "Lean" names the theorem in `Model.lean`. Each property has the number, the name and the meaning it has in `formal/MODEL.md`. Where the vocabulary differs, the statement here is in this model's vocabulary and section 12 argues it is not weaker.

### Seals

| # | Kind | Property | Checked |
|---|---|---|---|
| S1 | S | **SealFinal.** A seal, once written, never changes: the run it names and the output stay. | TLC `SealFinal`. Lean `seal_is_final` |
| S2 | S | **CaseSealOwns.** The owning run of a finished case is its sealed run and no other. | TLC. Lean `sealed_owning` |
| S3 | S | **SealedEffectsKept.** No effect of a sealed run is an orphan, whatever the parent of the finished case declares. | TLC. Lean `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` |
| S4 | S | **SealedRunIsLive.** A finished case stands, and the effects that may commit for it are exactly those of its sealed run. | TLC |
| S5 | S | **NoLateOwner.** A run recorded after a seal it does not agree with never stands. | TLC |
| S6 | S | **StepSealRespected.** The run that stands for a case computed with the sealed output of each of its sealed steps. | TLC |
| S7 | S | **SealedWasValid.** A case seal names a run that was, at some instant after its record, the latest run, done, current, and of a settled case. | TLC. Lean `sealed_is_accepted` |

### Ownership and hold

| # | Kind | Property | Checked |
|---|---|---|---|
| O1 | S | **AcceptedWasValid.** The same as S7 for every accepted run. | TLC |
| O2 | S | **WithdrawalDecided.** If an effect is an orphan and a case that exists declared it, a run of that case that was valid omits it, and so does every later run. | TLC. Lean `orphan_only_if_decided`, `unaccepted_orphans_nothing` |
| O3 | S | **ChildDropDecided.** A child that was declared and no longer exists was dropped by a run of its parent that was valid, and by every later run. | TLC |
| O4 | S | **NoHeldCommit.** An effect is admitted or passes a retry recheck only if the newest run of a settled case names it, is current and did not fail. | TLC. Lean `wanted_has_standing_owner`, `held_never_wanted` |
| O5 | S | **NoUndoWhileUndecided.** An undo is admitted or passes a retry recheck only if every case that asked for its target, itself or through a child, and still exists is decided. | TLC. Lean `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `undo_retry_waits` |

### Gate

Every gate property is stated for effects and undos alike. An `unknown` effect is *replaced* once its reissue has left `open`.

| # | Kind | Property | Checked |
|---|---|---|---|
| G1 | S | **AppliedIsRecorded.** A write happened at a target only for an effect the outbox records as attempted. | TLC |
| G2 | S | **NonIdemAppliedOnce.** The write of a `NotIdempotent` effect happens at most once. | TLC |
| G3 | S | **IdemAppliedOnce.** The write of an `Idempotent` effect happens at most once, under H5. | TLC |
| G4 | S | **KeyExclusive.** At most one effect of a key is `attempting`, `retryable`, `confirmed` or `unknown`, not counting a replaced effect. | TLC. Lean `eligible_key_free` |
| G5 | S | **OneWritePerKey.** Of the effects of one key, at most one is written and not compensated, not counting a replaced effect. | TLC |
| G6 | S | **OutcomeTruth.** A `confirmed` or `compensated` effect was written. A `failed` effect was not. | TLC |
| G7 | S | **FinalIsStable.** `failed`, `unknown` and `compensated` never change. `confirmed` changes only to `compensated`. | TLC. Lean `final_never_eligible` |
| G8 | S | **UnknownIsHonest.** An effect is `unknown` only after an attempt whose outcome the runtime did not see as clean. | TLC |
| G9 | S | **IdemFinalWasSent.** An `Idempotent` effect is final only after a request for it was sent, or its window closed. | TLC |
| G10 | S | **NoStaleRetry, NoStaleResume.** No request is sent for an effect that the runtime knows did not run and that is no longer admissible. For an undo: no retry is sent after its target is owned again or an asker stopped being decided. | TLC. Lean `retry_needs_admissible`, `undo_retry_waits` |
| G11 | S | **NoContestedCommit.** An effect is admitted or passes a retry recheck only if no case that exists wants another version of its key that has not been through the gate, or an operator chose it. | TLC. Lean `uncontested_safe`, `wants_latest` |
| G12 | S | **GivenUpIsDead.** A `failed` or an `unknown` effect is never eligible, admitted or sent again, whether or not it yielded its key to a reissue. | TLC. Lean `final_never_eligible` |
| G13 | S | **UnknownReissueIsChosen.** A request starts for an effect while another effect of its key is `unknown` only if it is the reissue of that effect and an operator chose the reissue. | TLC. Lean `not_reissue_blocked`, `gave_up_keeps_key` |
| G14 | S | **RetryableIsRetried.** A clean `retryable` refusal with an attempt left never ends an effect or an undo `failed`. | TLC |

### Compensation and maintenance

| # | Kind | Property | Checked |
|---|---|---|---|
| U1 | S | **UndoNewestFirst.** An undo is admitted or passes a retry recheck only if no orphan that one case declared with its target is in flight or was confirmed later. | TLC. Lean `undo_newest_first`, `undo_one_at_a_time`, `undo_retry_newest_first` |
| U2 | S | **UndoOnlyConfirmed.** Only a confirmed effect is undone. Its target is compensated exactly when the undo is confirmed, and the undo writes at most once (G2, G3). | TLC. Lean `compensated_iff`, `no_undo_not_compensated` |
| M1 | S | **MaintenanceInvisible.** Deleting a stale run changes no derived relation, the seals included. | TLC. Lean `maintenance_invisible`, `maintenance_finished_invisible`, `Undo.maintenance_keeps_cases` |
| R1 | S | **Convergence of `cases`.** Under H7 the recursion has one fixpoint, reached in a number of rounds bounded by the nesting depth. | Lean `cases_converges` |

Recovery has no property of its own: every property above is checked with crashes at every step.

### Liveness

All under H8. TLC checks each as "eventually always", after the bounded environment has gone quiet.

| # | Kind | Property | Checked |
|---|---|---|---|
| L1 | L | **Converges.** Every loop runs out of work: no invocation, recheck, attempt or undo stays offered or in flight. | TLC |
| L2 | L | **Reactive.** The newest run of every unfinished case that exists becomes current. | TLC |
| L3 | L | **DoneIsDecided.** A done, current run of a settled case is accepted, and its case is finished if it asked to end. A run that executed a step afresh and agrees with the seal another run's execution got is re-run once first (K2), so the property is stated for a case that has a run left under the model's bound. | TLC |
| L4 | L | **Settles.** No effect and no undo stays `attempting` or `retryable`. | TLC |
| L5 | L | **EntitledIsAdmitted.** An effect that is valid, uncontested, and whose key is free or held only by the `failed` or `unknown` effect it reissues, is admitted. | TLC. Lean `reissue_eligible` |
| L6 | L | **OrphanIsUndone.** An orphan with an undo whose askers are decided is compensated, unless its undo ended `failed` or `unknown`. | TLC |

## 6. Design decisions

**DD1. A finished case is its sealed run, and the seal is an acceptance.** A run that asked to end its case and is accepted finishes the case: one row says both. `visible` drops every run of a finished case but the sealed one, and `completed` is "done and accepted". A run recorded after the case finished is a newer run that nothing reads, so it neither withdraws nor turns the declarations of the sealed run into held ones, and the question of accepting it does not arise (`acceptable` requires an unfinished case).

**DD2. `settled` does not read acceptance. Acceptance reads `settled`.** A child is settled when the latest run of its standing parent declares it. That run may be pending: a parent that awaits its child must settle it, or neither ever finishes. So settled cannot require an accepted parent run. Acceptance needs a settled case, which keeps the Lean result that an unsettled child withdraws nothing. The dependency runs one way and adds no cycle to the views.

**DD3. Three levels of commitment, one predicate each.** `stands(c)` gates admissions, approvals and acceptance. `completed(r)` gates withdrawal. `decided(c)` gates undo. A pending run may commit effects, because awaiting an outcome is how a body waits. It may not withdraw. A done run withdraws once accepted. An undo needs the case's *current* latest run to be accepted and valid, so an accepted withdrawal whose inputs have since changed waits for the re-run.

`decided` is the bar for an undo, and nothing weaker is. A case that withdrew an effect and then waits on an approval that has nothing to do with that effect keeps the undo waiting until its run completes. The reason: an undo cannot be taken back, and a pending run is one the case has not committed to. The cost is the liveness under hold of section 11.

**DD4. The undo wait covers parents.** The wait covers `askers(e)`: the declarers and, through the child rows of `declared`, every case that declared one of them. The closure reads a stored table only, so it is positive recursion. The wait is a conjunct of the gate and adds no edge to the recursion of `cases`.

The reason: a parent that is re-deciding may declare the dropped child again, and the child then owns the effect again. An undo sent in between undoes work the tree still wants (`Mut_C3`). The cost is liveness: while a parent is pending or rolled back, no effect that a child it dropped committed is undone.

**DD5. A conflict counts what each case wants, not everything it owns.** Counting every owned declaration deadlocks a case against itself. A pending run that changes a version of an effect it awaits holds the old version, since only an accepted run withdraws, and a pending run is never accepted. The old and the new version then contend forever. The same happens to a reissue, whose run declares the failed effect and its reissue together. The rule: a case contends with what its latest run names for the key, and only when that run names nothing for the key, with what it holds. A version contends only while its state is `open`. Once a version is through the gate, the key's lock decides. Admission does not depend on the validity of another case's runs.

**DD6. An effect that has been through the gate is never eligible again.** A failed effect whose reissue is declared does not hold its key against the reissue, and the run that declares the reissue also declares the failed effect. Without an explicit state test the failed effect is offered again. `eligible` therefore requires `state[e]` to be `open`.

**DD7. No reservation, for an acceptance or for an effect.** With one runtime (H2), one Settler handler per case and one gate handler per key, a reservation row excludes nobody. For an acceptance a `reserved` row creates the one stuck state a seal can have: a handler that fails after writing it leaves the case out of the queue until a restart. For an effect an `admitted` row adds a second transaction to every admission, a recovery path that must not free the key between a release and a new reservation, and a state that the retry recheck duplicates. The rule K4 needs is that a commit follows a read of `stands` that is strictly later than the run's record. Any read that sees the run is. So the handler reads `eligible(e)` under the key's lock and writes `attempting`, and the Settler reads `acceptable` and writes `accepted`. A change committed between the read and the write is the residue of section 11, which a reservation does not remove either: a recheck is also a read followed by a write. A design with several runtimes needs an ownership protocol for keys and seals. Neither row is one, so keeping it buys nothing toward that design, which is out of scope.

**DD8. The gate handler is a state machine over the outbox.** Each step reads the state it acts on under the key's in-process lock, and recovery is the handler started at whatever state the outbox holds. No second code path acts on a row it read earlier. With one runtime the owner token carries no rule.

**DD9. The attempt count bounds clean retries. The window bounds uncertain re-sends.** A clean refusal is durable as `retryable` and counts toward `max_attempts`. An uncertain `Idempotent` attempt is sent again inside its window whatever the count, because the alternative is `unknown` for an effect that was never sent. A refusal after an uncertain attempt uses the count, and ends `unknown`, not `failed`.

**DD10. The window and the count restart at a release.** A release happens only when every attempt since the last release was refused cleanly, so the target has seen no write. Counting and timing from the first `attempting` row since the last release is therefore safe, and without it a released and re-admitted effect reads its old rows as a crashed attempt. This is why `released` is a row and `open` is a state: the row is the marker the count and the window read.

**DD11. The Settler has one job.** Completing a run, finishing a case and sealing a scope are each a recheck followed by a write of the same shape, for the same reader, the ownership views. They are one job with a scope, and one table. Running it in the per-case handler gives B2: no two acceptances of one case overlap.

**DD12. A scope acceptance requires a settled case, and no more.** K4 lists a seal as a commit, so `acceptable(c, S)` requires `settled`. It does not require "the whole run is valid", since a step is fixed by its own reads, and it does not require a done run: a pending run's step is sealed, which is why a scope acceptance cannot be read off the acceptance of the body.

**DD13. An `unknown` effect may be reissued by an operator's choice, and a key is yielded to the reissue alone.** An `unknown` effect may have written. It keeps its key so that nothing writes in its place unless a person decides so. `reissue=` carries that decision: the body declares the reissue only after it reads the operator's choice (H9), and the gate then treats the `unknown` effect as it treats a `failed` one. The original effect stays `unknown`. It is never eligible or sent again (G12). The effect and its reissue may both have written, so G4 and G5 leave a replaced effect out. That is the cost the operator accepts.

`blocks(f, e)` reads who asks. While the reissue is declared, another version of the key, declared by another case and chosen by a conflict resolution or by `on_conflict="first"`, must not take the key of an effect that may have written (`Mut_F10`). The rule is the same for a `failed` effect, where it costs nothing: a `failed` effect locks its key against other versions whether or not a reissue is declared.

**DD14. `on_conflict="first"` is proved in Lean and not checked by TLC.** The policy orders `wants` by `ready_at`. The Lean result `Conflict.fixed_first_safe` carries over to the pool of DD5. The TLA+ spec has no clock, so no config exercises the policy. The gap is accepted: the policy is a static rule over one state, which is what the Lean file covers.

**DD15. An undo is an effect, with every rule of the gate.** A clean `retryable` refusal of an undo is retried under the attempt count and is durable as a `retryable` row. An uncertain `Idempotent` undo is sent again inside its window. Each retry rechecks `undo_admissible`. The reasons: an undo with one attempt leaves a committed effect that nobody owns in place after one transient refusal (`Mut_UR`). A retry without the recheck is sent after a case owns the target again, or while an asker re-decides, which K4 forbids (`Mut_UF2`). A refusal kept only in memory is read as a crashed attempt after a restart (`Mut_UF6`). One path for effects and undos also makes the recovery of an undo the recovery of an effect (DD8). An undo that ends `failed` or `unknown` is not started again: its target keeps its key and an operator sees it in `stuck_compensations`.

**DD16. A finished child keeps its effects when its parent drops it.** The case seal is permanent and names the run whose output the case reported as final. A finished case is therefore a root of `cases`: it exists, is settled, and owns the effects of its sealed run, whatever its parent declares afterwards (S3, S4). A parent's withdrawal reaches an unfinished child and nothing of a finished one. Without the rule a re-run of the parent undoes the committed work of a case whose result other cases may have read (`Mut_A4`).

**DD17. The Invoker does not read `due` in its read transaction.** Safety does not need the read (config `Stale`): a run recorded for a case that is not due is recorded rolled back, or is never read. The read would save such runs and would add one view to the read transaction of every invocation. K1 keeps the smaller transaction.

**DD18. Acceptance is a row. No view replaces it.** Whether a run was ever valid cannot be read from the state once a newer run is recorded: `rolled_back` is defined for the latest run only. A rule that reads `rolled_back` in place of an acceptance row lets a done run that was never valid withdraw (`Mut_A2V`, Lean `Ownership.views_only_fix_forgets`).

**DD19. `declared` is a table. No view replaces it, and one table holds both kinds of row.** The undo order and the undo wait read what a case declared at any time, and maintenance deletes the runs that say so (`Mut_C2` for effects, `Mut_C3V` for children). Keeping the runs that link two orphans is not enough when another case still owns one of them at the time of the deletion (Lean `Undo.keep_linking_runs_misses_shared_effects`). An effect may be declared by several cases and a child by several parents, so neither row follows from an ID. Effect rows and child rows have one writer, one lifetime and one reader, so they share a table, and `askers` is one recursion over it.

**DD20. `compensated` is a view.** The undo's `confirmed` row carries the effect it compensates. `state(e)` reads it. The outbox then has one row for the fact, the two rows cannot disagree, and the transaction that confirms an undo writes one row.

**DD21. A seal's output is read from its run.** The run a scope acceptance names recorded the scope's output, and the sealed run of a case recorded the case's output. `accepted` holds no copy. The price is retention: maintenance keeps a run that a scope acceptance names (`Mut_M2`). The engine keeps that run for the effects the scope declared, and the sealed run of a case is never stale.

## 7. Open questions

None.

## 8. The counterexamples of the record models

Each is unreachable in `Model.tla`. The mutation configs switch one rule off and show the property fail.

| Counterexample | Source | Property | Rule or structure that excludes it |
|---|---|---|---|
| A run recorded after the case seal owns the case | Sealer C1, C2. safety.md 1 | S2, S3, S4, S5 | K1, K3: `visible` (A1) |
| The late run suspends and withholds the sealed run's effects | Sealer `Pending_asis` | S4 | K3: `visible` (A1) |
| A run that executed S afresh stands against the seal of S | Sealer C3 | S6, S5 | K2: the absent seal read stays live (B1) |
| A case seal and a step seal cross between recheck and write | Sealer C4 | S6 | K7: one handler per case (B2) |
| Two differing `sealed` rows | Sealer C5 | S1 | H2 with K7: a scope has one acceptance, and no row holds an output. Out of scope with two runtimes |
| A done run recorded invalid withdraws | Lean `sql_invalid_done_run_withdraws`. safety.md 2 | O2 | K3: `completed` needs acceptance (A2) |
| A rolled back parent run drops a child | Lean `sql_invalid_parent_run_drops_child` | O3 | K3 (A2) |
| A run never valid withdraws once superseded | Lean `views_only_fix_forgets` | O2 | K3: acceptance is a row, not a view (A2V, DD18) |
| `stale_runs` deletes the run that still owns | Lean `stale_runs_must_follow_rule` | M1 | Maintenance: `stale` reads `completed` |
| A sealed-scope effect commits for a rolled back run | Lean `sql_fixed_effect_commits_for_invalid_run` | O4 | K4: one `stands` for body and scope effects (A3). Lean only |
| An unsettled child's dropped effect is undone | Lean `sql_undoes_for_unsettled_child`. safety.md 3 | O2, O5 | K7: acceptance needs `settled`. K4: `undo_admissible` (C1) |
| Maintenance deletes the run that orders two undos | Lean `maintenance_loses_order`, `keep_linking_runs_misses_shared_effects`. safety.md 5 | U1, M1 | K6: the order reads a table (C2, DD19) |
| A conflict resolves itself while one declarer is rolled back | Lean `written_admits_contested`, `written_first_flips`. safety.md 4 | G11 | K5: `contended` reads `wants` (D1) |
| A revisit handler re-declares its orphan and `cases` oscillates | Lean `loop_never_converges`, `twin_oscillates` | R1 | H7, enforced by the SDK and a recursion limit (E1) |
| `reissue=` after a failure never runs | Gate `reissue`, `reissue_dead`. safety.md 6 | L5 | K5.5 (F1) |
| A retry is sent after the effect was withdrawn | Gate `retry` | G10 | K5.3 (F2) |
| A released effect reads its old rows as a crash | Gate `retry_naive` | G8 | K5.3: the count restarts at a release |
| Recovery never re-sends an `Idempotent` effect with `max_attempts` 1 | Gate `idem_sent` | G9 | K5.4 (F3) |
| The sweep writes over `confirmed` | Gate `solo`, `sweep_final`, `sweep_stale` | G7, G5 | K5.6 (F4) |
| Recovery frees the key between `released` and the reserve | Gate `sweep_gap` | G5, G7 | No reservation exists (DD7). A key is taken by an `attempting` row and recovery never releases one |
| A clean refusal is forgotten in a crash | Gate `resume`, `unknown` | G10, G8 | K5.2 (F6) |
| The window closes between its check and the request | Gate `window` | G3 | H5 with its slack, K5.4 (F7) |
| "At least one attempt per admitted effect" | Gate `attempt`, `nonidem_sent` | L4, G9 | Not a property. L4 and G9 replace it |
| Two runtimes adopt one effect | Gate `adopt`, `nofix` | G2 | H2. Out of scope |

## 9. Refinement map

For each rule: what implements it, and what in today's code changes. `views/` is `src/mz_agents/runtime/sql/views/`, `rt/` is `src/mz_agents/runtime/`.

### K1 Record

- **Tables.** `runs`, `intents`. New: `declared(workflow, case_id, kind, ref)`, `kind` being `effect` or `child`.
- **Loop.** `Invoker.run` and `Invoker._record` in `rt/invoker.py`.
- **Changes.**
  1. `_record` inserts one `declared` row per effect intent and per child intent, in the transaction that records the run. It is one statement over the run's intents.
  2. `effect_declarers` in `views/02_cases.sql` reads `declared`. The `undo:` arm, the revisit arm and the archiving guards read it as before.
  3. `Invoker.run` reads no agenda view in its read transaction (DD17). No change.

### K2 Validate

- **Views.** `current`, `live_intents`, `rollback`, `due`.
- **Changes.**
  1. `live_intents` keeps the absent read of a sealed scope's own `sealed:` key for every run but the one the seal names.
  2. `live_intents`, `latest` and every reader of "the latest run" read `case_runs` (see K3).
  3. `current` serves a `sealed:` key and a `result:case:` key from `seal_state` (see K7), and an `outcome:` key from `effect_state` with `compensated` derived (see K5).

### K3 Own

- **Tables.** New: `accepted(run_id, scope, at)`, insert-only.
- **Views.** `finished`: the runs with `runs.finished` and a row in `accepted` with scope `''`, with `runs.output`. New: `case_runs`, every run of an unfinished case and the sealed run of a finished one. `latest_done`, `owning_runs`, `latest` and `owned` read it. `latest_done` requires a row in `accepted` with scope `''`.
- **Changes.**
  1. Add `accepted` and `case_runs`.
  2. `owning_runs`: the newest run and, while it is not done and accepted, every run since the newest done and accepted run.
  3. `stale_runs` in `views/06_operations.sql`: replace each "newer done run" by "newer done and accepted run", add every run of a finished case other than its sealed run, and keep the guard for a run that sealed a scope.

### K4 Hold

- **Views.** `unsettled`, `valid_intents`, `held_effects`, `approvals`. New: `standing`, the cases that are settled with a latest run that is neither failed nor in `rollback`.
- **Changes.**
  1. `held_effects` requires the owner to be in `standing`, for body and sealed-scope effects alike. `valid_intents` drops `fixed` rows of a case not in `standing`.
  2. New view `undo_waits`: the effects whose askers include a case in `cases` that is unsettled, in `rollback`, or whose latest run has no acceptance. Askers are the positive closure of the effect rows of `declared` through its child rows. `admissible` excludes an effect with `compensates = e` while `e` is in `undo_waits`.

### K5 Gate

- **Tables.** `outbox`, with the states `attempting`, `retryable`, `released`, `confirmed`, `failed`, `unknown`. No `admitted` and no `compensated` row. `conflict_resolutions`.
- **Views.** `outbox_heads`, `effect_state`, `key_holders`, `claims`, `versions`, `candidates`, `blocked_commits`, `admissible`, `eligible`, `stuck_effects`. New: `wanted_versions`.
- **Loop.** `Effects.handle`, `execute`, `recover`, `sweep` in `rt/effects.py`.
- **Changes.**
  1. `effect_state` reports `compensated` for an effect when the newest row of an effect with `compensates = e` is `confirmed`. `key_holders`, `orphaned`, `voided` and the `outcome:` arm of `current` read `effect_state` and need no join of their own. `_confirm` writes one row.
  2. `Effects.handle` reads `eligible` for the effect under the key's lock and writes `attempting`. `_admit`'s reservation, `_recheck` and the `released` row of a failed recheck go away. `execute` starts from the `attempting` row.
  3. `execute` writes a `retryable` row after a clean refusal with an attempt left. `effect_state`, `orphaned`, `stuck_effects` and the tie-breaks treat it like `attempting`.
  4. `execute` reads `admissible` before a retry from `retryable` and writes `released` when it fails.
  5. `_ATTEMPTS_SQL` counts `attempting` rows since the last `released` row, and the window starts at the first of them.
  6. `execute` grants a resumed `Idempotent` effect one attempt inside its window, and compares the window against `ttl` minus the client timeout.
  7. `wanted_versions`: per case and key, the effects its latest run names, else the effects it owns, left out once their state is not open. The `first` arm of `candidates` and the `conflict` arm of `blocked_commits` read it. `versions` stays over `valid_intents`.
  8. `eligible` leaves out, among the holders of an effect's key, a `failed` or `unknown` effect whose reissue is the effect that asks, while that effect is in `valid_intents`. The intent row carries `reissue_of`. `claims` and `key_holders` keep the holder for every other reader.
  9. `eligible` requires the effect's state to be open: no row, or a newest row `released`.
  10. `_adopt` reads the effect's state again after `_live.add` and goes on only from that state. Recovery has two cases: `retryable` goes to the retry recheck, `attempting` is uncertain.
  11. `ctx.act` in `sdk/ctx.py` takes an `EffectUnknownError` as `reissue=` when the call also passes the operator's decision for that effect, an approval answer or an input fact the body read (H9). It raises `UsageError` without one. `EffectUnknownError` carries the issue.

### K6 Compensate

- **Views.** `orphaned` and the `undo:` and revisit arms inside `cases`, `orphans`, `stuck_compensations`.
- **Loop.** The undo case is an ordinary case. Its effect passes `Effects.handle` and `execute` like any other.
- **Changes.**
  1. The `undo:` arm joins `declared`.
  2. `cases` gets `ERROR AT RECURSION LIMIT`.
  3. The SDK raises `UsageError` when a revisit handler declares an effect ID from its `Revisit`.
  4. `stuck_compensations` in `views/06_operations.sql` lists an orphan whose undo is `failed` or `unknown`. No code path starts such an undo again.

### K7 Settle

- **Tables.** `accepted`. `seals` keeps its `timer:` rows and the `expires_at` of a retained child, which are outside this model, and loses the case and scope rows with their `reserved` and `released` states.
- **Views.** `seal_state`: per (case, scope) the `accepted` row joined to its run, with the output from `runs.output` for scope `''` of a run with `finished`, and from the run's `scope` intent otherwise. `finished` and every reader of a seal read it. `sealing`: `acceptable` for scope `''` and for the scopes.
- **Loop.** `Sealer` in `rt/sealer.py` and the seal queue in `rt/runtime.py`.
- **Changes.**
  1. Key the queue by (workflow, case).
  2. `Sealer.handle`: recheck `acceptable` for the scope, then insert into `accepted`. Remove the `reserved` row, `_settle`'s `released` row and `Sealer.recover`.

### K8 Time

- **Changes.** `Database.connect` in `rt/db.py` sets `transaction_isolation = 'strict serializable'`, and the client does the same.

### Maintenance and recovery

- **Statements.** `rt/sql/maintenance.sql`, `Runtime._maintain`, `Runtime.run`.
- **Changes.**
  1. Maintenance deletes from `declared` and `accepted` only when it archives the case.
  2. `Runtime.run` starts the loops. `Effects.recover` becomes one pass of the sweep with no age bound.

## 10. What is checked

### TLA+: `Model.tla`

Two cases, a root P and a child C that P declares. Bodies are functions of their snapshot and are set per config: which effects each declares for each input value, on which input P declares C, which effect a body awaits, whether a failed awaited effect is reissued, whether a case stays open, and whether P has a step. Effects `f`, `e` and `r` share one key and `e2` has its own. `r` is the reissue of `e`: a body that awaits `e` declares `r` when it sees `e` failed, and when it sees `e` unknown and reads the operator's decision to reissue. The undo of an effect is an effect of the spec, on a key of its own, and takes the gate's steps.

The durable state of the spec is three variables for cases, `runs`, `acc` and `decl`, and the outbox, `st`, `natt`, `expired` and `conf`. The case seal, the step seal with its output, and `compensated` are operators.

The spec covers, in one transition system: input changes. Invocations that snapshot and record later. Revalidation and rollback, through inputs, outcomes and the step seal. Acceptance of a run's body and of a step through one Settler handler per case, with the case seal as the acceptance of a run that ends its case. Ownership with withdraw and hold across parent and child. The gate with keys, conflicts and an operator's resolution. Attempts with clean refusals, lost responses, retries, the idempotency classes and the window, for effects and undos alike. The reissue of a failed effect, and of an unknown effect on an operator's decision. Undo with its wait, its order and its retries. Maintenance as a deletion. Crash and restart.

**What the TLA+ spec abstracts.**

- One statement is one step. A read followed by a write that depends on nothing else is one step where a change between the two has the same effect as a change after the write: the admission with its `attempting` row, the retry recheck with its `attempting` or `released` row, and the request with the row that records its answer. A crash between a request and its row is the "lost" outcome.
- The outbox is its newest state per effect with the attempt count. Insert-only history is not kept. `open` stands for no row and for a newest row `released`.
- The gate's one-handler rule (K5.6) is built into the steps. The spec does not model a second task that acts on a stale row.
- The window check and the request of a re-send are one step, which is H5 with its slack.
- The undo case is not a case of the spec. Its one effect is, and `undo_admissible` stands in for "the undo case exists and stands".
- The operator's decision to reissue `e` is one input key. It is set once, after `e` is `unknown`, and never taken back (H9).
- The clean refusals of the undos are bounded per config, as lost responses are. The refusals of the other effects are bounded by `max_attempts` alone.
- A deleted run keeps its index with a flag. No operator reads a deleted run: the seals range over kept runs.
- No clock: no settle window, timers, budgets or `first` policy. No pauses and checks. Each only removes admissions.
- Not modelled: loops and checkpoints, nested scopes, effects declared in a sealed scope, voiding, cancellation, retained children, approvals and tool calls (an answer is an input change), revisit handlers, a child's result read by its parent, more than one child, depth above one.

**Fairness.** Weak fairness of each loop: the Invoker's read and its record per case, the Settler per case, the gate per effect and per undo, and the restart. Input changes, window expiry, crashes, lost responses, operator resolutions, the operator's decision to reissue and maintenance are not fair. They stop at their bounds.

**Results.**

A scenario sets the two bodies. Every config runs the one spec with every rule on.

| Config | Scenario |
|---|---|
| `Tree` | P declares `f` when x is 0 and the child C when x is 1. C declares `e`, on the key of `f`, when z is 0. P stays open, C ends. It exercises conflict, withdrawal, undo, and a child dropped and declared again. |
| `Await` | C declares `e` and awaits its outcome. A failed `e` is reissued as `r`. An unknown `e` is reissued as `r` once an operator decides so. It exercises pending and failed runs, outcome keys, and both reissues. |
| `Order` | C declares `e` and `e2`, on two keys. Both cases stay open. It exercises the undo order. |
| `Step` | P has step S and declares `f`. P ends. It exercises the step seal, the case seal and acceptance. |
| `Pend` | P declares `f` and C together and awaits `f`. C declares `e2`. It exercises a child settled by a pending parent. |
| `Operator` | `Tree` where an operator may resolve the conflict and an undo may be refused until it fails. |
| `Reissue` | C declares `e`, awaits it and reissues it. P declares `f`, another version of the key, once x is 1. An operator may decide the reissue and may resolve the conflict. It exercises a key yielded to the reissue alone. |
| `Deep` | `Tree` with more input changes, runs and crashes. |
| `Stale` | `Tree` where an invocation may start for a case that is not due. |
| `Full` | Every feature at once: the step, `f` and `e` on one key, `e2`, the child, the await and the reissue. |

"All 37" is the 27 invariants and 4 action properties of section 5 (safety) and the 6 liveness properties, checked in one TLC run. "Safety 31" leaves the liveness properties out. The bounds are those of the configs of `formal/spec`: input changes over the named keys, runs per case, crashes, `max_attempts`, lost responses, clean refusals of undos, operator resolutions, operator decisions to reissue.

| Config | Input changes | Runs | Crashes | Attempts | Lost | Undo refusals | Resolutions | Reissue decisions | Properties | Result | States | Depth |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `Tree` | 2 over x, z | 3 | 1 | 2 | 1 | 1 | 0 | 0 | all 37 | holds | 352,609 | 42 |
| `Await` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 37 | holds | 747,957 | 41 |
| `Order` | 2 over x, z | 3 | 1 | 2 | 0 | 1 | 0 | 0 | all 37 | holds | 941,770 | 40 |
| `Step` | 3 over x, y | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 37 | holds | 326,071 | 27 |
| `Pend` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 37 | holds | 1,064,886 | 38 |
| `Operator` | 2 over x, z | 3 | 0 | 2 | 1 | 2 | 1 | 0 | all 37 | holds | 375,942 | 42 |
| `Reissue` | 1 over x | 3 | 1 | 2 | 1 | 1 | 1 | 1 | all 37 | holds | 248,837 | 36 |
| `Deep` | 3 over x, z | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 31 | holds | 3,964,935 | 48 |
| `Stale` | 2 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | safety 31 | holds | 1,962,694 | 40 |
| `Full` | 2 over x, y, z | 3 | 0 | 1 | 0 | 0 | 0 | 0 | safety 31 | holds | 261,492 | 38 |

The liveness properties are not checked on `Deep`, `Stale` and `Full`, as in `formal/spec`.

Mutations. Each switches one rule off (`Off`) on the scenario where it matters. Each must be violated.

| Config | Rule off | Scenario | Property violated | States when found |
|---|---|---|---|---|
| `Mut_A1` | a finished case shows only its sealed run | one case, 3 changes of x | `CaseSealOwns` | 344 |
| `Mut_A2` | only an accepted run is completed | `Tree` | `WithdrawalDecided` | 437 |
| `Mut_A2V` | acceptance is a stored row, not a view over `rollback` (DD18) | `Order` | `WithdrawalDecided` | 1,940 |
| `Mut_A4` | a finished case exists and is settled whatever its parent declares (DD16) | `Tree` | `SealedRunIsLive` | 655 |
| `Mut_B1` | the absent seal read stays live | one case with step S, 3 changes of y | `StepSealRespected` | 197 |
| `Mut_B2` | one Settler handler per case | the same | `StepSealRespected` | 588 |
| `Mut_C1` | the undo wait | `Tree` | `NoUndoWhileUndecided` | 4,461 |
| `Mut_C2` | the undo order reads the stored table | `Order` | `UndoNewestFirst` | 172,228 |
| `Mut_C3` | the undo wait covers the parents of a declarer (DD4) | `Order` | `NoUndoWhileUndecided` | 19,739 |
| `Mut_C3V` | the parents of a declarer are read from the stored table, not from kept runs (DD19) | `Order` | `NoUndoWhileUndecided` | 70,887 |
| `Mut_D1` | a conflict counts what every case wants | `Tree` | `NoContestedCommit` | 826 |
| `Mut_F1` | a failed effect yields its key to its reissue | `Await`, no input change | `EntitledIsAdmitted` | 92 |
| `Mut_F2` | the retry recheck | `Tree` | `NoStaleRetry` | 225 |
| `Mut_F3` | an uncertain `Idempotent` effect is sent again whatever its count | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 992 |
| `Mut_F6` | the durable `retryable` row | `Tree` | `UnknownIsHonest` | 116 |
| `Mut_F8` | an unknown effect yields its key to its reissue (DD13) | `Await`, no input change | `EntitledIsAdmitted` | 1,152 |
| `Mut_F9` | an effect that has been through the gate is never eligible again (DD6) | `Await`, no input change, one resolution | `GivenUpIsDead` | 124 |
| `Mut_F10` | a key is yielded to the reissue alone (DD13) | `Reissue` | `UnknownReissueIsChosen` | 17,030 |
| `Mut_M2` | maintenance keeps the run a scope acceptance names (DD21) | `Step` | `SealFinal` | 5,856 |
| `Mut_UR` | a `retryable` refusal of an undo is retried (DD15) | `Tree` | `RetryableIsRetried` | 4,467 |
| `Mut_UF2` | the retry recheck of an undo (DD15) | `Tree` | `NoStaleRetry` | 10,915 |
| `Mut_UF3` | an uncertain `Idempotent` undo is sent again whatever its count (DD15) | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 7,428 |
| `Mut_UF6` | the durable `retryable` row of an undo (DD15) | `Tree` | `UnknownIsHonest` | 10,948 |

With F6 off a clean refusal writes no row, so the handler that reads the outbox next sees an `attempting` row whose request it did not send, which is an uncertain attempt.

With F9 off and no resolution the failed effect is still kept out, by the conflict rule: it contends with its own reissue. The state test of DD6 is what keeps it out once an operator resolved the key in its favor.

A3, E1, F4, F5 and F7 have no mutation. A3 needs an effect declared in a sealed scope, which the spec does not have, and is proved in Lean. E1 is the Lean result on the recursion. F4 is excluded by the shape of the gate steps (K5.6), F5 by the absence of a reservation (DD7), and F7 by assumption H5.

Witnesses. `./wit.sh Tree W_Compensated ...` checks that a config reaches a behavior, and `./wit-all.sh` checks all of the following.

On `Tree`, TLC reaches a compensated effect, two compensated effects, a sealed child, an `unknown` and a `failed` effect, an effect retried after a `retryable` refusal, an effect released at its retry recheck, a deleted run, an undo that stops being offered before any request, a contended effect, an undo that waits, a held confirmed effect, an unsettled child, and `f` and `e` confirmed one after the other. For the undo as an effect it reaches, on `Tree`: an undo retried after a `retryable` refusal, one that then confirms, a retry released at its recheck, an undo that ends `failed`, one that ends `unknown`, and an uncertain undo that is sent again and confirms. On `Tree` it also reaches a finished child that its parent dropped by an accepted run, with its effect still confirmed. On `Await` it reaches a sealed child, a compensated effect, a `failed` and an `unknown` effect, a confirmed reissue of a failed effect, a confirmed reissue of an `unknown` effect, and an effect and its reissue that both wrote. On `Reissue` it reaches the last two, a contended effect and a resolution. On `Step` it reaches a sealed step, a step sealed for a run that is rolled back and has no acceptance of its body, a sealed case, a deleted run and an effect released at its retry recheck. On `Operator` it reaches a resolution and a failed undo. On `Order` it reaches two compensated effects, an undo that waits, an `unknown` undo, a retry of an undo released at its recheck and a deleted run. On `Pend` it reaches an unsettled child, a sealed child and a compensated effect. So the properties are not vacuous over those behaviors.

Files: `Model.tla` is the spec. `mk.sh` writes the `.cfg` files, one entry per config. `check.sh` runs TLC on the named configs, or on all, and prints one line each. `wit.sh` checks witnesses of one config and `wit-all.sh` all of them. `mine.sh` lists the TLC runs of this directory. Run:

```
cd formal/simplify/state && ./mk.sh && ./check.sh
./check.sh Tree Mut_A2
```

A `Mut_` config reports `VIOLATED`, which is the wanted result.

### Lean: `Model.lean`

Lean 4.31.0, core only. `./lean-check.sh` compiles the five record files of `formal/lean` to `.build/` here and checks `Model.lean` against them. No `sorry`. Axioms: `propext`, `Quot.sound` and `Classical.choice`, the three of Lean core, and no other.

| Theorem | Statement |
|---|---|
| `sealed_is_accepted` | The sealed run of a case is a recorded run that is done, accepted and asked to end the case. |
| `sealed_owning`, `sealed_owns` | A finished case's owning run is its sealed run, and it owns what that run names. |
| `sealed_effect_not_orphan` | No effect of a sealed run is an orphan. |
| `finished_exists` | A finished case exists whatever its parent declares or records (DD16). |
| `sealedRun_record`, `late_record_invisible` | Recording a run changes no case seal, and recording a run for a finished case changes nothing the engine reads. |
| `unaccepted_orphans_nothing` | No effect becomes an orphan when any case records a run without acceptance. |
| `orphan_only_if_decided` | An orphan a visible run names was omitted by a newer done and accepted run and every run after. |
| `wanted_has_standing_owner`, `held_never_wanted` | The gate's ownership conjuncts need a settled case whose latest run names the effect, did not fail and is not rolled back. |
| `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `no_undo_while_asker_undecided`, `decided_latest` | The undo wait, for declarers, parents and any depth, over the one table `declared`. |
| `undo_newest_first`, `undo_one_at_a_time` | The undo order over the effect rows of `declared`. |
| `maintenance_invisible`, `maintenance_finished_invisible` | Deleting the runs older than a completed run changes `owned`, `cases`, `settled`, `orphaned` and `decided` not at all, and leaves an unfinished case unfinished. Deleting runs of a finished case other than its sealed run changes nothing the engine reads. |
| `wants_latest`, `wants_held`, `uncontested_safe` | The conflict rule of DD5. |
| `compensated_iff`, `no_undo_not_compensated`, `compensated_frees_key` | `compensated` is the undo's `confirmed` row: an effect with no undo is never compensated, and a compensated effect holds its key against nothing (DD20). |
| `final_never_eligible`, `eligible_key_free` | The key as a lock. An effect past the gate is never offered again. |
| `gave_up_blocks`, `gave_up_keeps_key`, `not_reissue_blocked`, `reissue_eligible` | The reissue rule of DD13. A `failed` or an `unknown` effect keeps its key against every effect but its validly declared reissue, and that reissue is offered. |
| `retry_needs_admissible`, `stale_retry_released`, `undo_retry_waits`, `undo_retry_newest_first` | The retry recheck, and what it gives an undo (DD15): no retry of an undo while an asker is undecided or out of the undo order. |
| `seal_is_final` | The seal of a scope is its first acceptance, and no later row changes it. |
| `cases_converges` | Restated from `Recursion.lean`. The derived seal and `compensated` read stored rows only, so they add no edge to the recursion of `cases`. |

## 11. What the model does not guarantee

- **The residue after a read.** An admission, an undo and an acceptance each stand on a read of the views. A change committed after that read does not stop the write that follows. An undo admitted before a case owns its target again runs to its end.
- **First through the gate.** A version that does not exist yet cannot contend. Of two versions declared at different times, the first to be admitted takes the key.
- **Liveness under hold.** A case that stays pending, failed or rolled back keeps what it holds, keeps a contended key contended, and keeps the undos of what it asked for waiting. This includes a case that waits on an approval unrelated to the effect, and a parent of a child that was dropped. L5 and L6 state exactly what is admitted and undone.
- **One write per key after the reissue of an `unknown` effect.** The effect and its reissue may both have written. The operator who decides the reissue accepts that (H9, DD13).
- **An undo that ends `failed` or `unknown`.** Its target stays `confirmed` and keeps its key. An `unknown` undo may have written, so the target may be undone at its system while the outbox says `confirmed`. An operator decides from `stuck_compensations`.
- **An uncertain undo is sent again.** An `Idempotent` undo whose attempt is uncertain is sent again inside its window even when a case owns its target again. It may have run, so the gate finishes it (K5.4).
- **`NotIdempotent` at least once.** A crash between the `attempting` row and the request cannot be told from one after it. The effect ends `unknown`.
- **Atomic effects.** The effects of one run do not commit together.
- **Several runtimes.** Every property assumes H2. Neither table of this model is an ownership protocol for a second runtime (DD7).

## 12. Relation to `formal/MODEL.md`

The two models have the same assumptions, rules K1 to K8, properties and bounds. They differ in what is stored.

| Item of `formal/MODEL.md` | Here | Why |
|---|---|---|
| Case seal row | A view | It is the acceptance of a run that asked to end its case (DD1). |
| Output in a seal row | A view | It is the output the accepted run recorded (DD21). Maintenance keeps that run (`Mut_M2`). |
| Scope seal row | A row of `accepted` with the scope | Stored, because a step is sealed for a run whose body is not accepted (DD12, witness `W_StepSealedUnaccepted`). |
| `accepted_runs` | The rows of `accepted` with scope `''` | Stored (DD18, `Mut_A2`, `Mut_A2V`). |
| `effect_declarers`, `case_declarers` | The two kinds of row of `declared` | Stored (DD19, `Mut_C2`, `Mut_C3`, `Mut_C3V`). |
| Outbox `admitted` | Absent | No reservation (DD7). |
| Outbox `compensated` | A view | It is the undo's `confirmed` row (DD20). |
| Outbox `retryable` | The same | Stored (`Mut_F6`, `Mut_UF6`). A `released` row cannot stand in for it: the attempt count restarts at a release (DD10). |
| Outbox `released` | A row, and the state `open` | No rule tells it from the absence of rows. |

Statements of section 5 whose wording differs, and why each is not weaker:

| # | Wording here | Argument |
|---|---|---|
| S1 | The run and the output of a seal never change, and a sealed scope has exactly one acceptance. | Adds uniqueness and the retention of the run. |
| S7 | The same. | It is O1 for the sealed run, since the seal is an acceptance. Checked on its own all the same. |
| O4, O5, G11, G13, U1 | "Is admitted or passes a retry recheck" for "passes its recheck or a retry recheck". | The property constrains each `attempting` row that starts a request by the runtime's choice. Those rows are the first row of an admission and the row of a retry in both models. |
| G1, G4, L4 | The states named leave out `admitted`. | No such state exists. Every state in which a request can be sent or a write can have happened is still named. |
| G5 to G7, L5 | Stated over `state(e)`. | `state(e)` is `compensated` exactly when the stored row of `formal/MODEL.md` would be: both follow the undo's `confirmed` row, there in the same transaction, here by definition. |
| U2 | An undo leaves `open` only for a target whose row is `confirmed`, and a compensated effect has a `confirmed` row and an undo that wrote. | "Compensated exactly when the undo is confirmed" is the definition. The clause for a released undo follows from the clause at its admission and G7. |
| M1 | The relations compared include `finished`, the sealed run and the scope seals. | Adds relations. |
| L1 | `Stable` has no case-seal conjunct. | A case that could be sealed is acceptable, which `Stable` excludes. |

One Settler behavior of `formal/MODEL.md` does not exist here: a run that asked to end its case, is accepted, and is sealed by a later write or never. Here the acceptance finishes the case. Every behavior of the environment, the operator and the targets exists in both.
