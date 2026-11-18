# The mz-agents execution model, with one commitment fact

This is a definition of the execution model the engine is built to. It has the rules, the assumptions and the properties of `formal/MODEL.md`, and one stored commitment fact: the acceptance of a run. The case seal, ownership, `decided` and staleness are functions of it. Three artifacts check it, all in this directory:

- `Model.tla`: the dynamic rules, checked by TLC, safety and liveness together.
- `Model.lean`: the static rules, proved for every state.
- This file: the definition, the design decisions and the refinement map.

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
| **Runs** | `runs[c]` is the sequence of recorded runs of case `c`, in version order. A run has a status (`done`, `pending`, `failed`), its output, a flag `ends` (it asked to end the case), its reads with the values seen, and its declarations: effects, children, scopes that ended, requests. |
| **Reads** | One row per key read, with the value at `read_at` and the scope it was made in. |
| **Acceptance** | `accepted` is a set of runs. It is the one commitment fact of a case. The Settler writes it, and nothing deletes it before the case is archived. |
| **Scope seals** | `seal[c, S]` for a step or iteration `S` is absent or `sealed(run, output)`. No seal row exists for a case. |
| **Declarer tables** | `effect_declarers`: (effect, case) for every effect a recorded run of the case declared. `case_declarers`: (parent, child) for every child a recorded run declared. Both are written when a run is recorded and deleted only when the case is archived. |
| **Outbox** | `state[e]` for each effect: `none`, `admitted`, `released`, `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated`. `attempts[e]` counts the `attempting` rows since the last `released` row. The idempotency window of `e` opens at the first of those rows. An undo is an effect and has the same rows. |
| **Resolutions** | `resolution[key]` is the effect an operator chose for a contested key. |
| **Requests** | A tool call (a model is asked from a tool body) or an approval is a read of a `result:` key plus a ledger row. An answer is a write to that key. |
| **Time** | The logical clock of Materialize. No rule compares it with a process clock. |
| **Runtime memory** | The snapshot of an invocation in flight. The verdict of a Settler recheck. For each effect, whether this process wrote its newest `attempting` row and has not yet sent the request. A crash erases all three. |

## 3. Derived relations

Each is a function of the state at one timestamp. `Model.lean` defines them over the record files of `formal/lean`, and `Model.tla` as operators.

| Relation | Definition |
|---|---|
| `base(c)` | The newest accepted run of `c`. Absent while no run of `c` is accepted. |
| `finished(c)` | `base(c)` asked to end the case. That run is the *sealed run* of `c`, its acceptance is the *case seal*, and its output is the output of the case. |
| `latest(c)` | For a finished case: `base(c)`. Otherwise the newest recorded run. |
| `owning(c)` | The runs from `base(c)` to `latest(c)`. Without a base: every run up to `latest(c)`. |
| `live_reads(c)` | The reads of `latest(c)` of an unfinished case, except those made in a sealed scope. One exception to the exception: the read of a scope's own `sealed:` key, recorded absent, by a run the seal does not name, stays live. |
| `rolled_back(c)` | Some live read of `c` differs from `current`. |
| `cases` | A root, a finished case, or a child that an owning run of a case in `cases` declares. A finished case is in `cases` whatever its parent declares. Derived undo and handler cases are roots. |
| `owned(c)` | For `c` in `cases`: the effects and children the runs of `owning(c)` declare, in the body or in a sealed scope the run reaches. |
| `settled(c)` | A root, a finished case, or a child that `latest(p)` declares for a parent `p` that stands. |
| `stands(c)` | `c` is settled, and `latest(c)` is neither failed nor rolled back. |
| `decided(c)` | `c` stands, and `latest(c)` is `base(c)`. |
| `valid(e)` | `latest(c)` names `e` for some `c` that stands. |
| `wants(c, k)` | The effects of key `k` that `latest(c)` names. When it names none: the effects of key `k` in `owned(c)`. |
| `contended(e)` | Some case in `cases` wants another effect of `e`'s key whose state is `none` or `released`. |
| `conflict(e)` | The key has a resolution that is not `e`, or it has none and `e` is contended. |
| `yields(f, e)` | `state[f]` is `failed` or `unknown`, `e` is declared as the reissue of `f`, and `valid(e)`. |
| `blocks(f, e)` | `f` is another effect of the key of `e`, `state[f]` is not `none`, `released` or `compensated`, and not `yields(f, e)`. |
| `admissible(e)` | `state[e]` is not final and not `compensated`, `valid(e)`, not `conflict(e)`, and no pause, check, budget or settle window blocks it. For an undo, `undo_admissible` of its target stands in for `valid` and `conflict`. |
| `eligible(e)` | `admissible(e)`, `state[e]` is `none` or `released`, and no effect blocks `e`. |
| `orphaned(e)` | `state[e]` is `admitted`, `attempting`, `retryable` or `confirmed`, `e` compensates nothing, and no case in `cases` owns it. |
| `related(a, b)` | `effect_declarers` has one case for both. |
| `undo_case(e)` | `e` is an orphan, confirmed, with a declared undo, and no related orphan with an undo is in flight or was confirmed later. |
| `askers(e)` | The cases with a row in `effect_declarers` for `e`, and every case with a `case_declarers` row for an asker. |
| `undo_admissible(e)` | `undo_case(e)`, and every asker of `e` that is in `cases` is decided. |
| `due(c)` | `c` is in `cases`, unfinished, and has no run or is rolled back. |
| `acceptable(c)` | `c` stands, is not decided, and `latest(c)` is done. |
| `sealable(c, S)` | `c` is settled and unfinished, `S` is not sealed, `latest(c)` ended `S`, and every read made in `S` or under it is current. |
| `stale(r)` | `r` is a recorded run of `c` that is not in `owning(c)`. |

**The levels of commitment.** A case is at one of four nested levels, and each is one conjunct on the level before:

| Level | Adds | Gates |
|---|---|---|
| exists (`cases`) | An owning run of a parent that exists declares it. | Ownership: what the case holds is not an orphan. |
| `settled` | The latest run of a parent that stands declares it. | A scope seal. |
| `stands` | Its own latest run is neither failed nor rolled back. | An admission, a request shown to a person, an acceptance. |
| `decided` | Its own latest run is its base. | An undo of what the case asked for. Withdrawal: only a base bounds `owning`. |

A finished case is at every level: it is a root of `cases` and of `settled`, its latest run is its base, and its reads are not live.

A declaration is *held* when it is owned and its case does not want it through a latest run that stands.

## 4. Rules

The eight rules of the paper, restated. Each names the fixes it folds in.

**K1 Record.** An invocation opens one read transaction, takes `read_at`, and reads every key the body needs at `read_at`. It records the run in a later write transaction: the run, its reads with the values seen, its declarations, and one row of `effect_declarers` or `case_declarers` per effect or child declared (C2). The write reads nothing and is never refused. A run recorded after one of its values changed is recorded rolled back. A run recorded after its case sealed is recorded and never read (A1).

**K2 Validate.** A run is valid while every live read of its case matches `current`. Validation never stops for an unfinished case. The engine re-runs a case in `due`. A run that executed a scope afresh is rolled back once another run's execution of that scope is sealed (B1), and its re-run reads the seal. This holds even when the two executions agree on the output, which costs one re-run.

**K3 Own.** A case owns what the runs of `owning(c)` declare. The base withdraws what it and every later run omit. A run that is not accepted withdraws nothing: a pending run, a failed run, and a done run that no recheck has accepted (A2). A finished case owns exactly what its sealed run declared, whatever was recorded after the seal (A1): its latest run is its base, so `owning` is that one run. A parent that drops a finished child withdraws nothing of it: the child exists, is settled and keeps the effects of its sealed run.

**K4 Hold.** Nothing commits for a case that does not stand. A commit is an admission, a request shown to a person, a scope seal, an acceptance, or the admission of an undo. Each commit is taken at a recheck that reads `stands`, in a transaction strictly after the run was recorded. An undo also waits until every case that asked for its target, itself or through a child, and still exists, is decided (C1). The wait holds while such a case is pending on anything, an approval that has nothing to do with the target included. An effect declared in a sealed scope commits under the same rule as one declared in the body (A3).

**K5 Gate.** An effect commits once under its key.

1. *Reserve.* The handler of a key writes `admitted` for an eligible effect. The row takes the key.
2. *Recheck.* In a strictly later transaction the handler reads `admissible(e)` and that no other effect holds the key. If both hold it writes the first `attempting` row, else `released`.
3. *Attempt.* The request is sent after its `attempting` row. `ok` writes `confirmed` with the result. `permanent` writes `failed`. `retryable` with an attempt left writes `retryable` (F6), else `failed`. After an uncertain attempt of the effect, a `retryable` refusal with an attempt left leaves it uncertain (step 5), and any other refusal ends it `unknown`, not `failed`.
4. *Retry.* Before a retry from `retryable` the handler reads `admissible(e)`. If it does not hold, it writes `released` (F2). `attempts` restarts after a release (F2).
5. *Uncertain attempt.* An `attempting` effect whose request this process did not send, or whose response was lost, is uncertain. An `Idempotent` effect inside its window is sent again with the same key, whatever its attempt count (F3). The window check uses `ttl` minus the request timeout (F7). Any other uncertain effect is written `unknown`.
6. *Lock.* A final state keeps the key. `compensated` frees it. A `failed` or an `unknown` effect yields it to its reissue, and to no other effect, while a valid run declares that reissue (F1). The reissue of an `unknown` effect is an operator's choice (H9), and the two effects may both have written. An effect that has been through the gate is never eligible again, so an effect that yielded its key is never sent again.
7. *One handler.* One handler works on a key at a time, and every step reads the outbox state it acts on while it holds the key's in-process lock (F4, F5). Recovery and the sweep are the same steps, started from whatever the outbox says.

**K6 Compensate.** A committed effect that no case owns is an orphan. An orphan with a declared undo gets an undo case while `undo_case` holds. The undo is an effect on a key of its own, and every step of K5 applies to it: reserve, recheck, the attempt count, the durable `retryable` row, the retry recheck, the window and the uncertain re-send. Its `admissible` is `undo_admissible`, at the recheck and at every retry recheck, so a retry of an undo whose target a case owns again, or whose askers are no longer decided, is released. A released undo is reserved again once `undo_admissible` holds again. When the undo confirms, the same transaction writes `compensated` for its target. An undo that ends `failed` or `unknown` leaves its target confirmed with its key, and nothing starts it again. Orphans one case declared are undone newest confirmed first, and the order reads `effect_declarers`, which maintenance does not delete (C2).

**K7 Settle.** One Settler handler per case (B2) takes one of two jobs, each a recheck followed by a write.

- *Accept.* Recheck `acceptable(c)` for the latest run, then write its acceptance row. The run is the base of the case from that write on. When the run asked to end the case, the row is the case seal: the case is finished, with that run's output, for good.
- *Scope seal.* Recheck `sealable(c, S)`, then write `sealed` with the run and the scope's output.

The recheck is in a transaction strictly after the one that recorded the run. The verdict is held in memory and dies with the process. No `reserved` row exists. No run of a finished case is acceptable, so a case seal is the last acceptance of its case.

**K8 Time.** Every stamp a view compares comes from the logical clock, and stamp order is commit order for the rows of one case, one scope and one effect (assumption H6).

**Maintenance.** Maintenance deletes stale runs with their reads and declarations: the runs older than the base, and the runs recorded after a case seal. It deletes no row of the declarer tables, `accepted`, the outbox or the seals of an unarchived case.

**Recovery.** A restart runs the loops. Nothing else is needed: an invocation in flight recorded nothing, a Settler verdict in memory wrote nothing, and every outbox state names its next step. `admitted` goes to the recheck with its reservation intact. `retryable` goes to the retry recheck. `attempting` is uncertain and follows K5.5.

## 5. Properties

S is safety, L is liveness. "TLC" names the property in `Model.tla`. "Lean" names the theorem in `Model.lean` or the record file it restates.

### Seals

| # | Kind | Property | Checked |
|---|---|---|---|
| S1 | S | **SealFinal.** A seal, once written, never changes. For a case: once finished, it stays finished with the same sealed run and output. | TLC `SealFinal`. Lean `seal_is_final`, `record_sealed` |
| S2 | S | **CaseSealOwns.** The owning run of a finished case is its sealed run and no other. | TLC. Lean `sealed_owning` |
| S3 | S | **SealedEffectsKept.** No effect of a sealed run is an orphan, whatever the parent of the finished case declares. | TLC. Lean `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` |
| S4 | S | **SealedRunIsLive.** A finished case stands, and the effects that may commit for it are exactly those of its sealed run. | TLC. Lean `finished_decided` |
| S5 | S | **NoLateOwner.** A run recorded after a seal it does not agree with never stands. | TLC |
| S6 | S | **StepSealRespected.** The run that stands for a case computed with the sealed output of each of its sealed steps. | TLC |
| S7 | S | **SealedWasValid.** A case seal names a run that was, at some instant after its record, the latest run, done, current, and of a settled case. | TLC |

### Ownership and hold

| # | Kind | Property | Checked |
|---|---|---|---|
| O1 | S | **AcceptedWasValid.** The same as S7 for every accepted run. S7 is the case of O1 for a run that asked to end. | TLC |
| O2 | S | **WithdrawalDecided.** If an effect is an orphan and a case that exists declared it, a run of that case that was valid omits it, and so does every later run. | TLC. Lean `orphan_only_if_decided`, `unaccepted_orphans_nothing` |
| O3 | S | **ChildDropDecided.** A child that was declared and no longer exists was dropped by a run of its parent that was valid, and by every later run. | TLC |
| O4 | S | **NoHeldCommit.** An effect passes its recheck or a retry recheck only if the newest run of a settled case names it, is current and did not fail. | TLC. Lean `wanted_has_standing_owner`, `held_never_wanted` |
| O5 | S | **NoUndoWhileUndecided.** An undo passes its recheck or a retry recheck only if every case that asked for its target, itself or through a child, and still exists is decided. | TLC. Lean `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `undo_retry_waits` |

### Gate

Every gate property is stated for effects and undos alike. An `unknown` effect is *replaced* once its reissue has left `none` and `released`.

| # | Kind | Property | Checked |
|---|---|---|---|
| G1 | S | **AppliedIsRecorded.** A write happened at a target only for an effect the outbox records as attempted. | TLC |
| G2 | S | **NonIdemAppliedOnce.** The write of a `NotIdempotent` effect happens at most once. | TLC |
| G3 | S | **IdemAppliedOnce.** The write of an `Idempotent` effect happens at most once, under H5. | TLC |
| G4 | S | **KeyExclusive.** At most one effect of a key is `admitted`, `attempting`, `retryable`, `confirmed` or `unknown`, not counting a replaced effect. | TLC. Lean `eligible_key_free` |
| G5 | S | **OneWritePerKey.** Of the effects of one key, at most one is written and not compensated, not counting a replaced effect. | TLC |
| G6 | S | **OutcomeTruth.** A `confirmed` or `compensated` effect was written. A `failed` effect was not. | TLC |
| G7 | S | **FinalIsStable.** `failed`, `unknown` and `compensated` never change. `confirmed` changes only to `compensated`. | TLC. Lean `final_never_eligible` |
| G8 | S | **UnknownIsHonest.** An effect is `unknown` only after an attempt whose outcome the runtime did not see as clean. | TLC |
| G9 | S | **IdemFinalWasSent.** An `Idempotent` effect is final only after a request for it was sent, or its window closed. | TLC |
| G10 | S | **NoStaleRetry, NoStaleResume.** No request is sent for an effect that the runtime knows did not run and that is no longer admissible. For an undo: no retry is sent after its target is owned again or an asker stopped being decided. | TLC. Lean `retry_needs_admissible`, `undo_retry_waits` |
| G11 | S | **NoContestedCommit.** An effect passes its recheck or a retry recheck only if no case that exists wants another version of its key that has not been through the gate, or an operator chose it. | TLC. Lean `uncontested_safe`, `wants_latest` |
| G12 | S | **GivenUpIsDead.** A `failed` or an `unknown` effect is never eligible, reserved or sent again, whether or not it yielded its key to a reissue. | TLC. Lean `final_never_eligible` |
| G13 | S | **UnknownReissueIsChosen.** A request starts for an effect while another effect of its key is `unknown` only if it is the reissue of that effect and an operator chose the reissue. | TLC. Lean `not_reissue_blocked`, `gave_up_keeps_key` |
| G14 | S | **RetryableIsRetried.** A clean `retryable` refusal with an attempt left never ends an effect or an undo `failed`. | TLC |

### Compensation and maintenance

| # | Kind | Property | Checked |
|---|---|---|---|
| U1 | S | **UndoNewestFirst.** An undo passes its recheck or a retry recheck only if no orphan that one case declared with its target is in flight or was confirmed later. | TLC. Lean `undo_newest_first`, `undo_one_at_a_time`, `undo_retry_newest_first` |
| U2 | S | **UndoOnlyConfirmed.** Only a confirmed effect is undone. Its target is compensated exactly when the undo is confirmed, and the undo writes at most once (G2, G3). | TLC |
| M1 | S | **MaintenanceInvisible.** Deleting a stale run changes no derived relation. | TLC. Lean `maintenance_invisible`, `Undo.maintenance_keeps_cases` |
| R1 | S | **Convergence of `cases`.** Under H7 the recursion has one fixpoint, reached in a number of rounds bounded by the nesting depth. | Lean `cases_converges` |

Recovery has no property of its own: every property above is checked with crashes at every step.

### Structure

Two more properties state what the definitions of section 3 rely on.

| # | Kind | Property | Checked |
|---|---|---|---|
| X1 | S | **LevelsNest.** A decided case stands, a case that stands is settled, and a settled case exists. | TLC. Lean `levels_nest`, `decided_iff` |
| X2 | S | **BaseAdvances.** The base of a case only moves to a newer run. | TLC |

### Liveness

All under H8. TLC checks each as "eventually always", after the bounded environment has gone quiet.

| # | Kind | Property | Checked |
|---|---|---|---|
| L1 | L | **Converges.** Every loop runs out of work: no invocation, recheck, reservation, attempt or undo stays offered or in flight. | TLC |
| L2 | L | **Reactive.** The newest run of every unfinished case that exists becomes current. | TLC |
| L3 | L | **DoneIsDecided.** A done, current run of a settled case is accepted, and its case is sealed if it asked to end. A run that executed a step afresh and agrees with the seal another run's execution got is re-run once first (K2), so the property is stated for a case that has a run left under the model's bound. | TLC |
| L4 | L | **Settles.** No effect and no undo stays `admitted`, `attempting` or `retryable`. | TLC |
| L5 | L | **EntitledIsAdmitted.** An effect that is valid, uncontested, and whose key is free or held only by the `failed` or `unknown` effect it reissues, is admitted. | TLC. Lean `reissue_eligible` |
| L6 | L | **OrphanIsUndone.** An orphan with an undo whose askers are decided is compensated, unless its undo ended `failed` or `unknown`. | TLC |

## 6. Design decisions

Each is a place where fixes from separate models overlap, conflict, or leave a choice.

**DD1. One commitment fact: the acceptance of a run. The case seal is the acceptance of a run that asked to end (A1 with A2).** A case seal and an acceptance have one shape: the Settler rechecks that the case stands and that its latest run is done, then writes a row that names the run. They differ in one bit, and the run carries it: whether it asked to end the case. So the model stores acceptances only, and `finished` is a view: the base asked to end. Three things follow without a rule of their own. The seal accepts its run, because it is the acceptance. An accepted run that asked to end is never left unsealed, so no state exists where a case has decided to end and is still open. A case seal is final, because no run of a finished case is acceptable.

Under A2 alone a run recorded after the seal is a newer, unaccepted run. It withdraws nothing, but it becomes the latest run, so every declaration of the sealed run turns held and nothing of the finished case commits. Under A1 alone a done run of an unfinished case still withdraws when it is recorded invalid. Both are needed, and they meet in `latest`: the latest run of a finished case is its base. `owning`, `stale` and every reader of "the latest run" then need no arm for a finished case.

**DD2. `settled` does not read acceptance. Acceptance reads `settled`.** A child is settled when the latest run of its standing parent declares it. That run may be pending: a parent that awaits its child must settle it, or neither ever finishes. So settled cannot require an accepted parent run. Acceptance needs a case that stands, which needs a settled case, which keeps the Lean result that an unsettled child withdraws nothing. The levels nest (X1), so the dependency runs one way and adds no cycle to the views.

**DD3. Two gates over one chain.** `stands(c)` gates admissions, approvals and acceptance. `decided(c)`, which is `stands(c)` with the latest run accepted, gates undo. The base, the newest run that was accepted, bounds withdrawal. A pending run may commit effects, because awaiting an outcome is how a body waits (`Mut_L1`). It may not withdraw. A done run withdraws once accepted. An undo needs the case's *current* latest run to be accepted and valid, so an accepted withdrawal whose inputs have since changed waits for the re-run (`Mut_L3`).

`decided` is the bar for an undo, and `stands` is not (`Mut_L2`). A case that withdrew an effect and then waits on an approval that has nothing to do with that effect keeps the undo waiting until its run completes. The reason: an undo cannot be taken back, and a pending run is one the case has not committed to. This is the reading of the paper's 6.2 ("pending, failed or invalid"). The cost is the liveness under hold of section 11.

No third predicate exists. "Completed", the level that bounds ownership, is "accepted": the Settler accepts only a done run (O1). The level a seal needs is the level an acceptance needs.

**DD4. The undo wait covers parents (extends C1).** The proposal held an undo while a live declarer of its target was unsettled or rolled back. A child that an accepted parent run dropped is no longer live, so the proposal let the undo run while that parent was re-deciding. The wait now covers `askers(e)`: the declarers and, through the stored table `case_declarers`, every case that declared one of them. The closure reads stored tables only, so it is positive recursion. The wait is a conjunct of the gate and adds no edge to the recursion of `cases`.

The wait covers parents, and `case_declarers` stays. The reason: a parent that is re-deciding may declare the dropped child again, and the child then owns the effect again. An undo sent in between undoes work the tree still wants (`Mut_C3`). The cost is liveness: while a parent is pending or rolled back, no effect that a child it dropped committed is undone.

**DD5. A conflict counts what each case wants, not everything it owns (D1 with K3, A2 and F1).** Counting every owned declaration, as proposed, deadlocks a case against itself. A pending run that changes a version of an effect it awaits holds the old version, since only an accepted run withdraws, and a pending run is never accepted. The old and the new version then contend forever. The same happens to a reissue, whose run declares the failed effect and its reissue together. The rule: a case contends with what its latest run names for the key, and only when that run names nothing for the key, with what it holds. A version contends only while its state is `none` or `released`. Once a version is through the gate, the key's lock decides. The property the Lean file proves for the proposal still holds: admission does not depend on the validity of another case's runs.

**DD6. An effect that has been through the gate is never eligible again (needed by F1).** Today a final effect is kept out of `eligible` by its own claim. F1 removes the claim of a failed effect while its reissue is declared, and the run that declares the reissue also declares the failed effect. Without an explicit state test the failed effect is offered again. `eligible` therefore requires `state[e]` to be `none` or `released`.

**DD7. No reservation and no row for a case seal.** With one runtime and one Settler handler per case, a `reserved` row excludes nobody. It creates the one stuck state a seal can have: a handler that fails after writing it leaves the case out of the seal queue until a restart. The model has no `reserved` row, no `sealed` row for a case and no seal recovery. The recheck must still be strictly later than the run's record, which any read after the record is. A design with several runtimes needs an ownership protocol for seals. The Sealer model shows that the `reserved` row is not one, so keeping it buys nothing toward that design, which is out of scope (H2).

**DD8. The gate handler is a state machine over the outbox (F4 with F5).** Both bugs come from a second code path, recovery and the sweep, that acts on a row it read earlier. The model has one path. Each step reads the state it acts on under the key's in-process lock, and recovery is the handler started at whatever state the outbox holds. A reservation found at a restart is rechecked, never released and reserved again, so the key is never free in between. With one runtime the owner token carries no rule.

**DD9. The attempt count bounds clean retries. The window bounds uncertain re-sends (F3 with F6).** A clean refusal is durable as `retryable` and counts toward `max_attempts`. An uncertain `Idempotent` attempt is sent again inside its window whatever the count, because the alternative is `unknown` for an effect that was never sent. A refusal after an uncertain attempt uses the count, and ends `unknown`, not `failed`.

**DD10. The window and the count restart at a release.** A release after an attempt happens only when every attempt since the last release was refused cleanly, so the target has seen no write. Counting and timing from the first `attempting` row since the last release is therefore safe, and without it a released and re-admitted effect reads its old rows as a crashed attempt.

**DD11. Acceptance is a job of the Settler.** It has the same shape as a scope seal, a recheck and a write. Running both in the per-case handler gives B2: an acceptance and a scope seal of one case never overlap.

**DD12. A scope seal requires a settled case.** K4 lists a scope seal as a commit. `sealable` checks the scope's reads and `settled`. It does not require that the case stands, since a step is fixed by its own reads: a run that failed or was rolled back outside the step keeps the work of the step.

**DD13. An `unknown` effect may be reissued by an operator's choice, and a key is yielded to the reissue alone (extends F1).** An `unknown` effect may have written. It keeps its key so that nothing writes in its place unless a person decides so. `reissue=` carries that decision: the body declares the reissue only after it reads the operator's choice (H9), and the gate then treats the `unknown` effect as F1 treats a `failed` one. The original effect stays `unknown`. It is never eligible, reserved or sent again (G12), which DD6 already requires. The effect and its reissue may both have written, so G4 and G5 leave a replaced effect out. That is the cost the operator accepts.

F1 as proposed left the effect out of `key_holders` for every reader. For an `unknown` effect that is unsafe: while the reissue is declared, another version of the key, declared by another case and chosen by a conflict resolution or by `on_conflict="first"`, takes the key of an effect that may have written, and no operator chose that (`Mut_F10`). So `blocks(f, e)` reads who asks, and a key is yielded to the reissue alone. The rule is the same for a `failed` effect, where it costs nothing: a `failed` effect locks its key against other versions whether or not a reissue is declared.

**DD14. `on_conflict="first"` is proved in Lean and not checked by TLC.** The policy orders `wants` by `ready_at`. The Lean result `Conflict.fixed_first_safe` carries over to the pool of DD5. The TLA+ spec has no clock, so no config exercises the policy. The gap is accepted: the policy is a static rule over one state, which is what the Lean file covers.

**DD15. An undo is an effect, with every rule of the gate.** A clean `retryable` refusal of an undo is retried under the attempt count and is durable as a `retryable` row (F6). An uncertain `Idempotent` undo is sent again inside its window (F3). Each retry rechecks `undo_admissible` (F2). The reasons: an undo with one attempt leaves a committed effect that nobody owns in place after one transient refusal (`Mut_UR`). A retry without the recheck is sent after a case owns the target again, or while an asker re-decides, which K4 forbids (`Mut_UF2`). A refusal kept only in memory is read as a crashed attempt after a restart (`Mut_UF6`). One path for effects and undos also makes the recovery of an undo the recovery of an effect (DD8). An undo that ends `failed` or `unknown` is not started again: its target keeps its key and an operator sees it in `stuck_compensations`.

**DD16. A finished child keeps its effects when its parent drops it.** The case seal is permanent, and its run is the one whose output the case reported as final. A finished case is therefore a root of `cases`: it exists, is settled, and owns the effects of its sealed run, whatever its parent declares afterwards (S3, S4). A parent's withdrawal reaches an unfinished child and nothing of a finished one. Without the rule a re-run of the parent undoes the committed work of a case whose result other cases may have read (`Mut_A4`).

**DD17. The Invoker does not read `due` in its read transaction.** Safety does not need the read (config `Stale`): a run recorded for a case that is not due is recorded rolled back, or is never read. The read would save such runs and would add one view to the read transaction of every invocation. K1 keeps the smaller transaction.

## 7. Open questions

None.

## 8. The counterexamples of the record models

Each is unreachable in `Model.tla`. The mutation configs switch one rule off and show the property fail. "Source" names the record models under `formal/tla/` and `formal/lean/` and the findings of `docs/reviews/2026-11-11-paper/`.

| Counterexample | Source | Property | Rule that excludes it |
|---|---|---|---|
| A run recorded after the case seal owns the case | Sealer C1, C2. safety.md 1 | S2, S3, S4, S5 | K1, K3: the latest run of a finished case is its base (A1) |
| The late run suspends and withholds the sealed run's effects | Sealer `Pending_asis` | S4 | K3: the same (A1) |
| A run that executed S afresh stands against the seal of S | Sealer C3 | S6, S5 | K2: the absent seal read stays live (B1) |
| A case seal and a step seal cross between recheck and write | Sealer C4 | S6 | K7: one handler per case (B2) |
| Two differing `sealed` rows | Sealer C5 | S1 | H2: one runtime. Out of scope with two. For a case: K7, no run of a finished case is acceptable |
| A done run recorded invalid withdraws | Lean `sql_invalid_done_run_withdraws`. safety.md 2 | O2 | K3: only the base bounds `owning`, and a record accepts nothing (A2) |
| A rolled back parent run drops a child | Lean `sql_invalid_parent_run_drops_child` | O3 | K3 (A2) |
| A run never valid withdraws once superseded | Lean `views_only_fix_forgets` | O2 | K3: acceptance is a row, not a view (A2) |
| `stale_runs` deletes the run that still owns | Lean `stale_runs_must_follow_rule` | M1 | Maintenance: `stale` is the complement of `owning` |
| A sealed-scope effect commits for a rolled back run | Lean `sql_fixed_effect_commits_for_invalid_run` | O4 | K4: one `stands` for body and scope effects (A3). Lean only |
| An unsettled child's dropped effect is undone | Lean `sql_undoes_for_unsettled_child`. safety.md 3 | O2, O5 | K7: acceptance needs `settled`. K4: `undo_admissible` (C1) |
| Maintenance deletes the run that orders two undos | Lean `maintenance_loses_order`, `keep_linking_runs_misses_shared_effects`. safety.md 5 | U1, M1 | K6: the order reads a table (C2) |
| A conflict resolves itself while one declarer is rolled back | Lean `written_admits_contested`, `written_first_flips`. safety.md 4 | G11 | K5: `contended` reads `wants` (D1) |
| A revisit handler re-declares its orphan and `cases` oscillates | Lean `loop_never_converges`, `twin_oscillates` | R1 | H7, enforced by the SDK and a recursion limit (E1) |
| `reissue=` after a failure never runs | Gate `reissue`, `reissue_dead`. safety.md 6 | L5 | K5.6 (F1) |
| A retry is sent after the effect was withdrawn | Gate `retry` | G10 | K5.4 (F2) |
| A released effect reads its old rows as a crash | Gate `retry_naive` | G8 | K5.4: the count restarts at a release |
| Recovery never re-sends an `Idempotent` effect with `max_attempts` 1 | Gate `idem_sent` | G9 | K5.5 (F3) |
| The sweep writes over `confirmed` | Gate `solo`, `sweep_final`, `sweep_stale` | G7, G5 | K5.7 (F4) |
| Recovery frees the key between `released` and the reserve | Gate `sweep_gap` | G5, G7 | K5.7, Recovery (F5) |
| A clean refusal is forgotten in a crash | Gate `resume`, `unknown` | G10, G8 | K5.3 (F6) |
| The window closes between its check and the request | Gate `window` | G3 | H5 with its slack, K5.5 (F7) |
| "At least one attempt per admitted effect" | Gate `attempt`, `nonidem_sent` | L4, G9 | Not a property. L4 and G9 replace it |
| Two runtimes adopt one effect | Gate `adopt`, `nofix` | G2 | H2. Out of scope |

## 9. Refinement map

For each rule: what implements it, and what in today's code changes. `views/` is `src/mz_agents/runtime/sql/views/`, `rt/` is `src/mz_agents/runtime/`.

### K1 Record

- **Tables.** `runs`, `intents`. New: `effect_declarers(effect_id, workflow, case_id)` and `case_declarers(workflow, case_id, child_workflow, child_case_id)`.
- **Loop.** `Invoker.run` and `Invoker._record` in `rt/invoker.py`.
- **Changes.**
  1. `_record` inserts one `effect_declarers` row per effect intent and one `case_declarers` row per child intent, in the transaction that records the run.
  2. `effect_declarers` in `views/02_cases.sql` stops being a view. The `undo:` arm, the revisit arm and the archiving guards read the table.
  3. `Invoker.run` reads no agenda view in its read transaction (DD17). No change.

### K2 Validate

- **Views.** `current`, `live_intents`, `rollback`, `due`.
- **Changes.**
  1. `live_intents` keeps the absent read of a sealed scope's own `sealed:` key for every run but the one the seal names (the SQL is in `formal/tla/sealer/README.md`, fix 2).
  2. `live_intents` and every reader of "the latest run" read `latest` (see K3).

### K3 Own

- **Tables.** `seals`. A row of the case scope `''` is an acceptance: it names a run, and a case has one per accepted run. No table `accepted_runs` is added.
- **Views.** New: `base`, the newest case-scope row of `seals` per case, which `seal_state` already computes. `finished` is `base` joined to its run where the run asked to end, with the run's output. `latest` is `base` for a finished case and the newest run otherwise. `owning_runs` is the runs of a case with a version from `base` to `latest`. `latest_done` is removed: `base` takes its place.
- **Changes.**
  1. `finished` in `views/02_cases.sql` reads `base` and `runs`. Its readers are unchanged.
  2. `owning_runs`: the runs from `base` to `latest`. `latest`, `owned` and `live_intents` have no arm for a finished case.
  3. `stale_runs` in `views/06_operations.sql`: the runs that are not in `owning_runs`.

### K4 Hold

- **Views.** `unsettled`, `valid_intents`, `held_effects`, `approvals`, `sealable`. New: `standing`, the cases that are settled with a latest run that is neither failed nor in `rollback`.
- **Changes.**
  1. `held_effects` requires the owner to be in `standing`, for body and sealed-scope effects alike. `valid_intents` drops `fixed` rows of a case not in `standing`.
  2. New view `decided`: the cases in `standing` whose latest run is their `base`. New view `undo_waits`: the effects whose askers include a case in `cases` that is not in `decided`. Askers are the positive closure of `effect_declarers` through `case_declarers`. `admissible` excludes an effect with `compensates = e` while `e` is in `undo_waits`. The retry recheck of K5 reads `admissible`, so it reads `undo_waits` for an undo.
  3. The scope arms of `sealable` exclude unsettled cases.

### K5 Gate

- **Tables.** `outbox`, with the new state `retryable`. `conflict_resolutions`.
- **Views.** `outbox_heads`, `effect_state`, `key_holders`, `claims`, `versions`, `candidates`, `blocked_commits`, `admissible`, `eligible`, `stuck_effects`. New: `wanted_versions`.
- **Loop.** `Effects.handle`, `_admit`, `_recheck`, `execute`, `recover`, `sweep` in `rt/effects.py`.
- **Changes.**
  1. `wanted_versions`: per case and key, the effects its latest run names, else the effects it owns, left out once their state is past `released`. The `first` arm of `candidates` and the `conflict` arm of `blocked_commits` read it. `versions` stays over `valid_intents`.
  2. `eligible` and the two rechecks leave out, among the holders of an effect's key, a `failed` or `unknown` effect whose reissue is the effect that asks, while that effect is in `valid_intents`. The intent row carries `reissue_of`, the effect ID it reissues. `claims` and `key_holders` keep the holder for every other reader.
  3. `eligible` requires the effect's state to be absent or `released`.
  4. `execute` writes a `retryable` row after a clean refusal with an attempt left. `effect_state`, `orphans`, `stuck_effects` and the tie-breaks treat it like `attempting`.
  5. `execute` reads `admissible` before a retry from `retryable` and writes `released` when it fails.
  6. `_ATTEMPTS_SQL` counts `attempting` rows since the last `released` row, and the window starts at the first of them.
  7. `execute` grants a resumed `Idempotent` effect one attempt inside its window, and compares the window against `ttl` minus the client timeout.
  8. Split `_admit` after its reservation. `_recover_one` sends an `admitted` effect straight to the recheck and writes no `released` row first.
  9. `_adopt` reads the effect's state again after `_live.add` and goes on only from that state.
  10. `ctx.act` in `sdk/ctx.py` takes an `EffectUnknownError` as `reissue=` when the call also passes the operator's decision for that effect, an approval answer or an input fact the body read (H9). It raises `UsageError` without one. `EffectUnknownError` carries the issue.

### K6 Compensate

- **Views.** `orphaned` and the `undo:` and revisit arms inside `cases`, `orphans`, `stuck_compensations`.
- **Loop.** The undo case is an ordinary case. Its effect passes `Effects.handle` and `execute` like any other, with the attempt count, the `retryable` row, the retry recheck and the window: changes 4 to 9 of K5 apply to it as they stand. `_confirm` writes the two rows in one transaction.
- **Changes.**
  1. The `undo:` arm joins the table `effect_declarers`.
  2. `cases` gets `ERROR AT RECURSION LIMIT`.
  3. The SDK raises `UsageError` when a revisit handler declares an effect ID from its `Revisit`.
  4. `stuck_compensations` in `views/06_operations.sql` lists an orphan whose undo is `failed` or `unknown`. No code path starts such an undo again.

### K7 Settle

- **Tables.** `seals`: `sealed` rows for scopes, acceptance rows for the case scope. No `reserved` and no `released` row for the case scope.
- **Views.** `seal_state`, `sealable` for scopes, `sealing`. New: `acceptable`, the cases in `standing` and not in `decided` whose latest run is done.
- **Loop.** `Sealer` in `rt/sealer.py`, renamed or not, and the seal queue in `rt/runtime.py`.
- **Changes.**
  1. Key the seal queue by (workflow, case).
  2. `sealing` is `acceptable` and the scope arms of `sealable`. The case arm of `sealable` is removed.
  3. `Sealer.handle` for the case scope: recheck `acceptable`, then insert the acceptance row with the run. Remove the `reserved` row, `_settle`'s `released` row and `Sealer.recover`. The handler does not ask whether the run ends the case. The retention stamp of a case seal goes on the acceptance row of a run that asked to end.

### K8 Time

- **Changes.** `Database.connect` in `rt/db.py` sets `transaction_isolation = 'strict serializable'`, and the client does the same.

### Maintenance and recovery

- **Statements.** `rt/sql/maintenance.sql`, `Runtime._maintain`, `Runtime.run`.
- **Changes.**
  1. Maintenance deletes from the declarer tables and the case-scope rows of `seals` only when it archives the case.
  2. `Runtime.run` starts the loops. `Effects.recover` becomes one pass of the sweep with no age bound.

## 10. What is checked

### TLA+: `Model.tla`

Two cases, a root P and a child C that P declares. Bodies are functions of their snapshot and are set per config: which effects each declares for each input value, on which input P declares C, which effect a body awaits, whether a failed awaited effect is reissued, whether a case stays open, and whether P has a step. Effects `f`, `e` and `r` share one key and `e2` has its own. `r` is the reissue of `e`: a body that awaits `e` declares `r` when it sees `e` failed, and when it sees `e` unknown and reads the operator's decision to reissue. The undo of an effect is an effect of the spec, on a key of its own, and takes the gate's steps.

The spec covers, in one transition system: input changes. Invocations that snapshot and record later. Revalidation and rollback, through inputs, outcomes and the step seal. Acceptance, which is the case seal for a run that asked to end, and a step seal through one Settler handler per case. Ownership with withdraw and hold across parent and child. The gate with reserve and recheck, keys, conflicts and an operator's resolution. Attempts with clean refusals, lost responses, retries, the idempotency classes and the window, for effects and undos alike. The reissue of a failed effect, and of an unknown effect on an operator's decision. Undo with its wait, its order and its retries. Maintenance as a deletion. Crash and restart.

**What the TLA+ spec abstracts.**

- One statement is one step. A read followed by a write that depends on nothing else is one step where a change between the two has the same effect as a change after the write: reserve, the gate's recheck with its `attempting` or `released` row, the retry recheck, and the request with the row that records its answer. A crash between a request and its row is the "lost" outcome.
- The outbox is its newest state per effect with the attempt count. Insert-only history is not kept.
- The acceptances of a case are their newest row, `base[c]`. No relation reads an older one, acceptances are written in version order (X2), and O1 holds of the base in every state, so it holds of every acceptance.
- The gate's one-handler rule (K5.7) is built into the steps. The spec does not model a second task that acts on a stale row.
- The window check and the request of a re-send are one step, which is H5 with its slack.
- The undo case is not a case of the spec. Its one effect is, and `undo_admissible` stands in for "the undo case exists and stands".
- The operator's decision to reissue `e` is one input key. It is set once, after `e` is `unknown`, and never taken back (H9).
- The clean refusals of the undos are bounded per config, as lost responses are. The refusals of the other effects are bounded by `max_attempts` alone.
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

"All 39" is the 28 invariants and 5 action properties of section 5 (safety and structure) and the 6 liveness properties, checked in one TLC run. "Safety 33" leaves the liveness properties out. Bounds: input changes over the named keys, runs per case, crashes, `max_attempts`, lost responses, clean refusals of undos, operator resolutions, operator decisions to reissue. They are the bounds of `formal/MODEL.md`.

| Config | Input changes | Runs | Crashes | Attempts | Lost | Undo refusals | Resolutions | Reissue decisions | Properties | Result | States | Depth |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `Tree` | 2 over x, z | 3 | 1 | 2 | 1 | 1 | 0 | 0 | all 39 | holds | 226,361 | 44 |
| `Await` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 39 | holds | 646,517 | 40 |
| `Order` | 2 over x, z | 3 | 1 | 2 | 0 | 1 | 0 | 0 | all 39 | holds | 747,791 | 43 |
| `Step` | 3 over x, y | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 39 | holds | 397,978 | 29 |
| `Pend` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 39 | holds | 1,032,400 | 40 |
| `Operator` | 2 over x, z | 3 | 0 | 2 | 1 | 2 | 1 | 0 | all 39 | holds | 248,488 | 44 |
| `Reissue` | 1 over x | 3 | 1 | 2 | 1 | 1 | 1 | 1 | all 39 | holds | 244,634 | 37 |
| `Deep` | 3 over x, z | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 33 | holds | 2,456,407 | 50 |
| `Stale` | 2 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | safety 33 | holds | 1,275,467 | 42 |
| `Full` | 2 over x, y, z | 3 | 0 | 1 | 0 | 0 | 0 | 0 | safety 33 | holds | 415,253 | 43 |

What the bounds leave out:

- `Order` has no lost response. Lost responses of undos are covered by `Tree`, `Step` and `Pend`.
- Undo refusals are allowed in `Tree`, `Order`, `Operator` and `Reissue` only. In the other configs an undo still takes every gate step, and is uncertain after a crash or a lost response.
- `Full` and `Stale` have no crash and no lost response. The environment of `Full` only changes inputs, and crashes, lost responses, refusals, resolutions and reissue decisions are covered by the scenario configs.
- The liveness properties are not checked on `Deep`, `Stale` and `Full`.

Wall time with 2 TLC workers per config on a machine shared with other checks: `Tree` 4 min 26 s, `Await` 25 min 40 s, `Order` 26 min 55 s, `Step` 4 min 7 s, `Pend` 29 min 21 s, `Operator` 5 min 47 s, `Reissue` 9 min 5 s, `Deep` 20 min 4 s, `Stale` 14 min 36 s, `Full` 8 min 49 s.

Mutations. Each switches one rule off (`Off`) on the scenario where it matters. Each must be violated.

| Config | Rule off | Scenario | Property violated | States when found |
|---|---|---|---|---|
| `Mut_A1` | a finished case shows only its sealed run | one case, 3 changes of x | `CaseSealOwns` | 284 |
| `Mut_A2` | a run is accepted by a recheck, never at its record | `Tree` | `WithdrawalDecided` | 234 |
| `Mut_A4` | a finished case exists and is settled whatever its parent declares (DD16) | `Tree` | `SealedRunIsLive` | 530 |
| `Mut_K4` | an effect commits only for a case that stands | `Tree` | `NoHeldCommit` | 98 |
| `Mut_L1` | an admission needs a case that stands, not one that is decided (DD3) | `Await`, no input change | `EntitledIsAdmitted` | 11 |
| `Mut_L2` | an undo needs every asker decided, not only standing (DD3) | `Pend` | `NoUndoWhileUndecided` | 28,109 |
| `Mut_L3` | an undo needs every asker decided, not only with its latest run accepted (DD3) | `Tree` | `NoUndoWhileUndecided` | 8,837 |
| `Mut_B1` | the absent seal read stays live | one case with step S, 3 changes of y | `StepSealRespected` | 197 |
| `Mut_B2` | one Settler handler per case | the same | `StepSealRespected` | 586 |
| `Mut_C1` | the undo wait | `Tree` | `NoUndoWhileUndecided` | 8,837 |
| `Mut_C2` | the undo order reads the stored table | `Order` | `UndoNewestFirst` | 261,987 |
| `Mut_C3` | the undo wait covers the parents of a declarer (DD4) | `Order` | `NoUndoWhileUndecided` | 43,907 |
| `Mut_D1` | a conflict counts what every case wants | `Tree` | `NoContestedCommit` | 1,231 |
| `Mut_F1` | a failed effect yields its key to its reissue | `Await`, no input change | `EntitledIsAdmitted` | 95 |
| `Mut_F2` | the retry recheck | `Tree` | `NoStaleRetry` | 383 |
| `Mut_F3` | an uncertain `Idempotent` effect is sent again whatever its count | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 1,494 |
| `Mut_F6` | the durable `retryable` row | `Tree` | `UnknownIsHonest` | 748 |
| `Mut_F8` | an unknown effect yields its key to its reissue (DD13) | `Await`, no input change | `EntitledIsAdmitted` | 940 |
| `Mut_F9` | an effect that has been through the gate is never eligible again (DD6) | `Await`, no input change, one resolution | `GivenUpIsDead` | 136 |
| `Mut_F10` | a key is yielded to the reissue alone (DD13) | `Reissue` | `UnknownReissueIsChosen` | 20,411 |
| `Mut_UR` | a `retryable` refusal of an undo is retried (DD15) | `Tree` | `RetryableIsRetried` | 8,846 |
| `Mut_UF2` | the retry recheck of an undo (DD15) | `Tree` | `NoStaleRetry` | 18,055 |
| `Mut_UF3` | an uncertain `Idempotent` undo is sent again whatever its count (DD15) | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 12,548 |
| `Mut_UF6` | the durable `retryable` row of an undo (DD15) | `Tree` | `UnknownIsHonest` | 30,940 |

With F9 off and no resolution the failed effect is still kept out, by the conflict rule: it contends with its own reissue. The state test of DD6 is what keeps it out once an operator resolved the key in its favor.

`Try_L2_Tree`, `Try_L2_Order` and `Try_L2_Pend` are experiments, not rules: with `L2` off and O5 left out, every other property holds. `decided` as the bar of an undo is needed by O5 and by no other property.

A3, E1, F4, F5 and F7 have no mutation. A3 needs an effect declared in a sealed scope, which the spec does not have, and is proved in Lean. E1 is the Lean result on the recursion. F4 and F5 are excluded by the shape of the gate steps (K5.7), and F7 by assumption H5.

Witnesses. `./wit.sh Tree W_Compensated ...` checks that a config reaches a behavior. On `Tree`, TLC reaches a compensated effect, two compensated effects, a sealed child, an `unknown`, a `failed` and a `released` effect, a deleted run, an undo withdrawn at its recheck, a contended effect, an undo that waits, a held confirmed effect and an unsettled child. For the undo as an effect it reaches, on `Tree`: an undo retried after a `retryable` refusal, one that then confirms, a retry released at its recheck, an undo that ends `failed`, one that ends `unknown`, and an uncertain undo that is sent again and confirms. On `Tree` it also reaches a finished child that its parent dropped by an accepted run, with its effect still confirmed. On `Await` it reaches a confirmed reissue of a failed effect, a confirmed reissue of an `unknown` effect, and an effect and its reissue that both wrote. On `Reissue` it reaches the same two, a contended effect and a resolution. On `Step` it reaches a sealed step and a sealed case. On `Operator` it reaches a resolution and a failed undo. On `Order` it reaches two compensated effects, an undo that waits, an `unknown` undo and a retry of an undo released at its recheck. On `Pend` it reaches an unsettled child, a sealed child and a compensated effect. For the levels it reaches, on `Tree`: a case that is decided and unfinished, and a base that moves to a newer run. On `Await` and `Pend`: a case that stands on a pending run and is not decided. So the properties are not vacuous over those behaviors. `./witnesses.sh` runs every witness named here.

Files: `Model.tla` is the spec. `mk.sh` writes the `.cfg` files, one entry per config. `check.sh` runs TLC on the named configs, or on all, and prints one line each. Run:

```
cd formal/simplify/levels && ./mk.sh && ./check.sh
./check.sh Tree Mut_A2
```

A `Mut_` config reports `VIOLATED`, which is the wanted result.

### Lean: `Model.lean`

Lean 4.31.0, core only. `./lean.sh` compiles the five record files of `formal/lean` to `.build/` here and checks `Model.lean` against them. No `sorry`. Axioms: `propext`, `Quot.sound` and `Classical.choice`, the three of Lean core, and no other.

The state has no seal of a case. A recorded run carries `accepted` and `ends`. `base` is the newest run that is done and accepted, and `sealedRun` is the base when it asked to end.

| Theorem | Statement |
|---|---|
| `levels_nest`, `decided_iff` | A decided case stands, a case that stands is settled, a settled case exists. `Decided` is "settled, and the latest run is done, accepted and not rolled back". |
| `sealed_accepted` | The sealed run of a finished case is done and accepted: the case seal is an acceptance. |
| `sealed_owning`, `sealed_owns` | A finished case's owning run is its sealed run, and it owns what that run names. |
| `sealed_effect_not_orphan` | No effect of a sealed run is an orphan. |
| `finished_exists`, `finished_decided` | A finished case exists whatever its parent declares or records (DD16), and it is decided. |
| `record_sealed`, `late_record_invisible` | A record accepts nothing: it moves no base and writes no case seal. Recording a run for a finished case changes nothing the engine reads. |
| `unaccepted_orphans_nothing` | No effect becomes an orphan when any case records a run without acceptance. |
| `orphan_only_if_decided` | An orphan a run the engine reads names was omitted by a newer done and accepted run and every run after. |
| `wanted_has_standing_owner`, `held_never_wanted` | The gate's ownership conjuncts need a settled case whose latest run names the effect, did not fail and is not rolled back. |
| `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `no_undo_while_asker_undecided`, `decided_latest` | The undo wait, for declarers, parents and any depth. |
| `undo_newest_first`, `undo_one_at_a_time` | The undo order over the stored table. |
| `base_older`, `base_newer` | The base is the newest accepted run, whatever was recorded before it or, unaccepted, after it. |
| `maintenance_invisible`, `late_maintenance_invisible` | Deleting the runs older than the base changes `owned`, `cases`, `settled`, `stands`, `decided` and `orphaned` not at all. Deleting the runs recorded after a case seal changes nothing the engine reads. Together: deleting a run that is not an owning run. |
| `wants_latest`, `wants_held`, `uncontested_safe` | The conflict rule of DD5. |
| `final_never_eligible`, `eligible_key_free` | The key as a lock. An effect past the gate is never offered again. |
| `gave_up_blocks`, `gave_up_keeps_key`, `not_reissue_blocked`, `reissue_eligible` | The reissue rule of DD13. A `failed` or an `unknown` effect keeps its key against every effect but its validly declared reissue, and that reissue is offered. |
| `retry_needs_admissible`, `stale_retry_released`, `undo_retry_waits`, `undo_retry_newest_first` | The retry recheck, and what it gives an undo (DD15): no retry of an undo while an asker is undecided or out of the undo order. |
| `seal_is_final`, `cases_converges` | Restated from `Kernel.lean` and `Recursion.lean`. |

Lean proves the static rules for every state, reachable or not. Two facts about reachable states are TLC's: an accepted run is done (O1), and acceptances are written in version order (X2).

## 11. What the model does not guarantee

- **An accepted run that asked to end is never reopened.** The acceptance is the case seal. No state exists in which a case has an accepted run that asked to end and is still open to a re-run.
- **The residue after a recheck.** An admission, an undo, a scope seal and an acceptance each stand on a recheck. A change committed after the recheck does not stop the write that follows. An undo admitted before a case owns its target again runs to its end.
- **First through the gate.** A version that does not exist yet cannot contend. Of two versions declared at different times, the first to pass its recheck takes the key.
- **Liveness under hold.** A case that stays pending, failed or rolled back keeps what it holds, keeps a contended key contended, and keeps the undos of what it asked for waiting. This includes a case that waits on an approval unrelated to the effect, and a parent of a child that was dropped. L5 and L6 state exactly what is admitted and undone.
- **One write per key after the reissue of an `unknown` effect.** The effect and its reissue may both have written. The operator who decides the reissue accepts that (H9, DD13).
- **An undo that ends `failed` or `unknown`.** Its target stays `confirmed` and keeps its key. An `unknown` undo may have written, so the target may be undone at its system while the outbox says `confirmed`. An operator decides from `stuck_compensations`.
- **An uncertain undo is sent again.** An `Idempotent` undo whose attempt is uncertain is sent again inside its window even when a case owns its target again. It may have run, so the gate finishes it (K5.5).
- **`NotIdempotent` at least once.** A crash between the `attempting` row and the request cannot be told from one after it. The effect ends `unknown`.
- **Atomic effects.** The effects of one run do not commit together.
- **Several runtimes.** Every property assumes H2.
