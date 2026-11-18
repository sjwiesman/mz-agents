# The mz-agents execution model, with a two-step gate

This is a definition of the execution model the engine is built to. It is `formal/MODEL.md` with one part replaced: the effect lifecycle of the gate (K5, K6 and recovery). Every other rule is the rule of `formal/MODEL.md`. `REPORT.md` in this directory compares the two. Three artifacts check the model:

- `Model.tla`: the dynamic rules, checked by TLC, safety and liveness together.
- `Model.lean`: the static rules, proved for every state, over the five record files of `formal/lean/`.
- This file: the definition, the design decisions and the refinement map.

The rule labels A1 to F10 name single rules. Each is the name of a mutation config that switches the rule off.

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
| H5 | An action body classifies its outcome honestly: `ok` means the write happened, `retryable` and `permanent` mean that this request did not write, a lost response means either. A refusal says nothing about an earlier request for the same effect. The target of an action with a window deduplicates by idempotency key, and replays the first result, for at least `ttl` plus one request timeout. |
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
| **Runs** | `runs[c]` is the sequence of recorded runs of case `c`, in version order. A run has a status (`done`, `pending`, `failed`), a flag `ends` (it asked to end the case), its reads with the values seen, and its declarations: effects, children, scopes that ended, requests. |
| **Reads** | One row per key read, with the value at `read_at` and the scope it was made in. |
| **Seals** | `seal[c, scope]` is absent or `sealed(run, output)`. The scope `''` is the case seal. A case with a case seal is *finished*. |
| **Acceptance** | `accepted` is a set of runs. The case seal accepts the run it names. |
| **Declarer tables** | `effect_declarers`: (effect, case) for every effect a recorded run of the case declared. `case_declarers`: (parent, child) for every child a recorded run declared. Both are written when a run is recorded and deleted only when the case is archived. |
| **Outbox** | Rows `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated`, insert-only. `state[e]` is `idle` when `e` has no row or its newest row is `retryable`, and the newest row otherwise: `attempting`, `confirmed`, `failed`, `unknown`, `compensated`. `attempts[e]` counts the `attempting` rows of `e`. `e` is *dirty* when one of its `attempting` rows is followed by another `attempting` row. The window of `e` opens at its first `attempting` row after its newest `retryable` row. An undo is an effect and has the same rows. |
| **Resolutions** | `resolution[key]` is the effect an operator chose for a contested key. |
| **Requests** | A tool call (a model is asked from a tool body) or an approval is a read of a `result:` key plus a ledger row. An answer is a write to that key. |
| **Time** | The logical clock of Materialize. No rule compares it with a process clock. |
| **Runtime memory** | The snapshot of an invocation in flight. The verdict of a Settler recheck. For each effect, whether this process wrote its newest `attempting` row and has not yet sent the request: the effect is then *fresh*. A crash erases all three. |

## 3. Derived relations

Each is a function of the state at one timestamp. `formal/lean/Model.lean` defines them over the record files, and `formal/spec/Model.tla` as operators.

| Relation | Definition |
|---|---|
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
| `contended(e)` | Some case in `cases` wants another effect of `e`'s key whose state is `idle`. |
| `conflict(e)` | The key has a resolution that is not `e`, or it has none and `e` is contended. |
| `yields(f, e)` | `state[f]` is `failed` or `unknown`, `e` is declared as the reissue of `f`, and `valid(e)`. |
| `blocks(f, e)` | `f` is another effect of the key of `e`, `state[f]` is not `idle` or `compensated`, and not `yields(f, e)`. |
| `admissible(e)` | `state[e]` is `idle`, `valid(e)`, not `conflict(e)`, no effect blocks `e`, and no pause, check, budget or settle window blocks it. For an undo, `undo_admissible` of its target stands in for `valid` and `conflict`. |
| `orphaned(e)` | `state[e]` is `attempting` or `confirmed`, `e` compensates nothing, and no case in `cases` owns it. |
| `related(a, b)` | `effect_declarers` has one case for both. |
| `undo_case(e)` | `e` is an orphan, confirmed, with a declared undo, and no related orphan with an undo is in flight or was confirmed later. |
| `decided(c)` | `c` is settled, and `latest(c)` is accepted and not rolled back. |
| `askers(e)` | The cases with a row in `effect_declarers` for `e`, and every case with a `case_declarers` row for an asker. |
| `undo_admissible(e)` | `undo_case(e)`, and every asker of `e` that is in `cases` is decided. |
| `due(c)` | `c` is in `cases`, unfinished, and has no run or is rolled back. |
| `acceptable(c)` | `c` stands, is unfinished, and `latest(c)` is done and not accepted. |
| `sealable(c, '')` | `c` stands, is unfinished, and `latest(c)` is done and asked to end the case. |
| `sealable(c, S)` | `c` is settled and unfinished, `S` is not sealed, `latest(c)` ended `S`, and every read made in `S` or under it is current. |
| `stale(r)` | `r` is a run of a finished case other than its sealed run, or a visible run older than a completed run of its case. |

A declaration is *held* when it is owned and its case does not want it through a latest run that stands.

## 4. Rules

The eight rules of the paper, restated. Each names the fixes it folds in.

**K1 Record.** An invocation opens one read transaction, takes `read_at`, and reads every key the body needs at `read_at`. It records the run in a later write transaction: the run, its reads with the values seen, its declarations, and one row of `effect_declarers` or `case_declarers` per effect or child declared (C2). The write reads nothing and is never refused. A run recorded after one of its values changed is recorded rolled back. A run recorded after its case sealed is recorded and never read (A1).

**K2 Validate.** A run is valid while every live read of its case matches `current`. Validation never stops for an unfinished case. The engine re-runs a case in `due`. A run that executed a scope afresh is rolled back once another run's execution of that scope is sealed (B1), and its re-run reads the seal. This holds even when the two executions agree on the output, which costs one re-run.

**K3 Own.** A case owns what the runs of `owning(c)` declare. A completed run withdraws what it omits. Any other run holds it: a pending run, a failed run, and a done run that no recheck has accepted (A2). A finished case owns exactly what its sealed run declared, whatever was recorded after the seal (A1). A parent that drops a finished child withdraws nothing of it: the child exists, is settled and keeps the effects of its sealed run.

**K4 Hold.** Nothing commits for a case that does not stand. A commit is an `attempting` row written for an idle effect or an idle undo, a request shown to a person, a seal, or an acceptance. Each commit is taken at a read of `stands`, in a transaction strictly after the run was recorded. An undo also waits until every case that asked for its target, itself or through a child, and still exists, is decided (C1). The wait holds while such a case is pending on anything, an approval that has nothing to do with the target included. An effect declared in a sealed scope commits under the same rule as one declared in the body (A3).

**K5 Gate.** An effect commits once under its key. The handler of a key has two steps, and an effect has six states.

```
               admissible                    ok                 undo confirmed
  idle ----------------------> attempting --------> confirmed ----------------> compensated
    ^                           |  ^   |
    |   retryable refusal,      |  |   |   uncertain and window open:
    +-- clean, attempt left ----+  +---+   sent again
                                |
                                +------> failed     any other refusal, clean
                                +------> unknown    any other refusal, dirty
                                +------> unknown    uncertain and window closed
```

1. *Attempt.* Every request follows an `attempting` row of its own. The handler writes the row in two cases and in no other.
   - The effect is `idle`, so it is known not to have written. The handler reads `admissible(e)` and writes the row if it holds. If it does not hold the handler writes nothing: an idle effect holds no key. The first request for an effect and a retry after a refusal are this one case (F2).
   - The effect is *uncertain*: `attempting` and not fresh. A request for it may have written. The handler writes the row if the window of the effect is open, whatever `admissible` says (F3). If the window is closed it writes `unknown` (W).
2. *Send.* The request is sent after its `attempting` row. `ok` writes `confirmed` with the result. A lost response writes nothing and leaves the effect uncertain. A refusal is read with two facts of the outbox. *Clean*: the effect is not dirty, so every earlier request was answered by a refusal. *Left*: `attempts[e]` is below `max_attempts`.
   - `retryable` with an attempt left puts the effect back where it was before the request. Clean: a `retryable` row, which makes it `idle` (F6). Dirty: no row, which leaves it uncertain.
   - Any other refusal ends the effect. Clean: `failed`. Dirty: `unknown`, because the refusal says nothing about the earlier request (U).
3. *Count and window.* `max_attempts` is the number of `attempting` rows after which a `retryable` refusal ends the effect. It is read only when a `retryable` refusal arrives, never before a request. The window bounds how long an uncertain effect is sent again. It is read only in the uncertain case of step 1, against `ttl` minus the request timeout (F7). It opens at the first `attempting` row after the newest `retryable` row: every request before that row was refused, so the target saw no write before it. A `NotIdempotent` action is an action with an empty window. The two idempotency classes carry no other rule.
4. *Lock.* An effect holds its key from its `attempting` row on: while `attempting`, `confirmed`, `failed` or `unknown`. A `retryable` row and a `compensated` row give the key back. A `failed` or an `unknown` effect yields the key to its reissue, and to no other effect, while a valid run declares that reissue (F1, F8, F10). The reissue of an `unknown` effect is an operator's choice (H9), and the two effects may both have written. Only an `idle` effect is admissible, so a `failed` or an `unknown` effect is never sent again, whether or not it yielded its key (F9).
5. *One handler.* One handler works on a key at a time, and each step reads the outbox state it acts on while it holds the key's in-process lock (F4, F5). The read of `admissible` and the `attempting` row that follows are one step of that handler. No reservation row exists.

**K6 Compensate.** A committed effect that no case owns is an orphan. An orphan with a declared undo gets an undo case while `undo_case` holds. The undo is an effect on a key of its own, and K5 applies to it without change. Its `admissible` reads `undo_admissible` of its target. So an idle undo, before its first request or after a refusal, is not sent while a case owns its target again, while an asker is not decided, or out of the undo order, and is sent once `undo_admissible` holds again. When the undo confirms, the same transaction writes `compensated` for its target. An undo that ends `failed` or `unknown` leaves its target confirmed with its key, and nothing starts it again. Orphans one case declared are undone newest confirmed first, and the order reads `effect_declarers`, which maintenance does not delete (C2).

**K7 Settle.** One Settler handler per case (B2) takes one of three jobs, each a recheck followed by a write.

- *Accept.* Recheck `acceptable(c)` for the latest run, then write its acceptance row.
- *Case seal.* Recheck `sealable(c, '')`, then write `sealed` with the run and its output. The case seal accepts its run. It is permanent.
- *Scope seal.* Recheck `sealable(c, S)`, then write `sealed` with the run and the scope's output.

The recheck is in a transaction strictly after the one that recorded the run. The verdict is held in memory and dies with the process. No `reserved` row exists.

**K8 Time.** Every stamp a view compares comes from the logical clock, and stamp order is commit order for the rows of one case, one scope and one effect (assumption H6).

**Maintenance.** Maintenance deletes stale runs with their reads and declarations. It deletes no row of the declarer tables, `accepted`, the outbox or the seals of an unarchived case.

**Recovery.** A restart runs the loops. Nothing else is needed: an invocation in flight recorded nothing, a Settler verdict in memory wrote nothing, and the two outbox states that are not final name their step. An `idle` effect is attempted when it is admissible. An `attempting` effect is uncertain after a restart and takes the uncertain case of K5.1. The sweep is the same handler.

## 5. Properties

S is safety, L is liveness. "TLC" names the property in `Model.tla`. "Lean" names the theorem in `Model.lean` or the record file it restates.

### Seals

| # | Kind | Property | Checked |
|---|---|---|---|
| S1 | S | **SealFinal.** A seal, once written, never changes. | TLC `SealFinal`. Lean `seal_is_final` |
| S2 | S | **CaseSealOwns.** The owning run of a finished case is its sealed run and no other. | TLC. Lean `sealed_owning` |
| S3 | S | **SealedEffectsKept.** No effect of a sealed run is an orphan, or has an `attempting` row and no owner, whatever the parent of the finished case declares. | TLC. Lean `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` |
| S4 | S | **SealedRunIsLive.** A finished case stands, and the effects that may commit for it are exactly those of its sealed run. | TLC |
| S5 | S | **NoLateOwner.** A run recorded after a seal it does not agree with never stands. | TLC |
| S6 | S | **StepSealRespected.** The run that stands for a case computed with the sealed output of each of its sealed steps. | TLC |
| S7 | S | **SealedWasValid.** A case seal names a run that was, at some instant after its record, the latest run, done, current, and of a settled case. | TLC |

### Ownership and hold

| # | Kind | Property | Checked |
|---|---|---|---|
| O1 | S | **AcceptedWasValid.** The same as S7 for every accepted run. | TLC |
| O2 | S | **WithdrawalDecided.** If an effect is an orphan, or ever had an `attempting` row and no case owns it, and a case that exists declared it, a run of that case that was valid omits it, and so does every later run. | TLC. Lean `orphan_only_if_decided`, `unaccepted_orphans_nothing` |
| O3 | S | **ChildDropDecided.** A child that was declared and no longer exists was dropped by a run of its parent that was valid, and by every later run. | TLC |
| O4 | S | **NoHeldCommit.** An effect passes the gate only if the newest run of a settled case names it, is current and did not fail. | TLC. Lean `wanted_has_standing_owner`, `held_never_wanted` |
| O5 | S | **NoUndoWhileUndecided.** An undo passes the gate only if every case that asked for its target, itself or through a child, and still exists is decided. | TLC. Lean `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `undo_retry_waits` |

### Gate

Every gate property is stated for effects and undos alike. An `unknown` effect is *replaced* while its reissue is not `idle`. "Passes the gate" means: an `attempting` row is written for it while it is `idle`. That is the first request and every retry.

| # | Kind | Property | Checked |
|---|---|---|---|
| G1 | S | **AppliedIsRecorded.** A write happened at a target only for an effect that has an `attempting` row and is not `idle`. | TLC |
| G2 | S | **NonIdemAppliedOnce.** The write of an effect with an empty window (`NotIdempotent`) happens at most once. | TLC |
| G3 | S | **IdemAppliedOnce.** The write of an effect with a window (`Idempotent`) happens at most once, under H5. | TLC |
| G4 | S | **KeyExclusive, RetryKeepsKey.** At most one effect of a key is `attempting`, `confirmed` or `unknown`, not counting a replaced effect. No effect passes the gate while another effect of its key is idle between two attempts, valid and unconflicted. | TLC, two properties. Lean `admissible_key_free`, `key_not_taken_from_wanted` |
| G5 | S | **OneWritePerKey.** Of the effects of one key, at most one is written and not compensated, not counting a replaced effect. | TLC |
| G6 | S | **OutcomeTruth.** A `confirmed` or `compensated` effect was written. A `failed` effect was not. | TLC. Lean `dirty_never_failed_nor_idle` |
| G7 | S | **FinalIsStable.** `failed`, `unknown` and `compensated` never change. `confirmed` changes only to `compensated`. | TLC. Lean `attempt_keeps_final`, `final_never_admissible` |
| G8 | S | **UnknownIsHonest.** An effect is `unknown` only after an attempt whose outcome the runtime did not see as clean. | TLC. Lean `unknown_needs_dirty` |
| G9 | S | **IdemFinalWasSent.** An effect with a window is final only after a request for it was sent, or its window closed. | TLC. Lean `uncertain_needs_window` |
| G10 | S | **NoStaleRetry, NoStaleResume.** No request is sent for an effect that the runtime knows did not run and that is not admissible. For an undo: no retry is sent after its target is owned again or an asker stopped being decided. | TLC. Lean `attempt_needs_admissible`, `stale_attempt_stays_idle`, `undo_retry_waits` |
| G11 | S | **NoContestedCommit.** An effect passes the gate only if no case that exists wants another version of its key that is idle, or an operator chose it. | TLC. Lean `uncontested_safe`, `wants_latest` |
| G12 | S | **GivenUpIsDead.** A `failed` or an `unknown` effect is never admissible or sent again, whether or not it yielded its key to a reissue. | TLC. Lean `final_never_admissible`, `attempt_keeps_final` |
| G13 | S | **UnknownReissueIsChosen.** A request starts for an effect while another effect of its key is `unknown` only if it is the reissue of that effect and an operator chose the reissue. | TLC. Lean `not_reissue_blocked`, `gave_up_keeps_key` |
| G14 | S | **RetryableIsRetried.** A clean `retryable` refusal with an attempt left never ends an effect or an undo `failed`. | TLC. Lean `retryable_is_retried` |

### Compensation and maintenance

| # | Kind | Property | Checked |
|---|---|---|---|
| U1 | S | **UndoNewestFirst.** An undo passes the gate only if no orphan that one case declared with its target is in flight or was confirmed later. | TLC. Lean `undo_newest_first`, `undo_one_at_a_time`, `undo_retry_newest_first` |
| U2 | S | **UndoOnlyConfirmed.** Only a confirmed effect is undone. Its target is compensated exactly when the undo is confirmed, and the undo writes at most once (G2, G3). | TLC |
| M1 | S | **MaintenanceInvisible.** Deleting a stale run changes no derived relation. | TLC. Lean `maintenance_invisible`, `Undo.maintenance_keeps_cases` |
| R1 | S | **Convergence of `cases`.** Under H7 the recursion has one fixpoint, reached in a number of rounds bounded by the nesting depth. | Lean `cases_converges` |

Recovery has no property of its own: every property above is checked with crashes at every step.

### Liveness

All under H8. TLC checks each as "eventually always", after the bounded environment has gone quiet.

| # | Kind | Property | Checked |
|---|---|---|---|
| L1 | L | **Converges.** Every loop runs out of work: no invocation, recheck, attempt or undo stays offered or in flight. | TLC |
| L2 | L | **Reactive.** The newest run of every unfinished case that exists becomes current. | TLC |
| L3 | L | **DoneIsDecided.** A done, current run of a settled case is accepted, and its case is sealed if it asked to end. A run that executed a step afresh and agrees with the seal another run's execution got is re-run once first (K2), so the property is stated for a case that has a run left under the model's bound. | TLC |
| L4 | L | **Settles.** No effect and no undo stays `attempting`, and none stays admissible between two attempts. | TLC |
| L5 | L | **EntitledIsAdmitted.** An effect that is valid, uncontested, and whose key is free or held only by the `failed` or `unknown` effect it reissues, passes the gate. | TLC. Lean `reissue_admissible` |
| L6 | L | **OrphanIsUndone.** An orphan with an undo whose askers are decided is compensated, unless its undo ended `failed` or `unknown`. | TLC |

## 6. Design decisions

Each is a place where fixes from separate models overlap, conflict, or leave a choice.

**DD1. A finished case is its sealed run, and the seal is its acceptance (A1 with A2).** Under A2 alone a run recorded after the seal is a newer, unaccepted run. It withdraws nothing, but it becomes the latest run, so every declaration of the sealed run turns held and nothing of the finished case commits. Under A1 alone a done run of an unfinished case still withdraws when it is recorded invalid. Both are needed, and they meet in one definition: `visible` drops every run of a finished case but the sealed one, and `completed` is "done and accepted" where the case seal counts as the acceptance. No run of a finished case other than the sealed run is ever read, so the question of accepting it does not arise.

**DD2. `settled` does not read acceptance. Acceptance reads `settled`.** A child is settled when the latest run of its standing parent declares it. That run may be pending: a parent that awaits its child must settle it, or neither ever finishes. So settled cannot require an accepted parent run. Acceptance needs a settled case, which keeps the Lean result that an unsettled child withdraws nothing. The dependency runs one way and adds no cycle to the views.

**DD3. Three levels of commitment, one predicate each.** `stands(c)` gates admissions, approvals, seals and acceptance. `completed(r)` gates withdrawal. `decided(c)` gates undo. A pending run may commit effects, because awaiting an outcome is how a body waits. It may not withdraw. A done run withdraws once accepted. An undo needs the case's *current* latest run to be accepted and valid, so an accepted withdrawal whose inputs have since changed waits for the re-run.

`decided` is the bar for an undo, and nothing weaker is. A case that withdrew an effect and then waits on an approval that has nothing to do with that effect keeps the undo waiting until its run completes. The reason: an undo cannot be taken back, and a pending run is one the case has not committed to. This is the reading of the paper's 6.2 ("pending, failed or invalid"). The cost is the liveness under hold of section 11.

**DD4. The undo wait covers parents (extends C1).** The proposal held an undo while a live declarer of its target was unsettled or rolled back. A child that an accepted parent run dropped is no longer live, so the proposal let the undo run while that parent was re-deciding. The wait now covers `askers(e)`: the declarers and, through the stored table `case_declarers`, every case that declared one of them. The closure reads stored tables only, so it is positive recursion. The wait is a conjunct of the gate and adds no edge to the recursion of `cases`.

The wait covers parents, and `case_declarers` stays. The reason: a parent that is re-deciding may declare the dropped child again, and the child then owns the effect again. An undo sent in between undoes work the tree still wants (`Mut_C3`). The cost is liveness: while a parent is pending or rolled back, no effect that a child it dropped committed is undone.

**DD5. A conflict counts what each case wants, not everything it owns (D1 with K3, A2 and F1).** Counting every owned declaration, as proposed, deadlocks a case against itself. A pending run that changes a version of an effect it awaits holds the old version, since only an accepted run withdraws, and a pending run is never accepted. The old and the new version then contend forever. The same happens to a reissue, whose run declares the failed effect and its reissue together. The rule: a case contends with what its latest run names for the key, and only when that run names nothing for the key, with what it holds. A version contends only while it is `idle`. Once a version has its `attempting` row, the key's lock decides. The property the Lean file proves for the proposal still holds: admission does not depend on the validity of another case's runs.

**DD6. Only an idle effect is admissible (needed by F1).** A failed effect yields its key while its reissue is declared, and the run that declares the reissue also declares the failed effect. The key test alone would admit the failed effect again. `admissible` therefore requires `state[e]` to be `idle` (`Mut_F9`).

**DD7. No reservation for a case seal.** With one runtime and one Settler handler per case, the `reserved` row excludes nobody. It creates the one stuck state a seal can have: a handler that fails after writing it leaves the case out of the seal queue until a restart. The intended model has no `reserved` and no seal recovery. The recheck must still be strictly later than the run's record, which any read after the record is. A design with several runtimes needs an ownership protocol for seals. The Sealer model shows that the `reserved` row is not one, so keeping it buys nothing toward that design, which is out of scope (H2).

**DD8. The gate handler is a function of the outbox state (F4 with F5).** Each step reads the state it acts on under the key's in-process lock, and no second code path acts on a row it read earlier. Two states are not final and each names its step: `idle` is attempted when admissible, `attempting` without a fresh request is uncertain. Recovery and the sweep are the handler started at whatever state the outbox holds. With one runtime the owner token carries no rule.

**DD9. The attempt count is read at a refusal. The window is read before an uncertain request (F3 with F6).** The two bounds never meet. A clean `retryable` refusal is durable as a `retryable` row while `attempts` is below `max_attempts`. An uncertain effect is sent again while its window is open, and no test of the count stands before that request, because the alternative is `unknown` for an effect that was never sent (`Mut_F3`). A refusal after an uncertain attempt reads the count like any other, and ends `unknown`, not `failed`.

**DD10. `NotIdempotent` is an empty window, and the window opens after the newest `retryable` row.** An effect has one parameter for uncertainty, the length of its window. With an empty window an uncertain effect ends `unknown` at once, which is the rule for a `NotIdempotent` action (`Mut_W`). A `retryable` row is written only for an effect that is not dirty, so every request before it was refused and the target saw no write. Timing the window from the first `attempting` row after that row is therefore safe, and an effect that was refused, left idle for longer than `ttl` and attempted again does not read its old rows as a closed window. The count has no restart: `max_attempts` bounds the `attempting` rows of an effect over its whole life.

**DD11. Acceptance is a job of the Settler.** It has the same shape as a seal, a recheck and a write, and the same reader, the ownership views. Running it in the per-case handler gives B2 for free: an acceptance, a case seal and a scope seal of one case never overlap.

**DD12. A scope seal requires a settled case.** K4 lists a seal as a commit. The step arm of `sealable` as written checks only the scope's reads. The intended arm adds `settled`. It does not add "the whole run is valid", since a step is fixed by its own reads.

**DD13. An `unknown` effect may be reissued by an operator's choice, and a key is yielded to the reissue alone (extends F1).** An `unknown` effect may have written. It keeps its key so that nothing writes in its place unless a person decides so. `reissue=` carries that decision: the body declares the reissue only after it reads the operator's choice (H9), and the gate then treats the `unknown` effect as F1 treats a `failed` one. The original effect stays `unknown`. It is never admissible or sent again (G12), which DD6 already requires. The effect and its reissue may both have written, so G4 and G5 leave a replaced effect out. That is the cost the operator accepts.

A rule that frees the key for every reader is unsafe for an `unknown` effect: while the reissue is declared, another version of the key, declared by another case and chosen by a conflict resolution or by `on_conflict="first"`, takes the key of an effect that may have written, and no operator chose that (`Mut_F10`). So `blocks(f, e)` reads who asks, and a key is yielded to the reissue alone. The rule is the same for a `failed` effect, where it costs nothing: a `failed` effect locks its key against other versions whether or not a reissue is declared.

**DD14. `on_conflict="first"` is proved in Lean and not checked by TLC.** The policy orders `wants` by `ready_at`. The Lean result `Conflict.fixed_first_safe` carries over to the pool of DD5. The TLA+ spec has no clock, so no config exercises the policy. The gap is accepted: the policy is a static rule over one state, which is what the Lean file covers.

**DD15. An undo is an effect, with every rule of the gate.** A clean `retryable` refusal of an undo is durable as a `retryable` row and counts toward `max_attempts` (F6). An uncertain undo is sent again inside its window (F3). Every `attempting` row of an idle undo reads `undo_admissible` (F2). The reasons: an undo with one attempt leaves a committed effect that nobody owns in place after one transient refusal (`Mut_UR`). A retry without the read is sent after a case owns the target again, or while an asker re-decides, which K4 forbids (`Mut_UF2`). A refusal kept only in memory is read as a crashed attempt after a restart (`Mut_UF6`). One path for effects and undos also makes the recovery of an undo the recovery of an effect (DD8). An undo that ends `failed` or `unknown` is not started again: its target keeps its key and an operator sees it in `stuck_compensations`.

**DD16. A finished child keeps its effects when its parent drops it.** The case seal is permanent and names the run whose output the case reported as final. A finished case is therefore a root of `cases`: it exists, is settled, and owns the effects of its sealed run, whatever its parent declares afterwards (S3, S4). A parent's withdrawal reaches an unfinished child and nothing of a finished one. Without the rule a re-run of the parent undoes the committed work of a case whose result other cases may have read (`Mut_A4`).

**DD17. The Invoker does not read `due` in its read transaction.** Safety does not need the read (config `Stale`): a run recorded for a case that is not due is recorded rolled back, or is never read. The read would save such runs and would add one view to the read transaction of every invocation. K1 keeps the smaller transaction.

**DD18. No reservation and no release.** With one runtime (H2) and one handler per key (K5.5), a reservation row excludes nobody: the handler that reads `admissible` is the only writer of the key's rows until it writes the `attempting` row. The row would add a state, `admitted`, a second read of `admissible`, and a recovery path for a reservation found at a restart. The read of `admissible` must still be strictly later than the record of the run it reads, which any read after the record is. A design with several runtimes needs an ownership protocol for keys, which is out of scope (H2), as it is for seals (DD7).

**DD19. An effect between two attempts holds no key.** An idle effect is known not to have written, so the lock has nothing to protect. Holding the key across a `retryable` refusal would add a state, a `released` row for the retry that is no longer admissible, and a restart of the count and the window at that row. It would change no outcome: an effect passes the gate while another effect of its key is idle between two attempts only when that effect is not valid or has a conflict (`RetryKeepsKey`, Lean `key_not_taken_from_wanted`), and such an effect is exactly one a hold would release. The first request, a retry, and a request after the effect was dropped and declared again are one transition.

**DD20. A refusal settles nothing about an earlier request.** A refusal may come from a gateway that never reached the target's deduplication. So a refusal that follows an uncertain attempt cannot end the effect `failed` and cannot make it `idle`: the earlier request may have written (`Mut_U`). The spec lets a target refuse a request for an effect it already wrote.

## 7. Open questions

None.

## 8. The counterexamples of the record models

Each is unreachable in `Model.tla` of this directory. The mutation configs switch one rule off and show the property fail.

| Counterexample | Source | Property | Rule that excludes it |
|---|---|---|---|
| A run recorded after the case seal owns the case | Sealer C1, C2. safety.md 1 | S2, S3, S4, S5 | K1, K3: `visible` (A1) |
| The late run suspends and withholds the sealed run's effects | Sealer `Pending_asis` | S4 | K3: `visible` (A1) |
| A run that executed S afresh stands against the seal of S | Sealer C3 | S6, S5 | K2: the absent seal read stays live (B1) |
| A case seal and a step seal cross between recheck and write | Sealer C4 | S6 | K7: one handler per case (B2) |
| Two differing `sealed` rows | Sealer C5 | S1 | H2: one runtime. Out of scope with two |
| A done run recorded invalid withdraws | Lean `sql_invalid_done_run_withdraws`. safety.md 2 | O2 | K3: `completed` needs acceptance (A2) |
| A rolled back parent run drops a child | Lean `sql_invalid_parent_run_drops_child` | O3 | K3 (A2) |
| A run never valid withdraws once superseded | Lean `views_only_fix_forgets` | O2 | K3: acceptance is a row, not a view (A2) |
| `stale_runs` deletes the run that still owns | Lean `stale_runs_must_follow_rule` | M1 | Maintenance: `stale` reads `completed` |
| A sealed-scope effect commits for a rolled back run | Lean `sql_fixed_effect_commits_for_invalid_run` | O4 | K4: one `stands` for body and scope effects (A3). Lean only |
| An unsettled child's dropped effect is undone | Lean `sql_undoes_for_unsettled_child`. safety.md 3 | O2, O5 | K7: acceptance needs `settled`. K4: `undo_admissible` (C1) |
| Maintenance deletes the run that orders two undos | Lean `maintenance_loses_order`, `keep_linking_runs_misses_shared_effects`. safety.md 5 | U1, M1 | K6: the order reads a table (C2) |
| A conflict resolves itself while one declarer is rolled back | Lean `written_admits_contested`, `written_first_flips`. safety.md 4 | G11 | K5.1: `admissible` reads `contended`, which reads `wants` (D1, D2) |
| A revisit handler re-declares its orphan and `cases` oscillates | Lean `loop_never_converges`, `twin_oscillates` | R1 | H7, enforced by the SDK and a recursion limit (E1) |
| `reissue=` after a failure never runs | Gate `reissue`, `reissue_dead`. safety.md 6 | L5 | K5.4 (F1) |
| A retry is sent after the effect was withdrawn | Gate `retry` | G10 | K5.1: a retry is an attempt of an idle effect and reads `admissible` (F2) |
| A released effect reads its old rows as a crash | Gate `retry_naive` | G8 | No `released` row exists (DD19). An idle effect is never uncertain: uncertain needs the state `attempting`, and a `retryable` row ends it (K5.1, K5.2) |
| Recovery never re-sends an `Idempotent` effect with `max_attempts` 1 | Gate `idem_sent` | G9 | K5.3: the count is not read before a request (F3) |
| The sweep writes over `confirmed` | Gate `solo`, `sweep_final`, `sweep_stale` | G7, G5 | K5.5 (F4). Both steps are enabled only in `idle` and `attempting` |
| Recovery frees the key between `released` and the reserve | Gate `sweep_gap` | G5, G7 | No reservation and no `released` row exist (DD18). Recovery writes no row before the handler's own step (K5.5, F5) |
| A clean refusal is forgotten in a crash | Gate `resume`, `unknown` | G10, G8 | K5.2: the `retryable` row (F6) |
| The window closes between its check and the request | Gate `window` | G3 | H5 with its slack, K5.3 (F7) |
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
  2. `live_intents`, `latest` and every reader of "the latest run" read `case_runs` (see K3).

### K3 Own

- **Tables.** New: `accepted_runs(run_id, at)`, insert-only.
- **Views.** New: `case_runs`, every run of an unfinished case and the sealed run of a finished one. `latest_done`, `owning_runs`, `latest` and `owned` read it. `latest_done` requires a row in `accepted_runs` or the case seal's `run_id`.
- **Changes.**
  1. Add `case_runs` and `accepted_runs`.
  2. `owning_runs`: the newest run and, while it is not done and accepted, every run since the newest done and accepted run.
  3. `stale_runs` in `views/06_operations.sql`: replace each "newer done run" by "newer done and accepted run", and add every run of a finished case other than `finished.run_id`.

### K4 Hold

- **Views.** `unsettled`, `valid_intents`, `held_effects`, `approvals`, `sealable`. New: `standing`, the cases that are settled with a latest run that is neither failed nor in `rollback`.
- **Changes.**
  1. `held_effects` requires the owner to be in `standing`, for body and sealed-scope effects alike. `valid_intents` drops `fixed` rows of a case not in `standing`.
  2. New view `undo_waits`: the effects whose askers include a case in `cases` that is unsettled, in `rollback`, or whose latest run has no acceptance. Askers are the positive closure of `effect_declarers` through `case_declarers`. `admissible` excludes an effect with `compensates = e` while `e` is in `undo_waits`. Every attempt of an idle undo reads `admissible`, so it reads `undo_waits`.
  3. The scope arms of `sealable` exclude unsettled cases.

### K5 Gate

- **Tables.** `outbox` with the rows `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated`. The row `retryable` is new. The rows `admitted` and `released` are not written. `conflict_resolutions`.
- **Views.** `outbox_heads`, `effect_state`, `key_holders`, `claims`, `versions`, `candidates`, `blocked_commits`, `admissible`, `stuck_effects`. New: `wanted_versions`. Removed: `eligible`. The gate's agenda reads `admissible`.
- **Loop.** `Effects.handle` in `rt/effects.py`, with two steps, `attempt` and `send`. Removed: `_admit`, `_recheck`, `recover`, `_recover_one`, and the owner comparison of `_adopt`.
- **Changes.**
  1. `effect_state` reports `idle` for an effect with no row and for one whose newest row is `retryable`. `key_holders`, `claims`, `orphans`, `stuck_effects` and the tie-breaks leave an idle effect out, and read `attempting` where they read `admitted` or `attempting`.
  2. `wanted_versions`: per case and key, the effects its latest run names, else the effects it owns, left out once they are not idle. The `first` arm of `candidates` and the `conflict` arm of `blocked_commits` read it. `versions` stays over `valid_intents`.
  3. `admissible` requires the effect to be idle and requires that no effect holds its key against it. Among the holders it leaves out a `failed` or `unknown` effect whose reissue is the effect that asks, while that effect is in `valid_intents`. The intent row carries `reissue_of`, the effect ID it reissues. `claims` and `key_holders` keep the holder for every other reader.
  4. `attempt(e)`, under the key's lock, reads `effect_state` of `e`. Idle: it reads `admissible`, and inserts `attempting` if `e` is there. `attempting` and not in the process's set of fresh effects: it compares the window, opened at the first `attempting` row after the newest `retryable` row, against `ttl` minus the client timeout, and inserts `attempting` inside it and `unknown` outside. Any other state: nothing. After an `attempting` row it adds `e` to the fresh set and calls `send`.
  5. `send(e)` removes `e` from the fresh set, calls the action body and writes the answer: `confirmed`. Or, for a refusal, by the two reads of K5.2: `retryable`, nothing, `failed` or `unknown`. *Dirty* is one query: an `attempting` row of `e` directly followed by another `attempting` row. *Left* is `count(attempting rows of e) < max_attempts`.
  6. A `NotIdempotent` action has `ttl` 0. `execute` has no branch on the class.
  7. The recovery pass and the sweep are one query, the effects in state `attempting` that are not fresh, each passed to `attempt`. The agenda delivers the idle admissible effects. `Effects.recover` writes no row of its own.
  8. The budget and rate views read the first `attempting` row where they read `admitted_at`.
  9. `ctx.act` in `sdk/ctx.py` takes an `EffectUnknownError` as `reissue=` when the call also passes the operator's decision for that effect, an approval answer or an input fact the body read (H9). It raises `UsageError` without one. `EffectUnknownError` carries the issue.

### K6 Compensate

- **Views.** `orphaned` and the `undo:` and revisit arms inside `cases`, `orphans`, `stuck_compensations`.
- **Loop.** The undo case is an ordinary case. Its effect passes `attempt` and `send` like any other: changes 3 to 7 of K5 apply to it as they stand. `_confirm` writes the two rows in one transaction.
- **Changes.**
  1. The `undo:` arm joins the table `effect_declarers`.
  2. `cases` gets `ERROR AT RECURSION LIMIT`.
  3. The SDK raises `UsageError` when a revisit handler declares an effect ID from its `Revisit`.
  4. `stuck_compensations` in `views/06_operations.sql` lists an orphan whose undo is `failed` or `unknown`. No code path starts such an undo again.

### K7 Settle

- **Tables.** `seals` without `reserved` and `released` rows for the case scope. `accepted_runs`.
- **Views.** `seal_state`, `finished`, `sealable`, `sealing`. New: `acceptable`.
- **Loop.** `Sealer` in `rt/sealer.py`, renamed or not, and the seal queue in `rt/runtime.py`.
- **Changes.**
  1. Key the seal queue by (workflow, case).
  2. `sealing` unions `acceptable`. The handler rechecks and inserts into `accepted_runs`.
  3. `Sealer.handle` for the case scope: recheck `sealable`, then write `sealed`. Remove the `reserved` row, `_settle`'s `released` row and `Sealer.recover`.

### K8 Time

- **Changes.** `Database.connect` in `rt/db.py` sets `transaction_isolation = 'strict serializable'`, and the client does the same.

### Maintenance and recovery

- **Statements.** `rt/sql/maintenance.sql`, `Runtime._maintain`, `Runtime.run`.
- **Changes.**
  1. Maintenance deletes from the declarer tables and `accepted_runs` only when it archives the case.
  2. `Runtime.run` starts the loops. The first pass of the sweep has no age bound and is the recovery of the gate.

## 10. What is checked

### TLA+: `Model.tla`

Two cases, a root P and a child C that P declares. Bodies are functions of their snapshot and are set per config: which effects each declares for each input value, on which input P declares C, which effect a body awaits, whether a failed awaited effect is reissued, whether a case stays open, and whether P has a step. Effects `f`, `e` and `r` share one key and `e2` has its own. `r` is the reissue of `e`: a body that awaits `e` declares `r` when it sees `e` failed, and when it sees `e` unknown and reads the operator's decision to reissue. The undo of an effect is an effect of the spec, on a key of its own, and takes the gate's two steps.

The spec covers, in one transition system: input changes. Invocations that snapshot and record later. Revalidation and rollback, through inputs, outcomes and the step seal. Acceptance, case seals and a step seal through one Settler handler per case. Ownership with withdraw and hold across parent and child. The gate with its two steps, keys, conflicts and an operator's resolution. Attempts with refusals, lost responses, retries and the window, for effects and undos alike. The reissue of a failed effect, and of an unknown effect on an operator's decision. Undo with its wait, its order and its retries. Maintenance as a deletion. Crash and restart.

**What the TLA+ spec abstracts.**

- One statement is one step. A read followed by a write that depends on nothing else is one step where a change between the two has the same effect as a change after the write: the read of `admissible` with its `attempting` row, the window check with its row, and the request with the row that records its answer. A crash between a request and its row is the "lost" outcome.
- The outbox is the state per effect with the attempt count. Insert-only history is not kept. `dirty` is kept as a variable.
- The gate's one-handler rule (K5.5) is built into the steps. The spec does not model a second task that acts on a stale row.
- The window check and the request of a re-send are one step, which is H5 with its slack.
- A target may refuse any request, also one for an effect it already wrote (H5, DD20).
- The undo case is not a case of the spec. Its one effect is, and `undo_admissible` stands in for "the undo case exists and stands".
- The operator's decision to reissue `e` is one input key. It is set once, after `e` is `unknown`, and never taken back (H9).
- The refusals of the undos are bounded per config, as lost responses are. The refusals of the other effects are bounded by `max_attempts` alone.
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

"All 38" is the 28 invariants and 4 action properties of section 5 (safety) and the 6 liveness properties, checked in one TLC run. "Safety 32" leaves the liveness properties out. Bounds: input changes over the named keys, runs per case, crashes, `max_attempts`, lost responses, refusals of undos, operator resolutions, operator decisions to reissue. The bounds are those of `formal/spec`.

| Config | Input changes | Runs | Crashes | Attempts | Lost | Undo refusals | Resolutions | Reissue decisions | Properties | Result | States | Depth |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `Tree` | 2 over x, z | 3 | 1 | 2 | 1 | 1 | 0 | 0 | all 38 | holds | 518,226 | 41 |
| `Await` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 38 | holds | 1,345,280 | 41 |
| `Order` | 2 over x, z | 3 | 1 | 2 | 0 | 1 | 0 | 0 | all 38 | holds | 540,386 | 38 |
| `Step` | 3 over x, y | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 38 | holds | 1,357,119 | 32 |
| `Pend` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 38 | holds | 1,564,811 | 40 |
| `Operator` | 2 over x, z | 3 | 0 | 2 | 1 | 2 | 1 | 0 | all 38 | holds | 539,242 | 41 |
| `Reissue` | 1 over x | 3 | 1 | 2 | 1 | 1 | 1 | 1 | all 38 | holds | 404,750 | 36 |
| `Deep_XX` | 3 over x, z, the first two over x, x | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 32 | holds | 3,693,021 | 48 |
| `Deep_XZ` | 3 over x, z, the first two over x, z | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 32 | holds | 4,461,090 | 48 |
| `Deep_ZX` | 3 over x, z, the first two over z, x | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 32 | holds | 302,851 | 40 |
| `Deep_ZZ` | 3 over x, z, the first two over z, z | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 32 | holds | 31,817 | 34 |
| `Stale` | 2 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | safety 32 | holds | 4,233,217 | 44 |
| `Full` | 2 over x, y, z | 3 | 0 | 1 | 0 | 0 | 0 | 0 | safety 32 | holds | 625,661 | 42 |

`Deep` is checked in four parts. Each part is the config `Deep` with one action constraint of TLC that fixes the keys of the first two input changes: x then x, x then z, z then x, z then z. A behavior of `Deep` with fewer than two changes is a behavior of every part that agrees with the changes it has, and one with two or more is a behavior of the part named by its first two. So the four parts together have every behavior of `Deep`, and each reachable state and step of `Deep` is checked in at least one. The parts share the states before the second change, so their state counts add up to more than the states of `Deep`. The reason for the split is the wall clock on a shared machine, not the model: unsplit, `Deep` passed 4.9 million distinct states at depth 33 in 30 minutes with no violation and was stopped.

The liveness properties are not checked on the parts of `Deep`, on `Stale` and on `Full`. `Full` and `Stale` have no crash and no lost response, `Order` has no lost response, and undo refusals are allowed in `Tree`, `Order`, `Operator` and `Reissue` only. These are the bounds of `formal/spec`.

Mutations. Each switches one rule off (`Off`) on the scenario where it matters. Each must be violated.

| Config | Rule off | Scenario | Property violated | States when found |
|---|---|---|---|---|
| `Mut_A1` | a finished case shows only its sealed run | one case, 3 changes of x | `CaseSealOwns` | 473 |
| `Mut_A2` | only an accepted run is completed | `Tree` | `WithdrawalDecided` | 442 |
| `Mut_A4` | a finished case exists and is settled whatever its parent declares (DD16) | `Tree` | `SealedRunIsLive` | 671 |
| `Mut_B1` | the absent seal read stays live | one case with step S, 3 changes of y | `StepSealRespected` | 264 |
| `Mut_B2` | one Settler handler per case | the same | `StepSealRespected` | 921 |
| `Mut_C1` | the undo wait | `Tree` | `NoUndoWhileUndecided` | 4,959 |
| `Mut_C2` | the undo order reads the stored table | `Order` | `UndoNewestFirst` | 148,399 |
| `Mut_C3` | the undo wait covers the parents of a declarer (DD4) | `Order` | `NoUndoWhileUndecided` | 18,313 |
| `Mut_D1` | a conflict counts what every case wants, valid or not | `Tree` | `NoContestedCommit` | 844 |
| `Mut_D2` | a case whose latest run names nothing for a key wants what it holds (DD5) | `Tree` | `NoContestedCommit` | 844 |
| `Mut_H` | only an effect a standing run names is admissible (K4) | `Tree` | `NoHeldCommit` | 4 |
| `Mut_K` | the key is a lock (K5.4) | `Tree` | `KeyExclusive` | 1,690 |
| `Mut_F1` | a failed effect yields its key to its reissue | `Await`, no input change | `EntitledIsAdmitted` | 152 |
| `Mut_F2` | a retry reads `admissible` like a first request | `Tree` | `NoStaleRetry` | 226 |
| `Mut_F3` | the count is not read before an uncertain effect is sent again | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 1,066 |
| `Mut_F6` | the durable `retryable` row | `Tree` | `UnknownIsHonest` | 499 |
| `Mut_F8` | an unknown effect yields its key to its reissue (DD13) | `Await`, no input change | `EntitledIsAdmitted` | 1,268 |
| `Mut_F9` | only an idle effect is admissible (DD6) | `Await`, no input change, one resolution | `GivenUpIsDead` | 125 |
| `Mut_F10` | a key is yielded to the reissue alone (DD13) | `Reissue` | `UnknownReissueIsChosen` | 17,771 |
| `Mut_U` | a refusal after an uncertain attempt ends the effect `unknown` (DD20) | `Tree` | `OutcomeTruth` | 1,265 |
| `Mut_W` | an uncertain effect is sent again only inside its window (DD10) | `Tree` | `NonIdemAppliedOnce` | 257 |
| `Mut_UR` | a `retryable` refusal of an undo is retried (DD15) | `Tree` | `RetryableIsRetried` | 4,965 |
| `Mut_UF2` | a retry of an undo reads `admissible` (DD15) | `Tree` | `NoStaleRetry` | 12,924 |
| `Mut_UF3` | the count is not read before an uncertain undo is sent again (DD15) | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 9,586 |
| `Mut_UF6` | the durable `retryable` row of an undo (DD15) | `Tree` | `UnknownIsHonest` | 28,303 |

With F9 off and no resolution the failed effect is still kept out, by the conflict rule: it contends with its own reissue. The state test of DD6 is what keeps it out once an operator resolved the key in its favor.

A3, E1, F4, F5 and F7 have no mutation. A3 needs an effect declared in a sealed scope, which the spec does not have, and is proved in Lean. E1 is the Lean result on the recursion. F4 and F5 are excluded by the shape of the gate steps (K5.5), and F7 by assumption H5.

Witnesses. `./wit.sh Tree W_Compensated ...` checks that a config reaches a behavior. Each line of the table is reached.

| Config | Witness | The config reaches | Result |
|---|---|---|---|
| `Tree` | `W_Compensated` | a compensated effect | reached, trace of 12 states |
| `Tree` | `W_TwoCompensated` | two compensated effects | reached, trace of 23 states |
| `Tree` | `W_ChildSealed` | a sealed child | reached, trace of 8 states |
| `Tree` | `W_Unknown` | an `unknown` effect | reached, trace of 6 states |
| `Tree` | `W_Failed` | a `failed` effect | reached, trace of 6 states |
| `Tree` | `W_RetryDropped` | an effect idle between two attempts that is no longer wanted | reached, trace of 6 states |
| `Tree` | `W_Retried` | an effect attempted again after a `retryable` refusal | reached, trace of 6 states |
| `Tree` | `W_Resent` | an uncertain effect that is sent again and confirms | reached, trace of 10 states |
| `Tree` | `W_RefusedUncertain` | a `retryable` refusal that leaves an effect uncertain | reached, trace of 10 states |
| `Tree` | `W_Maintained` | a deleted run | reached, trace of 10 states |
| `Tree` | `W_UndoWithdrawn` | an idle undo that stops being admissible before its first request | reached, trace of 11 states |
| `Tree` | `W_ConflictSeen` | a contended effect | reached, trace of 9 states |
| `Tree` | `W_UndoWaits` | an undo that waits | reached, trace of 11 states |
| `Tree` | `W_HeldOwned` | a held confirmed effect | reached, trace of 6 states |
| `Tree` | `W_Unsettled` | an unsettled child | reached, trace of 5 states |
| `Tree` | `W_UndoRetried` | an undo attempted again after a `retryable` refusal | reached, trace of 13 states |
| `Tree` | `W_UndoRetriedDone` | an undo that confirms on a later attempt | reached, trace of 14 states |
| `Tree` | `W_UndoRetryWithdrawn` | an undo between two attempts that stops being admissible | reached, trace of 13 states |
| `Tree` | `W_UndoFailed` | an undo that ends `failed` | reached, trace of 12 states |
| `Tree` | `W_UndoUnknown` | an undo that ends `unknown` | reached, trace of 14 states |
| `Tree` | `W_UndoResent` | an uncertain undo that is sent again and confirms | reached, trace of 14 states |
| `Tree` | `W_FinishedDropped` | a finished child that its parent dropped by an accepted run, its effect still confirmed | reached, trace of 15 states |
| `Await` | `W_FailedReissued` | a confirmed reissue of a failed effect | reached, trace of 13 states |
| `Await` | `W_UnknownReissued` | a confirmed reissue of an `unknown` effect | reached, trace of 13 states |
| `Await` | `W_BothWritten` | an effect and its reissue that both wrote | reached, trace of 13 states |
| `Reissue` | `W_FailedReissued` | a confirmed reissue of a failed effect | reached, trace of 11 states |
| `Reissue` | `W_UnknownReissued` | a confirmed reissue of an `unknown` effect | reached, trace of 13 states |
| `Reissue` | `W_ConflictSeen` | a contended effect | reached, trace of 7 states |
| `Reissue` | `W_Resolved` | a resolution | reached, trace of 3 states |
| `Step` | `W_StepSealed` | a sealed step | reached, trace of 6 states |
| `Step` | `W_ParentSealed` | a sealed case | reached, trace of 5 states |
| `Operator` | `W_Resolved` | a resolution | reached, trace of 2 states |
| `Operator` | `W_UndoFailed` | a failed undo | reached, trace of 12 states |
| `Order` | `W_TwoCompensated` | two compensated effects | reached, trace of 18 states |
| `Order` | `W_UndoWaits` | an undo that waits | reached, trace of 12 states |
| `Order` | `W_UndoUnknown` | an `unknown` undo | reached, trace of 16 states |
| `Order` | `W_UndoRetryWithdrawn` | an undo between two attempts that stops being admissible | reached, trace of 15 states |
| `Pend` | `W_Unsettled` | an unsettled child | reached, trace of 5 states |
| `Pend` | `W_ChildSealed` | a sealed child | reached, trace of 8 states |
| `Pend` | `W_Compensated` | a compensated effect | reached, trace of 13 states |

So the properties are not vacuous over those behaviors.

Files: `Model.tla` is the spec. `mk.sh` writes the `.cfg` files, one entry per config. `check.sh` runs TLC on the named configs, or on all, and prints one line each. Run:

```
cd formal/simplify/gate && ./mk.sh && ./check.sh
./check.sh Tree Mut_A2
```

A `Mut_` config reports `VIOLATED`, which is the wanted result.

### Lean: `Model.lean`

Lean 4.31.0, core only. `./check-lean.sh` compiles the five record files of `formal/lean` to `.build/` here and checks `Model.lean` against them. 45 theorems. No `sorry`. Axioms: `propext`, `Quot.sound` and `Classical.choice`, the three of Lean core, and no other.

| Theorem | Statement |
|---|---|
| `sealed_owning`, `sealed_owns` | A finished case's owning run is its sealed run, and it owns what that run names. |
| `sealed_effect_not_orphan` | No effect of a sealed run is an orphan. |
| `finished_exists` | A finished case exists whatever its parent declares or records (DD16). |
| `late_record_invisible` | Recording a run for a finished case changes nothing the engine reads. |
| `unaccepted_orphans_nothing` | No effect becomes an orphan when any case records a run without acceptance. |
| `orphan_only_if_decided` | An orphan a visible run names was omitted by a newer done and accepted run and every run after. |
| `wanted_has_standing_owner`, `held_never_wanted` | The gate's ownership conjuncts need a settled case whose latest run names the effect, did not fail and is not rolled back. |
| `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `no_undo_while_asker_undecided`, `decided_latest` | The undo wait, for declarers, parents and any depth. |
| `undo_newest_first`, `undo_one_at_a_time` | The undo order over the stored table. |
| `maintenance_invisible` | Deleting the runs older than a completed run changes `owned`, `cases`, `settled`, `orphaned` and `decided` not at all. |
| `wants_latest`, `wants_held`, `uncontested_safe` | The conflict rule of DD5. |
| `key_not_taken_from_wanted` | An effect that passes the conflict conjunct while a case wants another idle version of its key is the operator's choice (DD19). |
| `final_never_admissible`, `admissible_key_free` | The key as a lock. Only an idle effect is admissible. |
| `gave_up_blocks`, `gave_up_keeps_key`, `not_reissue_blocked`, `reissue_admissible` | The reissue rule of DD13. A `failed` or an `unknown` effect keeps its key against every effect but its validly declared reissue, and that reissue is admissible. |
| `attempt_needs_admissible`, `stale_attempt_stays_idle` | The attempt step for an idle effect: an `attempting` row needs `admissible`, first request and retry alike, and an effect that is not admissible stays idle. |
| `uncertain_needs_window`, `attempt_keeps_final` | The attempt step for an uncertain effect reads the window alone, and the step changes no other state. |
| `unknown_needs_dirty`, `dirty_never_failed_nor_idle`, `retryable_is_retried` | The send step: the row a refusal writes, by clean or dirty and by an attempt left or not. |
| `undo_retry_waits`, `undo_retry_newest_first` | What the attempt step gives an undo (DD15): no `attempting` row for an idle undo while an asker is undecided or out of the undo order. |
| `seal_is_final`, `cases_converges` | Restated from `Kernel.lean` and `Recursion.lean`. |

## 11. What the model does not guarantee

- **The residue after a read.** An `attempting` row, a seal and an acceptance each stand on a read. A change committed after the read does not stop the write that follows, and a change after an `attempting` row does not stop its request. An undo whose request started before a case owns its target again runs to its end.
- **First through the gate.** A version that does not exist yet cannot contend. Of two versions declared at different times, the first to get its `attempting` row takes the key.
- **Liveness under hold.** A case that stays pending, failed or rolled back keeps what it holds, keeps a contended key contended, and keeps the undos of what it asked for waiting. This includes a case that waits on an approval unrelated to the effect, and a parent of a child that was dropped. L5 and L6 state exactly what is admitted and undone.
- **One write per key after the reissue of an `unknown` effect.** The effect and its reissue may both have written. The operator who decides the reissue accepts that (H9, DD13).
- **An undo that ends `failed` or `unknown`.** Its target stays `confirmed` and keeps its key. An `unknown` undo may have written, so the target may be undone at its system while the outbox says `confirmed`. An operator decides from `stuck_compensations`.
- **An uncertain undo is sent again.** An undo whose attempt is uncertain is sent again inside its window even when a case owns its target again. It may have run, so the gate finishes it (K5.1).
- **A fresh budget of attempts.** `max_attempts` bounds the requests of an effect over its whole life. An effect that was refused, dropped and declared again does not start a new count.
- **An empty window at least once.** A crash between the `attempting` row and the request cannot be told from one after it. A `NotIdempotent` effect ends `unknown`.
- **Atomic effects.** The effects of one run do not commit together.
- **Several runtimes.** Every property assumes H2.
