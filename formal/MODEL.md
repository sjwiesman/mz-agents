# The mz-agents execution model

This is the definition of the execution model the engine is built to. It folds every fix of `docs/reviews/2026-11-11-paper/proof-findings.md` into one design. Three artifacts check it:

- `formal/spec/Model.tla`: the dynamic rules, checked by TLC, safety and liveness together.
- `formal/lean/Model.lean`: the static rules, proved for every state.
- This file: the definition, the design decisions, the open questions and the refinement map.

The models under `formal/tla/` and the other files under `formal/lean/` are the record of the bugs. They describe the engine as written and are unchanged.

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
| **Outbox** | `state[e]` for each effect: `none`, `admitted`, `released`, `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated`. `attempts[e]` counts the `attempting` rows since the last `released` row. The idempotency window of `e` opens at the first of those rows. |
| **Resolutions** | `resolution[key]` is the effect an operator chose for a contested key. |
| **Requests** | A model call, a tool call or an approval is a read of a `result:` key plus a ledger row. An answer is a write to that key. |
| **Time** | The logical clock of Materialize. No rule compares it with a process clock. |
| **Runtime memory** | The snapshot of an invocation in flight. The verdict of a Settler recheck. For each effect, whether this process wrote its newest `attempting` row and has not yet sent the request. A crash erases all three. |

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
| `cases` | A root, a finished case, or a child that an owning run of a case in `cases` declares. Derived undo and handler cases are roots. |
| `owned(c)` | For `c` in `cases`: the effects and children the runs of `owning(c)` declare, in the body or in a sealed scope the run reaches. |
| `stands(c)` | `c` is in `cases` and settled, and `latest(c)` is neither failed nor rolled back. |
| `settled(c)` | A root, a finished case, or a child that `latest(p)` declares for a parent `p` that stands. |
| `valid(e)` | `latest(c)` names `e` for some `c` that stands. |
| `wants(c, k)` | The effects of key `k` that `latest(c)` names. When it names none: the effects of key `k` in `owned(c)`. |
| `contended(e)` | Some case in `cases` wants another effect of `e`'s key whose state is `none` or `released`. |
| `conflict(e)` | The key has a resolution that is not `e`, or it has none and `e` is contended. |
| `holds(f)` | `state[f]` is not `none`, `released` or `compensated`, and not (`failed` while a valid effect is declared as the reissue of `f`). |
| `admissible(e)` | `state[e]` is not final and not `compensated`, `valid(e)`, not `conflict(e)`, and no pause, check, budget or settle window blocks it. |
| `eligible(e)` | `admissible(e)`, `state[e]` is `none` or `released`, and no effect holds its key. |
| `orphaned(e)` | `state[e]` is `admitted`, `attempting`, `retryable` or `confirmed`, `e` compensates nothing, and no case in `cases` owns it. |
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

**K3 Own.** A case owns what the runs of `owning(c)` declare. A completed run withdraws what it omits. Any other run holds it: a pending run, a failed run, and a done run that no recheck has accepted (A2). A finished case owns exactly what its sealed run declared, whatever was recorded after the seal (A1).

**K4 Hold.** Nothing commits for a case that does not stand. A commit is an admission, a request shown to a person, a seal, an acceptance, or the admission of an undo. Each commit is taken at a recheck that reads `stands`, in a transaction strictly after the run was recorded. An undo also waits until every case that asked for its target, itself or through a child, and still exists, is decided (C1). An effect declared in a sealed scope commits under the same rule as one declared in the body (A3).

**K5 Gate.** An effect commits once under its key.

1. *Reserve.* The handler of a key writes `admitted` for an eligible effect. The row takes the key.
2. *Recheck.* In a strictly later transaction the handler reads `admissible(e)` and that no other effect holds the key. If both hold it writes the first `attempting` row, else `released`.
3. *Attempt.* The request is sent after its `attempting` row. `ok` writes `confirmed` with the result. `permanent` writes `failed`. `retryable` with an attempt left writes `retryable` (F6), else `failed`. After an uncertain attempt of the effect, a `retryable` refusal with an attempt left leaves it uncertain (step 5), and any other refusal ends it `unknown`, not `failed`.
4. *Retry.* Before a retry from `retryable` the handler reads `admissible(e)`. If it does not hold, it writes `released` (F2). `attempts` restarts after a release (F2).
5. *Uncertain attempt.* An `attempting` effect whose request this process did not send, or whose response was lost, is uncertain. An `Idempotent` effect inside its window is sent again with the same key, whatever its attempt count (F3). The window check uses `ttl` minus the request timeout (F7). Any other uncertain effect is written `unknown`.
6. *Lock.* A final state keeps the key. `compensated` frees it. A `failed` effect gives it up while a valid run declares its reissue (F1). An effect that has been through the gate is never eligible again.
7. *One handler.* One handler works on a key at a time, and every step reads the outbox state it acts on while it holds the key's in-process lock (F4, F5). Recovery and the sweep are the same steps, started from whatever the outbox says.

**K6 Compensate.** A committed effect that no case owns is an orphan. An orphan with a declared undo gets an undo case while `undo_case` holds. The undo is an effect: it passes reserve and recheck, and its recheck reads `undo_admissible`. When it confirms, the same transaction writes `compensated` for its target. An undo that fails leaves its target confirmed with its key, and nothing retries it. Orphans one case declared are undone newest confirmed first, and the order reads `effect_declarers`, which maintenance does not delete (C2).

**K7 Settle.** One Settler handler per case (B2) takes one of three jobs, each a recheck followed by a write.

- *Accept.* Recheck `acceptable(c)` for the latest run, then write its acceptance row.
- *Case seal.* Recheck `sealable(c, '')`, then write `sealed` with the run and its output. The case seal accepts its run. It is permanent.
- *Scope seal.* Recheck `sealable(c, S)`, then write `sealed` with the run and the scope's output.

The recheck is in a transaction strictly after the one that recorded the run. The verdict is held in memory and dies with the process. No `reserved` row exists.

**K8 Time.** Every stamp a view compares comes from the logical clock, and stamp order is commit order for the rows of one case, one scope and one effect (assumption H6).

**Maintenance.** Maintenance deletes stale runs with their reads and declarations. It deletes no row of the declarer tables, `accepted`, the outbox or the seals of an unarchived case.

**Recovery.** A restart runs the loops. Nothing else is needed: an invocation in flight recorded nothing, a Settler verdict in memory wrote nothing, and every outbox state names its next step. `admitted` goes to the recheck with its reservation intact. `retryable` goes to the retry recheck. `attempting` is uncertain and follows K5.5.

## 5. Properties

S is safety, L is liveness. "TLC" names the property in `Model.tla`. "Lean" names the theorem in `Model.lean` or the record file it restates.

### Seals

| # | Kind | Property | Checked |
|---|---|---|---|
| S1 | S | **SealFinal.** A seal, once written, never changes. | TLC `SealFinal`. Lean `seal_is_final` |
| S2 | S | **CaseSealOwns.** The owning run of a finished case is its sealed run and no other. | TLC. Lean `sealed_owning` |
| S3 | S | **SealedEffectsKept.** No effect of a sealed run is an orphan. | TLC. Lean `sealed_effect_not_orphan`, `late_record_invisible` |
| S4 | S | **SealedRunIsLive.** The effects that may commit for a finished case are exactly those of its sealed run. | TLC |
| S5 | S | **NoLateOwner.** A run recorded after a seal it does not agree with never stands. | TLC |
| S6 | S | **StepSealRespected.** The run that stands for a case computed with the sealed output of each of its sealed steps. | TLC |
| S7 | S | **SealedWasValid.** A case seal names a run that was, at some instant after its record, the latest run, done, current, and of a settled case. | TLC |

### Ownership and hold

| # | Kind | Property | Checked |
|---|---|---|---|
| O1 | S | **AcceptedWasValid.** The same as S7 for every accepted run. | TLC |
| O2 | S | **WithdrawalDecided.** If an effect is an orphan and a case that exists declared it, a run of that case that was valid omits it, and so does every later run. | TLC. Lean `orphan_only_if_decided`, `unaccepted_orphans_nothing` |
| O3 | S | **ChildDropDecided.** A child that was declared and no longer exists was dropped by a run of its parent that was valid, and by every later run. | TLC |
| O4 | S | **NoHeldCommit.** An effect passes its recheck only if the newest run of a settled case names it, is current and did not fail. | TLC. Lean `wanted_has_standing_owner`, `held_never_wanted` |
| O5 | S | **NoUndoWhileUndecided.** An undo passes its recheck only if every case that asked for its target and still exists is decided. | TLC. Lean `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides` |

### Gate

| # | Kind | Property | Checked |
|---|---|---|---|
| G1 | S | **AppliedIsRecorded.** A write happened at a target only for an effect the outbox records as attempted. | TLC |
| G2 | S | **NonIdemAppliedOnce.** The write of a `NotIdempotent` effect happens at most once. | TLC |
| G3 | S | **IdemAppliedOnce.** The write of an `Idempotent` effect happens at most once, under H5. | TLC |
| G4 | S | **KeyExclusive.** At most one effect of a key is `admitted`, `attempting`, `retryable`, `confirmed` or `unknown`. | TLC. Lean `eligible_key_free` |
| G5 | S | **OneWritePerKey.** Of the effects of one key, at most one is written and not compensated. | TLC |
| G6 | S | **OutcomeTruth.** A `confirmed` or `compensated` effect was written. A `failed` effect was not. | TLC |
| G7 | S | **FinalIsStable.** `failed`, `unknown` and `compensated` never change. `confirmed` changes only to `compensated`. | TLC. Lean `final_never_eligible` |
| G8 | S | **UnknownIsHonest.** An effect is `unknown` only after an attempt whose outcome the runtime did not see as clean. | TLC |
| G9 | S | **IdemFinalWasSent.** An `Idempotent` effect is final only after a request for it was sent, or its window closed. | TLC |
| G10 | S | **NoStaleRetry, NoStaleResume.** No request is sent for an effect that the runtime knows did not run and that is no longer admissible. | TLC |
| G11 | S | **NoContestedCommit.** An effect passes its recheck only if no case that exists wants another version of its key that has not been through the gate, or an operator chose it. | TLC. Lean `uncontested_safe`, `wants_latest` |

### Compensation and maintenance

| # | Kind | Property | Checked |
|---|---|---|---|
| U1 | S | **UndoNewestFirst.** An undo passes its recheck only if no orphan that one case declared with its target is in flight or was confirmed later. | TLC. Lean `undo_newest_first`, `undo_one_at_a_time` |
| U2 | S | **UndoOnlyConfirmed.** Only a confirmed effect is undone, and it is compensated at most once. | TLC |
| M1 | S | **MaintenanceInvisible.** Deleting a stale run changes no derived relation. | TLC. Lean `maintenance_invisible`, `Undo.maintenance_keeps_cases` |
| R1 | S | **Convergence of `cases`.** Under H7 the recursion has one fixpoint, reached in a number of rounds bounded by the nesting depth. | Lean `cases_converges` |

Recovery has no property of its own: every property above is checked with crashes at every step.

### Liveness

All under H8. TLC checks each as "eventually always", after the bounded environment has gone quiet.

| # | Kind | Property | Checked |
|---|---|---|---|
| L1 | L | **Converges.** Every loop runs out of work: no invocation, recheck, reservation, attempt or undo stays offered or in flight. | TLC |
| L2 | L | **Reactive.** The newest run of every unfinished case that exists becomes current. | TLC |
| L3 | L | **DoneIsDecided.** A done, current run of a settled case is accepted, and its case is sealed if it asked to end. A run that executed a step afresh and agrees with the seal another run's execution got is re-run once first (K2), so the property is stated for a case that has a run left under the model's bound. | TLC |
| L4 | L | **Settles.** No effect stays `admitted`, `attempting` or `retryable`. | TLC |
| L5 | L | **EntitledIsAdmitted.** An effect that is valid, uncontested, and whose key is free or held only by the failed effect it reissues, is admitted. | TLC. Lean `reissue_eligible` |
| L6 | L | **OrphanIsUndone.** An orphan with an undo whose askers are decided is compensated, unless its undo failed. | TLC |

## 6. Design decisions

Each is a place where fixes from separate models overlap, conflict, or leave a choice.

**DD1. A finished case is its sealed run, and the seal is its acceptance (A1 with A2).** Under A2 alone a run recorded after the seal is a newer, unaccepted run. It withdraws nothing, but it becomes the latest run, so every declaration of the sealed run turns held and nothing of the finished case commits. Under A1 alone a done run of an unfinished case still withdraws when it is recorded invalid. Both are needed, and they meet in one definition: `visible` drops every run of a finished case but the sealed one, and `completed` is "done and accepted" where the case seal counts as the acceptance. No run of a finished case other than the sealed run is ever read, so the question of accepting it does not arise.

**DD2. `settled` does not read acceptance. Acceptance reads `settled`.** A child is settled when the latest run of its standing parent declares it. That run may be pending: a parent that awaits its child must settle it, or neither ever finishes. So settled cannot require an accepted parent run. Acceptance needs a settled case, which keeps the Lean result that an unsettled child withdraws nothing. The dependency runs one way and adds no cycle to the views.

**DD3. Three levels of commitment, one predicate each.** `stands(c)` gates admissions, approvals, seals and acceptance. `completed(r)` gates withdrawal. `decided(c)` gates undo. A pending run may commit effects, because awaiting an outcome is how a body waits. It may not withdraw. A done run withdraws once accepted. An undo needs the case's *current* latest run to be accepted and valid, so an accepted withdrawal whose inputs have since changed waits for the re-run.

**DD4. The undo wait covers parents (extends C1).** The proposal held an undo while a live declarer of its target was unsettled or rolled back. A child that an accepted parent run dropped is no longer live, so the proposal let the undo run while that parent was re-deciding. The wait now covers `askers(e)`: the declarers and, through the stored table `case_declarers`, every case that declared one of them. The closure reads stored tables only, so it is positive recursion. The wait is a conjunct of the gate and adds no edge to the recursion of `cases`.

**DD5. A conflict counts what each case wants, not everything it owns (D1 with K3, A2 and F1).** Counting every owned declaration, as proposed, deadlocks a case against itself. A pending run that changes a version of an effect it awaits holds the old version, since only an accepted run withdraws, and a pending run is never accepted. The old and the new version then contend forever. The same happens to a reissue, whose run declares the failed effect and its reissue together. The rule: a case contends with what its latest run names for the key, and only when that run names nothing for the key, with what it holds. A version contends only while its state is `none` or `released`. Once a version is through the gate, the key's lock decides. The property the Lean file proves for the proposal still holds: admission does not depend on the validity of another case's runs.

**DD6. An effect that has been through the gate is never eligible again (needed by F1).** Today a final effect is kept out of `eligible` by its own claim. F1 removes the claim of a failed effect while its reissue is declared, and the run that declares the reissue also declares the failed effect. Without an explicit state test the failed effect is offered again. `eligible` therefore requires `state[e]` to be `none` or `released`.

**DD7. No reservation for a case seal.** With one runtime and one Settler handler per case, the `reserved` row excludes nobody. It creates the one stuck state a seal can have: a handler that fails after writing it leaves the case out of the seal queue until a restart. The intended model has no `reserved` and no seal recovery. The recheck must still be strictly later than the run's record, which any read after the record is.

**DD8. The gate handler is a state machine over the outbox (F4 with F5).** Both bugs come from a second code path, recovery and the sweep, that acts on a row it read earlier. The intended model has one path. Each step reads the state it acts on under the key's in-process lock, and recovery is the handler started at whatever state the outbox holds. A reservation found at a restart is rechecked, never released and reserved again, so the key is never free in between. With one runtime the owner token carries no rule.

**DD9. The attempt count bounds clean retries. The window bounds uncertain re-sends (F3 with F6).** A clean refusal is durable as `retryable` and counts toward `max_attempts`. An uncertain `Idempotent` attempt is sent again inside its window whatever the count, because the alternative is `unknown` for an effect that was never sent. A refusal after an uncertain attempt uses the count, and ends `unknown`, not `failed`.

**DD10. The window and the count restart at a release.** A release after an attempt happens only when every attempt since the last release was refused cleanly, so the target has seen no write. Counting and timing from the first `attempting` row since the last release is therefore safe, and without it a released and re-admitted effect reads its old rows as a crashed attempt.

**DD11. Acceptance is a job of the Settler.** It has the same shape as a seal, a recheck and a write, and the same reader, the ownership views. Running it in the per-case handler gives B2 for free: an acceptance, a case seal and a scope seal of one case never overlap.

**DD12. A scope seal requires a settled case.** K4 lists a seal as a commit. The step arm of `sealable` as written checks only the scope's reads. The intended arm adds `settled`. It does not add "the whole run is valid", since a step is fixed by its own reads.

## 7. Open questions

1. **Parents in the undo wait (DD4).** The stricter rule costs liveness: while a parent is pending, no effect a dropped child committed is undone. If the weaker rule of the proposal is preferred, O5 quantifies over declarers only and `case_declarers` is not needed.
2. **Is `decided` too strong for undo (DD3)?** It asks for an accepted latest run. A case that withdrew an effect and then waits on an unrelated approval blocks the undo until that run completes. The paper's 6.2 reads this way ("pending, failed or invalid"). The alternative is "the latest run is not rolled back and its case is settled".
3. **Drop `reserved` (DD7)?** It is the right call for one runtime. A future design with several runtimes needs an ownership protocol for seals, and the Sealer model shows the existing reservation is not one.
4. **May an `unknown` effect be reissued?** The model keeps its key forever, as the Gate model did.
5. **`on_conflict="first"`.** The policy orders `wants` by `ready_at`. The Lean result `fixed_first_safe` carries over to the pool of DD5. TLC does not check it, because the spec has no clock.
6. **Should a clean `retryable` outcome of an undo retry?** The spec gives an undo one attempt that succeeds or fails.
7. **A finished child keeps its effects when its parent drops it.** This follows from "the case seal is a root". If a parent's withdrawal should reach a finished child, `cases` needs a different rule and S3 a different statement.
8. **Should the Invoker read `due` in its read transaction?** Safety does not need it (config `Stale`). It saves runs that would be recorded rolled back or unread.

## 8. The counterexamples of the record models

Each is unreachable in `Model.tla`. The mutation configs switch one rule off and show the property fail.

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
  3. Optional: `Invoker.run` reads `due` for its case in the read transaction and records nothing when the case is not due.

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
  2. New view `undo_waits`: the effects whose askers include a case in `cases` that is unsettled, in `rollback`, or whose latest run has no acceptance. Askers are the positive closure of `effect_declarers` through `case_declarers`. `admissible` excludes an effect with `compensates = e` while `e` is in `undo_waits`.
  3. The scope arms of `sealable` exclude unsettled cases.

### K5 Gate

- **Tables.** `outbox`, with the new state `retryable`. `conflict_resolutions`.
- **Views.** `outbox_heads`, `effect_state`, `key_holders`, `claims`, `versions`, `candidates`, `blocked_commits`, `admissible`, `eligible`, `stuck_effects`. New: `wanted_versions`.
- **Loop.** `Effects.handle`, `_admit`, `_recheck`, `execute`, `recover`, `sweep` in `rt/effects.py`.
- **Changes.**
  1. `wanted_versions`: per case and key, the effects its latest run names, else the effects it owns, left out once their state is past `released`. The `first` arm of `candidates` and the `conflict` arm of `blocked_commits` read it. `versions` stays over `valid_intents`.
  2. `claims` and `key_holders` leave out a `failed` effect while a valid run declares an effect of the same key with a higher issue. The intent row carries the issue.
  3. `eligible` requires the effect's state to be absent or `released`.
  4. `execute` writes a `retryable` row after a clean refusal with an attempt left. `effect_state`, `orphans`, `stuck_effects` and the tie-breaks treat it like `attempting`.
  5. `execute` reads `admissible` before a retry from `retryable` and writes `released` when it fails.
  6. `_ATTEMPTS_SQL` counts `attempting` rows since the last `released` row, and the window starts at the first of them.
  7. `execute` grants a resumed `Idempotent` effect one attempt inside its window, and compares the window against `ttl` minus the client timeout.
  8. Split `_admit` after its reservation. `_recover_one` sends an `admitted` effect straight to the recheck and writes no `released` row first.
  9. `_adopt` reads the effect's state again after `_live.add` and goes on only from that state.

### K6 Compensate

- **Views.** `orphaned` and the `undo:` and revisit arms inside `cases`, `orphans`, `stuck_compensations`.
- **Loop.** The undo case is an ordinary case. Its effect passes `Effects` like any other, and `_confirm` writes the two rows in one transaction.
- **Changes.**
  1. The `undo:` arm joins the table `effect_declarers`.
  2. `cases` gets `ERROR AT RECURSION LIMIT`.
  3. The SDK raises `UsageError` when a revisit handler declares an effect ID from its `Revisit`.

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
  2. `Runtime.run` starts the loops. `Effects.recover` becomes one pass of the sweep with no age bound.

## 10. What is checked

### TLA+: `formal/spec/Model.tla`

Two cases, a root P and a child C that P declares. Bodies are functions of their snapshot and are set per config: which effects each declares for each input value, on which input P declares C, which effect a body awaits, whether a failed awaited effect is reissued, whether a case stays open, and whether P has a step. Effects `f`, `e` and `r` share one key and `e2` has its own. `r` is the reissue of `e`.

The spec covers, in one transition system: input changes. Invocations that snapshot and record later. Revalidation and rollback, through inputs, outcomes and the step seal. Acceptance, case seals and a step seal through one Settler handler per case. Ownership with withdraw and hold across parent and child. The gate with reserve and recheck, keys, conflicts and an operator's resolution. Attempts with clean refusals, lost responses, retries, the idempotency classes and the window. Undo with its wait and its order. Maintenance as a deletion. Crash and restart.

**What the TLA+ spec abstracts.**

- One statement is one step. A read followed by a write that depends on nothing else is one step where a change between the two has the same effect as a change after the write: reserve, the gate's recheck with its `attempting` or `released` row, the retry recheck, and the request with the row that records its answer. A crash between a request and its row is the "lost" outcome.
- The outbox is its newest state per effect with the attempt count. Insert-only history is not kept.
- The gate's one-handler rule (K5.7) is built into the steps. The spec does not model a second task that acts on a stale row.
- The window check and the request of a re-send are one step, which is H5 with its slack.
- The undo effect has one attempt.
- No clock: no settle window, timers, budgets or `first` policy. No pauses and checks. Each only removes admissions.
- Not modelled: loops and checkpoints, nested scopes, effects declared in a sealed scope, voiding, cancellation, retained children, approvals and model calls (an answer is an input change), revisit handlers, a child's result read by its parent, more than one child, depth above one.

**Fairness.** Weak fairness of each loop: the Invoker's read and its record per case, the Settler per case, the gate per effect, the undo per effect, and the restart. Input changes, window expiry, crashes, lost responses, operator resolutions and maintenance are not fair. They stop at their bounds.

**Results.**

A scenario sets the two bodies. Every config runs the one spec with every rule on.

| Config | Scenario |
|---|---|
| `Tree` | P declares `f` when x is 0 and the child C when x is 1. C declares `e`, on the key of `f`, when z is 0. P stays open, C ends. It exercises conflict, withdrawal, undo, and a child dropped and declared again. |
| `Await` | C declares `e` and awaits its outcome. A failed `e` is reissued as `r`. It exercises pending and failed runs, outcome keys, and the reissue. |
| `Order` | C declares `e` and `e2`, on two keys. Both cases stay open. It exercises the undo order. |
| `Step` | P has step S and declares `f`. P ends. It exercises the step seal, the case seal and acceptance. |
| `Pend` | P declares `f` and C together and awaits `f`. C declares `e2`. It exercises a child settled by a pending parent. |
| `Operator` | `Tree` where an operator may resolve the conflict and an undo may fail. |
| `Deep` | `Tree` with more input changes, runs and crashes. |
| `Stale` | `Tree` where an invocation may start for a case that is not due. |
| `Full` | Every feature at once: the step, `f` and `e` on one key, `e2`, the child, the await and the reissue. |

"All 34" is the 25 invariants and 3 action properties of section 5 (safety) and the 6 liveness properties, checked in one TLC run. "Safety 28" leaves the liveness properties out. Bounds: input changes over the named keys, runs per case, crashes, `max_attempts`, lost responses, failed undos, operator resolutions.

| Config | Input changes | Runs | Crashes | Attempts | Lost | Undo fails | Resolutions | Properties | Result | States | Depth |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `Tree` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | all 34 | holds | 311,340 | 41 |
| `Await` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | all 34 | holds | 597,658 | 40 |
| `Order` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | all 34 | holds | 1,935,207 | 40 |
| `Step` | 3 over x, y | 3 | 1 | 2 | 1 | 0 | 0 | all 34 | holds | 1,167,248 | 31 |
| `Pend` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | all 34 | holds | 1,625,834 | 41 |
| `Operator` | 2 over x, z | 3 | 0 | 2 | 1 | 1 | 1 | all 34 | holds | 408,479 | 40 |
| `Deep` | 3 over x, z | 4 | 2 | 2 | 1 | 0 | 0 | safety 28 | holds | 6,572,065 | 49 |
| `Stale` | 2 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | safety 28 | holds | 9,700,025 | 49 |
| `Full` | 2 over x, y, z | 3 | 0 | 1 | 0 | 0 | 0 | safety 28 | holds | 5,168,093 | 51 |

`Full` was shrunk to fit. With one crash, one lost response, one failed undo and one resolution its search held 2.3 million states at depth 21 with 0.9 million queued. With only the failed undo and the resolution it held 2.9 million at depth 24 with 1 million queued. Both were stopped. The environment of `Full` therefore only changes inputs, and crashes, lost responses, failed undos and resolutions are covered by the scenario configs. `Stale` was shrunk the same way: with one crash and one lost response it held 5.5 million states with the queue still at 0.7 million after 13 minutes. The liveness properties were not checked on `Full`: that run was stopped after 8 minutes at 1.2 million of its 5.2 million states. The whole set takes about 40 minutes on 16 cores, and no config more than 10.

Mutations. Each switches one rule off (`Off`) on the scenario where it matters. Each must be violated.

| Config | Rule off | Scenario | Property violated | States when found |
|---|---|---|---|---|
| `Mut_A1` | a finished case shows only its sealed run | one case, 3 changes of x | `CaseSealOwns` | 793 |
| `Mut_A2` | only an accepted run is completed | `Tree` | `WithdrawalDecided` | 490 |
| `Mut_B1` | the absent seal read stays live | one case with step S, 3 changes of y | `StepSealRespected` | 540 |
| `Mut_B2` | one Settler handler per case | the same | `StepSealRespected` | 2,498 |
| `Mut_C1` | the undo wait | `Tree` | `NoUndoWhileUndecided` | 16,818 |
| `Mut_C2` | the undo order reads the stored table | `Order` | `UndoNewestFirst` | 378,397 |
| `Mut_D1` | a conflict counts what every case wants | `Tree` | `NoContestedCommit` | 1,619 |
| `Mut_F1` | a failed effect gives its key to its reissue | `Await`, no input change | `EntitledIsAdmitted` | 155 |
| `Mut_F2` | the retry recheck | `Tree` | `NoStaleRetry` | 554 |
| `Mut_F3` | an uncertain `Idempotent` effect is sent again whatever its count | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` | 3,786 |
| `Mut_F6` | the durable `retryable` row | `Tree` | `UnknownIsHonest` | 534 |

A3, E1, F4, F5 and F7 have no mutation. A3 needs an effect declared in a sealed scope, which the spec does not have, and is proved in Lean. E1 is the Lean result on the recursion. F4 and F5 are excluded by the shape of the gate steps (K5.7), and F7 by assumption H5.

Witnesses. `./wit.sh Tree W_Compensated ...` checks that a config reaches a behavior. On `Tree`, TLC reaches a compensated effect, two compensated effects, a sealed child, an `unknown`, a `failed` and a `released` effect, a deleted run, an undo withdrawn at its recheck, a contended effect, an undo that waits, a held confirmed effect and an unsettled child. On `Await` it reaches a confirmed reissue. On `Step` it reaches a sealed step and a sealed case. On `Operator` it reaches a resolution. On `Pend` it reaches an unsettled child, a sealed child and a compensated effect. So the properties are not vacuous over those behaviors.

Files: `Model.tla` is the spec. `mk.sh` writes the `.cfg` files, one entry per config. `check.sh` runs TLC on the named configs, or on all, and prints one line each. Run:

```
cd formal/spec && ./mk.sh && ./check.sh
./check.sh Tree Mut_A2
```

A `Mut_` config reports `VIOLATED`, which is the wanted result.

### Lean: `formal/lean/Model.lean`

Lean 4.31.0, core only. `./check.sh` in `formal/lean` compiles the five record files to `.build/` and checks `Model.lean` against them. No `sorry`. Axioms: `propext`, `Quot.sound` and, through `Conflict.fixed_hold_safe`, `Classical.choice`.

| Theorem | Statement |
|---|---|
| `sealed_owning`, `sealed_owns` | A finished case's owning run is its sealed run, and it owns what that run names. |
| `sealed_effect_not_orphan` | No effect of a sealed run is an orphan. |
| `late_record_invisible` | Recording a run for a finished case changes nothing the engine reads. |
| `unaccepted_orphans_nothing` | No effect becomes an orphan when any case records a run without acceptance. |
| `orphan_only_if_decided` | An orphan a visible run names was omitted by a newer done and accepted run and every run after. |
| `wanted_has_standing_owner`, `held_never_wanted` | The gate's ownership conjuncts need a settled case whose latest run names the effect, did not fail and is not rolled back. |
| `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `no_undo_while_asker_undecided`, `decided_latest` | The undo wait, for declarers, parents and any depth. |
| `undo_newest_first`, `undo_one_at_a_time` | The undo order over the stored table. |
| `maintenance_invisible` | Deleting the runs older than a completed run changes `owned`, `cases`, `settled`, `orphaned` and `decided` not at all. |
| `wants_latest`, `wants_held`, `uncontested_safe` | The conflict rule of DD5. |
| `final_never_eligible`, `eligible_key_free`, `failed_holds`, `reissue_eligible` | The key as a lock, with the reissue rule. |
| `seal_is_final`, `cases_converges` | Restated from `Kernel.lean` and `Recursion.lean`. |

## 11. What the model does not guarantee

- **The residue after a recheck.** An admission, an undo, a seal and an acceptance each stand on a recheck. A change committed after the recheck does not stop the write that follows. An undo admitted before a case owns its target again runs to its end.
- **First through the gate.** A version that does not exist yet cannot contend. Of two versions declared at different times, the first to pass its recheck takes the key.
- **Liveness under hold.** A case that stays pending, failed or rolled back keeps what it holds, keeps a contended key contended, and keeps the undos of what it asked for waiting. L5 and L6 state exactly what is admitted and undone.
- **`NotIdempotent` at least once.** A crash between the `attempting` row and the request cannot be told from one after it. The effect ends `unknown`.
- **Atomic effects.** The effects of one run do not commit together.
- **Several runtimes.** Every property assumes H2.
