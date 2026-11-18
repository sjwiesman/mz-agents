# The mz-agents execution model, derived from its properties

This is a definition of the execution model built from three inputs only: the scope and assumptions (section 1), the properties (section 5) and the counterexamples the model must exclude (section 8). Three artifacts check it:

- `Model.tla`: the dynamic rules, checked by TLC, safety and liveness together.
- `Model.lean`: the static rules, proved for every state, over the record files of `formal/lean/`.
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
| H6 | Every stamp a view compares comes from the logical clock of Materialize, and rows of one table that a view orders by `at` carry stamps in commit order. This holds because one runtime writes them and a write commits after every time already read. No rule compares a stamp with a process clock. |
| H7 | No handler case, undo case or descendant of one declares an effect that can be an orphan, and child nesting is acyclic. The SDK enforces the first for revisit handlers. `cases` fails with an error at a recursion limit otherwise. |
| H8 | For liveness only: every runtime loop that has work takes its next step, a dead runtime restarts, the endpoint answers, and inputs change finitely often. |
| H9 | A body declares the reissue of an `unknown` effect only after it reads an operator's decision to reissue that effect. The decision is a fact: it is never taken back. |

## 2. State

All durable state is rows of insert-only tables, except where maintenance deletes. Every row carries a stamp `at` from the logical clock.

| Name | Content |
|---|---|
| **Keys** | Every value a body can read is the current value of a key: an input row, a result, an outcome, a seal, a timer. `current(k)` is a view. An absent key has the value `NULL`. |
| **Cases** | A case is (workflow, case ID). A root case comes from a case relation or a `start` fact. A child case comes from a declaration of a parent. |
| **Runs** | `runs[c]` is the recorded runs of case `c`. A run has a version, a status (`done`, `pending`, `failed`), a flag `ends` (it asked to end the case), and its reads with the values seen and the scope each was made in. The engine reads one run per case, the latest. |
| **Declared** | `declared`: one row (case, declaration, version) for every effect, child, ended scope and request that the run of that version declared. It is written when the run is recorded and deleted only when the case is archived. |
| **Acceptance** | `accepted`: rows (case, version, ends, output), one per run the Settler accepted. `base(c)` is the version of the newest row, 0 without one. A row with `ends` is the case seal: its case is *finished*, and no row follows it. |
| **Scope seals** | `seal[c, S]` is absent or `sealed(run, output)` for a scope `S` of the body. |
| **Outbox** | `state[e]` for each effect: `none`, `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated`. An effect is *open* in `none` and `retryable`: the runtime knows it did not run. `attempts[e]` counts its `attempting` rows. The idempotency window of `e` opens at the first `attempting` row after its newest `retryable` row. An undo is an effect and has the same rows. |
| **Resolutions** | `resolution[key]` is the effect an operator chose for a contested key. |
| **Requests** | A tool call (a model is asked from a tool body) or an approval is a read of a `result:` key plus a ledger row. An answer is a write to that key. |
| **Runtime memory** | The snapshot of an invocation in flight. The verdict of a Settler check. For each effect, whether this process wrote its newest `attempting` row and has not yet sent the request. A crash erases all three. |

## 3. Derived relations

Each is a function of the state at one timestamp. `Model.lean` defines the static ones over the record files, and `Model.tla` defines all of them as operators.

| Relation | Definition |
|---|---|
| `finished(c)` | `accepted` has a row of `c` with `ends`. Its version names the *sealed run*. |
| `latest(c)` | The sealed run of a finished case, else the newest run. |
| `live_reads(c)` | The reads of `latest(c)` of an unfinished case, except those made in a sealed scope. The read of a scope's own `sealed:` key is always live: a run that read it absent matches while the scope is unsealed or sealed by this run, and no longer once another run's execution is sealed. |
| `rolled_back(c)` | Some live read of `c` differs from `current`. |
| `window(c)` | The versions from `base(c)` to `latest(c)`, both included. Without an acceptance it starts at the first run. For a finished case it is the sealed version alone. |
| `owns(c, d)` | `declared` has a row of `c` and declaration `d` with a version in `window(c)`. |
| `cases` | A root, a finished case, or a child that a case in `cases` owns. A finished case is in `cases` whatever its parent declares. Derived undo and handler cases are roots. |
| `owned(c)` | For `c` in `cases`: the effects `c` owns. |
| `settled(c)` | A root, a finished case, or a child that `latest(p)` declares for a parent `p` that stands. |
| `stands(c)` | `c` is in `cases` and settled, and `latest(c)` is neither failed nor rolled back. |
| `valid(e)` | `latest(c)` names `e` for some `c` that stands. |
| `decided(c)` | `c` is settled, `latest(c)` is not rolled back, and its version is `base(c)`. |
| `wants(c, k)` | The effects of key `k` that `latest(c)` names. When it names none: the effects of key `k` in `owned(c)`. |
| `contended(e)` | Some case in `cases` wants another effect of `e`'s key that is open. |
| `conflict(e)` | The key has a resolution that is not `e`, or it has none and `e` is contended. |
| `blocks(f, e)` | `f` is another effect of the key of `e`, `state[f]` is `attempting`, `confirmed`, `failed` or `unknown`, and not: `state[f]` is `failed` or `unknown` and `e` is declared as the reissue of `f`. |
| `orphaned(e)` | `state[e]` is `attempting` or `confirmed`, `e` compensates nothing, and no case in `cases` owns it. |
| `related(a, b)` | `declared` has rows of one case for both. |
| `undo_case(e)` | `e` is an orphan, confirmed, with a declared undo, and no related orphan with an undo is in flight or was confirmed later. |
| `askers(e)` | The cases with a row in `declared` for `e`, and every case with a row for an asker. |
| `undo_admissible(e)` | `undo_case(e)`, and every asker of `e` that is in `cases` is decided. |
| `wanted(e)` | `valid(e)` and not `conflict(e)`, and no pause, check, budget or settle window blocks it. For an undo: `undo_admissible` of its target. |
| `eligible(e)` | `e` is open, `wanted(e)`, and no effect blocks `e`. |
| `due(c)` | `c` is in `cases`, unfinished, and has no run or is rolled back. |
| `acceptable(c)` | `c` stands, is unfinished, `latest(c)` is done, and its version is not `base(c)`. |
| `sealable(c, S)` | `c` is settled and unfinished, `S` is not sealed, `latest(c)` ended `S`, and every read made in `S` or under it is current. |
| `stale(r)` | `r` is a run other than the latest run of its case. |

A declaration is *held* when it is owned and its case does not want it through a latest run that stands.

## 4. Rules

**R1 Record.** An invocation opens one read transaction, takes `read_at`, and reads every key the body needs at `read_at`. It records the run in a later write transaction: the run, its reads with the values seen, and one row of `declared` per declaration, at the run's version. The write reads nothing and is never refused. A run recorded after one of its values changed is recorded rolled back. A run recorded after its case sealed is recorded and never read.

**R2 Validate.** A run is valid while every live read of its case matches `current`. Validation never stops for an unfinished case. The engine re-runs a case in `due`. A run that executed a scope afresh is rolled back once another run's execution of that scope is sealed, and its re-run reads the seal. This holds even when the two executions agree on the output, which costs one re-run.

**R3 Settle.** One Settler handler per case takes one of two jobs, each a check followed by a write.

- *Accept.* Check `acceptable(c)` for the latest run, then write its `accepted` row with the run's `ends` flag and output. A row with `ends` is the case seal. It is permanent.
- *Scope seal.* Check `sealable(c, S)`, then write `sealed` with the run and the scope's output.

The check is in a transaction strictly after the one that recorded the run. The verdict is held in memory and dies with the process.

**R4 Own.** A case owns the declarations its runs made from its base on. An acceptance moves the base to the accepted run, which withdraws what that run and every later run omit. A run without an acceptance withdraws nothing, whatever its status: what earlier runs declared stays owned, and is held. A finished case owns exactly what its sealed run declared, whatever was recorded after the seal. A parent that drops a finished child withdraws nothing of it: the child exists, is settled and keeps the effects of its sealed run.

**R5 Hold.** Nothing commits for a case that does not stand. A commit is the first request or a retry of an effect, a request shown to a person, an acceptance, a scope seal, or a request of an undo. Each commit is taken at a check that reads `stands`, in a transaction strictly after the run was recorded. A scope seal reads `settled` and the scope's own reads in place of `stands`, since a step is fixed by its own reads. An undo also waits until every case that asked for its target, itself or through a child, and still exists, is decided. The wait holds while such a case is pending on anything, an approval that has nothing to do with the target included.

**R6 Gate.** An effect commits once under its key. One handler works on a key at a time, and every step reads the outbox state it acts on while it holds the key's in-process lock.

1. *Admit.* The handler reads `eligible(e)`. If it holds, it writes an `attempting` row, which takes the key, and sends the request. The first attempt and every retry after a clean refusal take this one step. An effect that is not eligible gets no row.
2. *Answer.* `ok` writes `confirmed` with the result. `permanent` writes `failed`. `retryable` with an attempt left writes `retryable`, which frees the key and leaves the effect open, else `failed`. After an uncertain attempt of the effect, a `retryable` refusal with an attempt left leaves it uncertain (step 3), and any other refusal ends it `unknown`, not `failed`.
3. *Uncertain attempt.* An `attempting` effect whose request this process did not send, or whose response was lost, is uncertain. An `Idempotent` effect inside its window is sent again with the same key, whatever its attempt count. The window check uses `ttl` minus the request timeout. Any other uncertain effect is written `unknown`.
4. *Lock.* `attempting`, `confirmed`, `failed` and `unknown` keep the key. `compensated` frees it. A `failed` or an `unknown` effect yields it to its reissue, and to no other effect. The reissue of an `unknown` effect is an operator's choice (H9), and the two effects may both have written. Only an open effect is eligible, so an effect with a final state is never sent again.

**R7 Compensate.** A committed effect that no case owns is an orphan. The undo of an orphan is an effect on a key of its own, and R6 applies to it as it stands, with `undo_admissible` of its target as its `wanted`. So the first request of an undo and every retry wait for the askers and for the order, and a refused undo whose target a case owns again is not sent again. When the undo confirms, the same transaction writes `compensated` for its target. An undo that ends `failed` or `unknown` leaves its target confirmed with its key, and nothing starts it again. Orphans one case declared are undone newest confirmed first, and the order reads `declared`, which maintenance does not delete.

**Maintenance.** Maintenance deletes stale runs with their reads. It deletes no row of `declared`, `accepted`, the outbox or the scope seals of an unarchived case. No relation reads a stale run, so no rule constrains when it runs.

**Recovery.** A restart runs the loops. Nothing else is needed: an invocation in flight recorded nothing, a Settler verdict in memory wrote nothing, and every outbox state names its next step. An open effect goes to *Admit*. `attempting` is uncertain and follows R6.3.

## 5. Properties

S is safety, L is liveness. "TLC" names the property in `Model.tla`. "Lean" names the theorem in `Model.lean` or the record file it restates. The numbers and names are those of `formal/MODEL.md`. A property marked *restated* is phrased in this model's vocabulary, and "Restated properties" at the end of this section argues for each that it is not weaker.

### Seals

| # | Kind | Property | Checked |
|---|---|---|---|
| S1 | S | **SealFinal.** A seal, once written, never changes. | TLC `SealFinal`. Lean `seal_is_final` |
| S2 | S | **CaseSealOwns.** A finished case owns the declarations of its sealed run and no other. *Restated.* | TLC. Lean `sealed_owning`, `sealed_owns` |
| S3 | S | **SealedEffectsKept.** No effect of a sealed run is an orphan, whatever the parent of the finished case declares. | TLC. Lean `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` |
| S4 | S | **SealedRunIsLive.** A finished case stands, and the effects that may commit for it are exactly those of its sealed run. | TLC |
| S5 | S | **NoLateOwner.** A run recorded after a seal it does not agree with never stands. | TLC |
| S6 | S | **StepSealRespected.** The run that stands for a case computed with the sealed output of each of its sealed steps. | TLC |
| S7 | S | **SealedWasValid.** A case seal names a run that was, at some instant after its record, the latest run, done, current, and of a settled case. | TLC |

### Ownership and hold

| # | Kind | Property | Checked |
|---|---|---|---|
| O1 | S | **AcceptedWasValid.** The same as S7 for every accepted run. | TLC |
| O2 | S | **WithdrawalDecided.** If an effect is an orphan and a case that exists declared it, a run of that case that was valid omits it, and so does every later run. | TLC. Lean `orphan_only_if_decided`, `unaccepted_orphans_nothing` |
| O3 | S | **ChildDropDecided.** A child that was declared and no longer exists was dropped by a run of its parent that was valid, and by every later run. | TLC |
| O4 | S | **NoHeldCommit.** A request starts for an effect, first or retry, only if the newest run of a settled case names it, is current and did not fail. | TLC. Lean `wanted_has_standing_owner`, `held_never_wanted` |
| O5 | S | **NoUndoWhileUndecided.** A request starts for an undo, first or retry, only if every case that asked for its target, itself or through a child, and still exists is decided. | TLC. Lean `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `undo_retry_waits` |

### Gate

Every gate property is stated for effects and undos alike. An `unknown` effect is *replaced* once its reissue has left the open states.

| # | Kind | Property | Checked |
|---|---|---|---|
| G1 | S | **AppliedIsRecorded.** A write happened at a target only for an effect the outbox records as attempted and not as refused cleanly. | TLC |
| G2 | S | **NonIdemAppliedOnce.** The write of a `NotIdempotent` effect happens at most once. | TLC |
| G3 | S | **IdemAppliedOnce.** The write of an `Idempotent` effect happens at most once, under H5. | TLC |
| G4 | S | **KeyExclusive.** At most one effect of a key is `attempting`, `confirmed` or `unknown`, not counting a replaced effect. *Restated.* | TLC. Lean `eligible_key_free`, `retryable_frees_key` |
| G5 | S | **OneWritePerKey.** Of the effects of one key, at most one is written and not compensated, not counting a replaced effect. | TLC |
| G6 | S | **OutcomeTruth.** A `confirmed` or `compensated` effect was written. A `failed` effect was not. | TLC |
| G7 | S | **FinalIsStable.** `failed`, `unknown` and `compensated` never change. `confirmed` changes only to `compensated`. | TLC. Lean `final_never_eligible` |
| G8 | S | **UnknownIsHonest.** An effect is `unknown` only after an attempt whose outcome the runtime did not see as clean. | TLC |
| G9 | S | **IdemFinalWasSent.** An `Idempotent` effect is final only after a request for it was sent, or its window closed. | TLC |
| G10 | S | **NoStaleRetry, NoStaleResume.** No request is sent for an effect that the runtime knows did not run and that is no longer eligible. For an undo: no retry is sent after its target is owned again or an asker stopped being decided. | TLC. Lean `retry_needs_eligible`, `undo_retry_waits` |
| G11 | S | **NoContestedCommit.** A request starts for an effect only if no case that exists wants another version of its key that is open, or an operator chose it. | TLC. Lean `uncontested_safe`, `wants_latest` |
| G12 | S | **GivenUpIsDead.** A `failed` or an `unknown` effect is never eligible or sent again, whether or not it yielded its key to a reissue. | TLC. Lean `final_never_eligible` |
| G13 | S | **UnknownReissueIsChosen.** A request starts for an effect while another effect of its key is `unknown` only if it is the reissue of that effect and an operator chose the reissue. | TLC. Lean `not_reissue_blocked`, `eligible_needs_wanted` |
| G14 | S | **RetryableIsRetried.** A clean `retryable` refusal with an attempt left never ends an effect or an undo `failed`. | TLC |

### Compensation and maintenance

| # | Kind | Property | Checked |
|---|---|---|---|
| U1 | S | **UndoNewestFirst.** A request starts for an undo, first or retry, only if no orphan that one case declared with its target is in flight or was confirmed later. | TLC. Lean `undo_newest_first`, `undo_one_at_a_time`, `undo_retry_newest_first` |
| U2 | S | **UndoOnlyConfirmed.** Only a confirmed effect is undone. Its target is compensated exactly when the undo is confirmed, and the undo writes at most once (G2, G3). | TLC |
| M1 | S | **MaintenanceInvisible.** Deleting a stale run changes no derived relation. | TLC. Lean `maintenance_invisible`, `own_table`, `Undo.maintenance_keeps_cases` |
| R1 | S | **Convergence of `cases`.** Under H7 the recursion has one fixpoint, reached in a number of rounds bounded by the nesting depth. | Lean `cases_converges` |

Recovery has no property of its own: every property above is checked with crashes at every step.

### Liveness

All under H8. TLC checks each as "eventually always", after the bounded environment has gone quiet.

| # | Kind | Property | Checked |
|---|---|---|---|
| L1 | L | **Converges.** Every loop runs out of work: no invocation, check, eligible effect, attempt or undo stays offered or in flight. | TLC |
| L2 | L | **Reactive.** The newest run of every unfinished case that exists becomes current. | TLC |
| L3 | L | **DoneIsDecided.** A done, current run of a settled case is accepted, and its case is sealed if it asked to end. A run that executed a step afresh and agrees with the seal another run's execution got is re-run once first (R2), so the property is stated for a case that has a run left under the model's bound. | TLC |
| L4 | L | **Settles.** No effect and no undo stays `attempting`, and none stays `retryable` and eligible. *Restated.* | TLC |
| L5 | L | **EntitledIsAdmitted.** An effect that is valid, uncontested, open, and whose key is free or held only by the `failed` or `unknown` effect it reissues, is sent. | TLC. Lean `reissue_eligible` |
| L6 | L | **OrphanIsUndone.** An orphan with an undo whose askers are decided is compensated, unless its undo ended `failed` or `unknown`. | TLC |

### Restated properties

| # | Restatement | Why it is not weaker |
|---|---|---|
| S2 | "The owning run of a finished case is its sealed run and no other" reads "a finished case owns the declarations of its sealed run and no other". | The model has no owning runs. They were read by `owned` and `cases` only, and the restatement fixes both, effects and children, for a finished case. `sealed_owning` proves the original statement over the run history. |
| G4 | The states that hold a key are `attempting`, `confirmed` and `unknown`. The original adds `admitted` and `retryable`. | `admitted` does not exist. `retryable` here covers `retryable` and `released` of a model with a release, and the original does not count `released`. G5 and "no two effects of a key have a request outstanding or possibly written" are both checked. D9 argues the gap between a refusal and its retry. |
| L4 | "No effect stays `admitted`, `attempting` or `retryable`" reads "no effect stays `attempting`, and none stays `retryable` and eligible". | A `retryable` effect that is not eligible is at rest, as a `released` effect is in a model with a release. One that is eligible must be retried. |
| O4, O5, G11, G13, U1 | "Passes its recheck or a retry recheck" reads "a request starts, first or retry". | The same events: a request starts exactly after a passed admission check. |
| G1, G10, L5, M1, O2, O3 | G1 adds "not refused cleanly". G10 reads `eligible` for `admissible`. L5 counts `retryable` as open. M1 has the larger `stale`. O2 and O3 quantify over every recorded run, deleted or not. | Each is stronger than the original. |

## 6. Design decisions

**D1. Ownership is a table and one number per case.** `declared` keeps one row per declaration per run, and `base(c)` is the version of the newest accepted run. A case owns the rows from its base on. No relation reads a run other than the latest: the runs between the base and the latest are present only as their rows. An acceptance is the one event that withdraws, because it is the one event that moves the base (O2, O3). A record adds rows at a new version and so can only add to what is owned. `Model.lean` proves that this is the same relation as "the declarations of every run since the newest done and accepted run" (`own_table`).

**D2. The case seal is an acceptance.** An acceptance says: this run was the latest, done, current and of a settled case at a check after its record. A case seal says the same of a run that asked to end. The two have one check, `acceptable`, and one row, which carries `ends`. So a finished case is decided by definition, its base is its sealed run, and "the sealed run is accepted" needs no rule.

**D3. A finished case is its sealed run.** `latest` and `window` of a finished case name the sealed version and nothing else, so a run recorded after the seal is never read, neither as the latest run nor through its rows (S2, S4, S5). A finished case is a root of `cases`: it exists, is settled, and owns the effects of its sealed run, whatever its parent declares afterwards (S3). Without the second half a re-run of the parent undoes the committed work of a case whose result other cases may have read (`Mut_A4`).

**D4. `settled` does not read acceptance. Acceptance reads `settled`.** A child is settled when the latest run of its standing parent declares it. That run may be pending: a parent that awaits its child must settle it, or neither ever finishes. Acceptance needs a settled case, so an unsettled child withdraws nothing. The dependency runs one way and adds no cycle to the views.

**D5. Three levels of commitment.** `stands(c)` gates requests, approvals and acceptance. The base gates withdrawal. `decided(c)` gates undo. A pending run may commit effects, because awaiting an outcome is how a body waits. It may not withdraw. A done run withdraws once accepted. An undo needs the case's *current* latest run to be accepted and valid, so an accepted withdrawal whose inputs have since changed waits for the re-run. An undo cannot be taken back, and a pending run is one the case has not committed to.

**D6. The undo wait covers parents.** The wait covers `askers(e)`: the declarers of `e` and every case that declared one of them, read from `declared`. A parent that is re-deciding may declare a dropped child again, and the child then owns the effect again. An undo sent in between undoes work the tree still wants (`Mut_C3`). The closure reads a stored table only, so it is positive recursion, and it is a conjunct of the gate, downstream of `cases`.

**D7. A conflict counts what each case wants, not everything it owns.** A case contends with what its latest run names for the key, and only when that run names nothing for the key, with what it holds. A version contends only while it is open. Counting every owned declaration deadlocks a case against itself: a pending run that changes a version holds the old one, and a run that declares a reissue declares the given-up effect too. Admission does not depend on the validity of another case's runs (`Mut_D1`).

**D8. No reservation.** With one runtime and one handler per key, a row that claims the key before the check excludes nobody. The handler reads `eligible` while it holds the key's in-process lock and then writes the `attempting` row. No other writer can take the key between the two, and any other change between them has the same effect as a change after the row (section 11, the residue). So the outbox has no `admitted` state, recovery has no reservation to respect or release, and the key is never free between a release and a reserve. A design with several runtimes needs an ownership protocol for keys. That is out of scope (H2), as it is for the Settler.

**D9. A clean refusal leaves the effect open.** The `retryable` row says the target refused and did not write. That is what the runtime knows of an effect with no row, so the effect is open again: it does not hold its key, and a retry is an admission, with the same check as a first attempt. The check a retry needs (G10) is therefore not a second rule. An effect that was refused and is no longer wanted needs no row to say so. While a refused effect is still wanted by a case that exists, every other version of its key is contended, so no other version takes the key unless an operator chose it.

**D10. The attempt count is per effect, the window per uncertain streak.** `attempts[e]` counts every `attempting` row of `e`. `max_attempts` bounds the requests sent for an effect ID under clean refusals, whatever withdrew and re-declared it in between. The idempotency window opens at the first `attempting` row after the newest `retryable` row. A `retryable` row is written only when no attempt of the effect so far was uncertain, so the target had seen no write when it was written, and no row before it is read as a crashed attempt.

**D11. The attempt count bounds clean retries. The window bounds uncertain re-sends.** A clean refusal is durable as `retryable` and counts toward `max_attempts`. An uncertain `Idempotent` attempt is sent again inside its window whatever the count, because the alternative is `unknown` for an effect that was never sent. A refusal after an uncertain attempt uses the count, and ends `unknown`, not `failed`.

**D12. A key is yielded to the reissue alone.** A `failed` or an `unknown` effect keeps its key against every effect but the one declared as its reissue. The reissue passes the gate like any effect: it must be wanted, so a valid run declares it, and for an `unknown` effect that run read the operator's decision (H9). The original effect stays as it is and is never eligible again, since only an open effect is. The effect and the reissue of an `unknown` effect may both have written, so G4 and G5 leave a replaced effect out. Without "alone", another case's version takes the key of an effect that may have written, and no operator chose that (`Mut_F10`).

**D13. An undo is an effect, with every rule of the gate.** The reasons: an undo with one attempt leaves a committed effect that nobody owns in place after one transient refusal (`Mut_UR`). A retry without the admission check is sent after a case owns the target again, or while an asker re-decides (`Mut_UF2`). A refusal kept only in memory is read as a crashed attempt after a restart (`Mut_UF6`). An undo that ends `failed` or `unknown` is not started again: its target keeps its key and an operator sees it in `stuck_compensations`.

**D14. The Settler has one handler per case and no reservation.** An acceptance and a scope seal of one case never overlap (`Mut_B2`). The check must be strictly later than the run's record, which any read after the record is.

**D15. A scope seal requires a settled case.** It does not require "the whole run is valid", since a step is fixed by its own reads.

**D16. `on_conflict="first"` is proved in Lean and not checked by TLC.** The policy orders `wants` by `ready_at`. `Conflict.fixed_first_safe` carries over to the pool of D7. The TLA+ spec has no clock, so no config exercises the policy.

**D17. The Invoker does not read `due` in its read transaction.** Safety does not need the read (config `Stale`): a run recorded for a case that is not due is recorded rolled back, or is never read.

## 7. Open questions

None in the model. Three choices fix behavior that the properties of section 5 leave open: the attempt count is per effect (D10), a refused effect does not hold its key (D9), and the window restarts at a clean refusal (D10).

## 8. The counterexamples of the record models

Each is unreachable in `Model.tla`. The mutation configs switch one rule off and show the property fail.

| Counterexample | Source | Property | Rule or structure that excludes it |
|---|---|---|---|
| A run recorded after the case seal owns the case | Sealer C1, C2. safety.md 1 | S2, S3, S4, S5 | R4, D3: `latest` and `window` of a finished case. `Mut_A1` |
| The late run suspends and withholds the sealed run's effects | Sealer `Pending_asis` | S4 | R4, D3: `latest` of a finished case. `Mut_A1` |
| A run that executed S afresh stands against the seal of S | Sealer C3 | S6, S5 | R2: the read of the scope's own seal is live. `Mut_B1` |
| A case seal and a step seal cross between check and write | Sealer C4 | S6 | R3: one handler per case. `Mut_B2` |
| Two differing `sealed` rows | Sealer C5 | S1 | H2: one runtime. Out of scope with two |
| A done run recorded invalid withdraws | Lean `sql_invalid_done_run_withdraws`. safety.md 2 | O2 | R4: only an acceptance moves the base. `Mut_A2` |
| A rolled back parent run drops a child | Lean `sql_invalid_parent_run_drops_child` | O3 | R4. `Mut_A2` |
| A run never valid withdraws once superseded | Lean `views_only_fix_forgets` | O2 | R4: the base is a row, not a view. `Mut_A2` |
| `stale_runs` deletes the run that still owns | Lean `stale_runs_must_follow_rule` | M1 | D1: no run owns. Ownership reads `declared`, which maintenance does not delete. `Mut_C2m` |
| A sealed-scope effect commits for a rolled back run | Lean `sql_fixed_effect_commits_for_invalid_run` | O4 | R5: one `stands` for body and scope effects. Lean only |
| An unsettled child's dropped effect is undone | Lean `sql_undoes_for_unsettled_child`. safety.md 3 | O2, O5 | R3: acceptance needs `settled`. R5: the undo wait. `Mut_C1` |
| Maintenance deletes the run that orders two undos | Lean `maintenance_loses_order`, `keep_linking_runs_misses_shared_effects`. safety.md 5 | U1, M1 | R7: the order reads `declared`. `Mut_C2` |
| A conflict resolves itself while one declarer is rolled back | Lean `written_admits_contested`, `written_first_flips`. safety.md 4 | G11 | D7: `contended` reads `wants`. `Mut_D1` |
| A revisit handler re-declares its orphan and `cases` oscillates | Lean `loop_never_converges`, `twin_oscillates` | R1 | H7, enforced by the SDK and a recursion limit |
| `reissue=` after a failure never runs | Gate `reissue`, `reissue_dead`. safety.md 6 | L5 | R6.4: a `failed` effect yields to its reissue. `Mut_F1` |
| A retry is sent after the effect was withdrawn | Gate `retry` | G10 | R6.1: a retry is an admission. `Mut_F2` |
| A released effect reads its old rows as a crash | Gate `retry_naive` | G8 | D9, D10: no `released` row exists, and a `retryable` row closes every attempt before it |
| Recovery never re-sends an `Idempotent` effect with `max_attempts` 1 | Gate `idem_sent` | G9 | R6.3. `Mut_F3` |
| The sweep writes over `confirmed` | Gate `solo`, `sweep_final`, `sweep_stale` | G7, G5 | R6: one handler per key that reads the state it acts on |
| Recovery frees the key between `released` and the reserve | Gate `sweep_gap` | G5, G7 | D8: no reservation exists, so recovery releases nothing |
| A clean refusal is forgotten in a crash | Gate `resume`, `unknown` | G10, G8 | R6.2: the `retryable` row. `Mut_F6` |
| The window closes between its check and the request | Gate `window` | G3 | H5 with its slack, R6.3 |
| "At least one attempt per admitted effect" | Gate `attempt`, `nonidem_sent` | L4, G9 | Not a property. L4 and G9 replace it |
| Two runtimes adopt one effect | Gate `adopt`, `nofix` | G2 | H2. Out of scope |

## 9. Refinement map

For each rule: what implements it. `views/` is `src/mz_agents/runtime/sql/views/`, `rt/` is `src/mz_agents/runtime/`.

### R1 Record

- **Tables.** `runs`, `intents` for reads and requests, and `declared(workflow, case_id, kind, declaration_id, version)`.
- **Loop.** `Invoker.run` and `Invoker._record` in `rt/invoker.py`. `_record` inserts one `declared` row per effect, child and ended scope, in the transaction that records the run. `Invoker.run` reads no agenda view in its read transaction.

### R2 Validate

- **Views.** `current`, `latest`, `live_intents`, `rollback`, `due`.
- `latest` is the run of `finished.version` for a finished case, else the run with the highest version.
- `live_intents` keeps the absent read of a sealed scope's own `sealed:` key for every run but the one the seal names.

### R3 Settle

- **Tables.** `accepted(workflow, case_id, version, ends, output, at)`, insert-only. `seals` for scopes, with `sealed` rows only.
- **Views.** `base`: the highest `version` in `accepted` per case. `finished`: the `accepted` row with `ends`. `acceptable`, `sealable` for scopes, and `settling`, their union.
- **Loop.** `Sealer` in `rt/sealer.py` with its queue keyed by (workflow, case). The handler checks and then inserts one row. No `reserved` row, no `released` row, no recovery.

### R4 Own

- **Views.** `owns`: the rows of `declared` with `version >= base` for an unfinished case, and with `version = finished.version` for a finished one. `cases`, `owned`. No `owning_runs`, `latest_done`, `case_runs` or `declarations` over runs.

### R5 Hold

- **Views.** `settled`, `standing`, `valid_intents`, `held_effects`, `approvals`, `decided`, `undo_waits`.
- `held_effects` requires the owner to be in `standing`, for body and sealed-scope effects alike.
- `undo_waits`: the effects whose askers include a case in `cases` that is not decided. Askers are the positive closure over `declared`.

### R6 Gate

- **Tables.** `outbox` with the rows `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated`. `conflict_resolutions`.
- **Views.** `effect_state`, `key_holders` (`attempting`, `confirmed`, `failed`, `unknown`), `wanted_versions`, `blocked_commits`, `wanted`, `eligible`, `stuck_effects`.
- **Loop.** `Effects.handle` in `rt/effects.py`, one task per key. Under the key's lock it reads the effect's state and, by that state: open and `eligible`, write `attempting` and send. `attempting` written by this task, send. `attempting` otherwise, re-send inside the window or write `unknown`. The sweep and recovery enqueue keys and run the same handler.
- The attempt count is the number of `attempting` rows of the effect. The window starts at the first `attempting` row after the newest `retryable` row, and is compared against `ttl` minus the client timeout.
- `ctx.act` takes an `EffectUnknownError` as `reissue=` only with the operator's decision for that effect (H9).

### R7 Compensate

- **Views.** `orphaned` and the `undo:` arm inside `cases`, `orphans`, `stuck_compensations`. The `undo:` arm and the order join `declared`.
- **Loop.** The undo case is an ordinary case. Its effect passes `Effects.handle` like any other. The handler writes `confirmed` for the undo and `compensated` for its target in one transaction.
- `cases` has `ERROR AT RECURSION LIMIT`. The SDK raises `UsageError` when a revisit handler declares an effect ID from its `Revisit`.

### Maintenance and recovery

- `stale_runs` is every run that is not in `latest`. Maintenance deletes them with their `intents` rows. It deletes from `declared` and `accepted` only when it archives the case.
- A row of `declared` that is neither the newest row of its (case, declaration) nor a row of the sealed run is read by no relation. Maintenance may delete it. The model does not need this and does not check it.
- `Runtime.run` starts the loops. `Effects.recover` is one pass of the sweep with no age bound.

## 10. What is checked

### TLA+: `Model.tla`

Two cases, a root P and a child C that P declares. Bodies are functions of their snapshot and are set per config: which effects each declares for each input value, on which input P declares C, which effect a body awaits, whether a failed awaited effect is reissued, whether a case stays open, and whether P has a step. Effects `f`, `e` and `r` share one key and `e2` has its own. `r` is the reissue of `e`: a body that awaits `e` declares `r` when it sees `e` failed, and when it sees `e` unknown and reads the operator's decision to reissue. The undo of an effect is an effect of the spec, on a key of its own, and takes the gate's steps.

The spec covers, in one transition system: input changes. Invocations that snapshot and record later. Revalidation and rollback, through inputs, outcomes and the step seal. Acceptance, which is the case seal for a run that ends, and a step seal, through one Settler handler per case. Ownership with withdraw and hold across parent and child. The gate with keys, conflicts and an operator's resolution. Attempts with clean refusals, lost responses, retries, the idempotency classes and the window, for effects and undos alike. The reissue of a failed effect, and of an unknown effect on an operator's decision. Undo with its wait, its order and its retries. Maintenance as a deletion. Crash and restart.

**What the TLA+ spec abstracts.**

- One statement is one step. A read followed by a write that depends on nothing else is one step where a change between the two has the same effect as a change after the write: the admission check with its `attempting` row, and the request with the row that records its answer. A crash between a request and its row is the "lost" outcome.
- The outbox is its newest state per effect with the attempt count. Insert-only history is not kept.
- The gate's one-handler rule is built into the steps. The spec does not model a second task that acts on a stale row.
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

"All 37" is the 27 invariants and 4 action properties of section 5 (safety) and the 6 liveness properties, checked in one TLC run. "Safety 31" leaves the liveness properties out. Bounds: input changes over the named keys, runs per case, crashes, `max_attempts`, lost responses, clean refusals of undos, operator resolutions, operator decisions to reissue.

| Config | Input changes | Runs | Crashes | Attempts | Lost | Undo refusals | Resolutions | Reissue decisions | Properties | Result | Distinct states | Depth |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `Tree` | 2 over x, z | 3 | 1 | 2 | 1 | 1 | 0 | 0 | all 37 | holds | 182,919 | 38 |
| `Await` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 1 | all 37 | holds | 1,206,127 | 37 |
| `Order` | 2 over x, z | 3 | 1 | 2 | 0 | 1 | 0 | 0 | all 37 | holds | 594,923 | 36 |
| `Step` | 3 over x, y | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 37 | holds | 608,212 | 28 |
| `Pend` | 2 over x, z | 3 | 1 | 2 | 1 | 0 | 0 | 0 | all 37 | holds | 1,211,447 | 35 |
| `Operator` | 2 over x, z | 3 | 0 | 2 | 1 | 2 | 1 | 0 | all 37 | holds | 203,271 | 38 |
| `Reissue` | 1 over x | 3 | 1 | 2 | 1 | 1 | 1 | 1 | all 37 | holds | 354,424 | 34 |
| `Deep` | 3 over x, z | 4 | 2 | 2 | 1 | 0 | 0 | 0 | safety 31 | holds | 2,900,460 | 45 |
| `Stale` | 2 over x, z | 3 | 0 | 2 | 0 | 0 | 0 | 0 | safety 31 | holds | 2,091,055 | 38 |
| `Full` | 2 over x, y, z | 3 | 0 | 1 | 0 | 0 | 0 | 0 | safety 31 | holds | 321,980 | 37 |

`Order` has no lost response, undo refusals are allowed in `Tree`, `Order`, `Operator` and `Reissue` only, and `Full` and `Stale` have no crash and no lost response. The liveness properties are not checked on `Deep`, `Stale` and `Full`.

Mutations. Each switches one rule off (`Off`) on the scenario where it matters. Each must be violated.

| Config | Rule off | Scenario | Property violated |
|---|---|---|---|
| `Mut_A1` | a finished case is its sealed run (D3) | one case, 3 changes of x | `CaseSealOwns` |
| `Mut_A2` | only an acceptance moves the base (R4) | `Tree` | `WithdrawalDecided` |
| `Mut_A4` | a finished case exists and is settled whatever its parent declares (D3) | `Tree` | `SealedRunIsLive` |
| `Mut_B1` | the read of a scope's own seal is live (R2) | one case with step S, 3 changes of y | `StepSealRespected` |
| `Mut_B2` | one Settler handler per case (R3) | the same | `StepSealRespected` |
| `Mut_C1` | the undo wait (R5) | `Tree` | `NoUndoWhileUndecided` |
| `Mut_C2` | a declaration row outlives its run, for the undo order (R7) | `Order` | `UndoNewestFirst` |
| `Mut_C2m` | a declaration row outlives its run, for ownership (D1) | `Tree` | `MaintenanceInvisible` |
| `Mut_C3` | the undo wait covers the parents of a declarer (D6) | `Order` | `NoUndoWhileUndecided` |
| `Mut_D1` | a conflict counts what every case wants (D7) | `Tree` | `NoContestedCommit` |
| `Mut_F1` | a failed effect yields its key to its reissue (R6.4) | `Await`, no input change | `EntitledIsAdmitted` |
| `Mut_F2` | a retry is an admission (R6.1) | `Tree` | `NoStaleRetry` |
| `Mut_F3` | an uncertain `Idempotent` effect is sent again whatever its count (R6.3) | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` |
| `Mut_F6` | the durable `retryable` row (R6.2) | `Tree` | `UnknownIsHonest` |
| `Mut_F8` | an unknown effect yields its key to its reissue (R6.4) | `Await`, no input change | `EntitledIsAdmitted` |
| `Mut_F9` | only an open effect is eligible (R6.4) | `Await`, no input change, one resolution | `GivenUpIsDead` |
| `Mut_F10` | a key is yielded to the reissue alone (D12) | `Reissue` | `UnknownReissueIsChosen` |
| `Mut_UR` | a `retryable` refusal of an undo is retried (D13) | `Tree` | `RetryableIsRetried` |
| `Mut_UF2` | the retry of an undo is an admission (D13) | `Tree` | `NoStaleRetry` |
| `Mut_UF3` | an uncertain `Idempotent` undo is sent again whatever its count (D13) | `Tree`, `max_attempts` 1 | `IdemFinalWasSent` |
| `Mut_UF6` | the durable `retryable` row of an undo (D13) | `Tree` | `UnknownIsHonest` |

Witnesses. `./wit-all.sh` checks that each config reaches the behaviors below. Each is reached.

On `Tree`, TLC reaches a compensated effect, two compensated effects, a sealed child, an `unknown`, a `failed` and a refused and withdrawn effect, a deleted run, an undo withdrawn before its first request, a contended effect, an undo that waits, a held confirmed effect, an unsettled child, an acceptance that is not a case seal and an effect confirmed on a retry. For the undo as an effect it reaches, on `Tree`: an undo retried after a `retryable` refusal, one that then confirms, a refused undo withdrawn before its retry, an undo that ends `failed`, one that ends `unknown`, and an uncertain undo that is sent again and confirms. On `Tree` it also reaches a finished child that its parent dropped by an accepted run, with its effect still confirmed. On `Await` it reaches a confirmed reissue of a failed effect, a confirmed reissue of an `unknown` effect, and an effect and its reissue that both wrote. On `Reissue` it reaches the last two, a contended effect and a resolution. On `Step` it reaches a sealed step, a sealed case, a deleted run and a refused and withdrawn effect. On `Operator` it reaches a resolution and a failed undo. On `Order` it reaches two compensated effects, an undo that waits, an `unknown` undo and a refused undo withdrawn before its retry. On `Pend` it reaches an unsettled child, a sealed child and a compensated effect. So the properties are not vacuous over those behaviors.

R1 has no mutation: it is the shape of the two Invoker steps, and config `Stale` checks that it needs no read of `due`. The body-and-scope half of R5 needs an effect declared in a sealed scope, which the spec does not have, and is proved in Lean. H7 is the Lean result on the recursion. The one-handler rule of R6 is the shape of the gate steps, and the window slack is assumption H5.

Files: `Model.tla` is the spec. `mk.sh` writes the `.cfg` files, one entry per config. `check.sh` runs TLC on the named configs, or on all, and prints one line each. `wit.sh` checks the named witnesses of one config and `wit-all.sh` all of them. Run:

```
./mk.sh && ./check.sh
./check.sh Tree Mut_A2
./wit.sh Tree W_Compensated W_ChildSealed
./wit-all.sh
```

A `Mut_` config reports `VIOLATED`, which is the wanted result.

### Lean: `Model.lean`

Lean 4.31.0, core only. `./lean-check.sh` compiles the five record files of `formal/lean/` to `.build/` here and checks `Model.lean` against them. No `sorry`. Axioms: `propext`, `Quot.sound` and `Classical.choice`, the three of Lean core, and no other.

| Theorem | Statement |
|---|---|
| `sealed_owning`, `sealed_owns` | A finished case's window is its sealed run, and it owns what that run names. |
| `sealed_effect_not_orphan` | No effect of a sealed run is an orphan. |
| `finished_exists` | A finished case exists whatever its parent declares or records (D3). |
| `late_record_invisible` | Recording a run for a finished case changes nothing the engine reads. |
| `unaccepted_orphans_nothing` | No effect becomes an orphan when any case records a run without acceptance. |
| `orphan_only_if_decided` | An orphan a run names was omitted by a newer done and accepted run and every run after. |
| `own_table`, `versions_le`, `base_le` | `owned` is the declared table read from the base: a case owns a declaration exactly when the table has a row for it at or after the base (D1). |
| `maintenance_invisible` | Two histories with the same latest run, base and declared table per case have the same `owned`, `cases`, `settled`, `orphaned`, `decided` and `wanted`. So deleting any run but the latest changes no relation. |
| `wanted_has_standing_owner`, `held_never_wanted` | The gate's ownership conjuncts need a settled case whose latest run names the effect, did not fail and is not rolled back. |
| `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `no_undo_while_asker_undecided`, `decided_latest` | The undo wait, for declarers, parents and any depth. |
| `undo_newest_first`, `undo_one_at_a_time` | The undo order over the stored table. |
| `wants_latest`, `wants_held`, `uncontested_safe` | The conflict rule of D7. |
| `final_never_eligible`, `eligible_needs_wanted`, `eligible_key_free` | The key as a lock. Only an open, wanted effect is offered. |
| `gave_up_blocks`, `not_reissue_blocked`, `reissue_eligible` | The reissue rule of D12. A `failed` or an `unknown` effect keeps its key against every effect but its reissue, and that reissue is offered when it is wanted. |
| `retry_needs_eligible`, `stale_retry_stays_open`, `retryable_frees_key`, `undo_retry_waits`, `undo_retry_newest_first` | A retry is an admission (D9), and what that gives an undo (D13): no retry of an undo while an asker is undecided or out of the undo order. |
| `seal_is_final`, `cases_converges` | Restated from `Kernel.lean` and `Recursion.lean`. |

## 11. What the model does not guarantee

- **The residue after a check.** A request, an undo, a scope seal and an acceptance each stand on a check. A change committed after the check does not stop the write that follows. An undo sent before a case owns its target again runs to its end.
- **First through the gate.** A version that does not exist yet cannot contend. Of two versions declared at different times, the first to pass its check takes the key.
- **Liveness under hold.** A case that stays pending, failed or rolled back keeps what it holds, keeps a contended key contended, and keeps the undos of what it asked for waiting. This includes a case that waits on an approval unrelated to the effect, and a parent of a child that was dropped. L5 and L6 state exactly what is sent and undone.
- **One write per key after the reissue of an `unknown` effect.** The effect and its reissue may both have written. The operator who decides the reissue accepts that (H9, D12).
- **An undo that ends `failed` or `unknown`.** Its target stays `confirmed` and keeps its key. An `unknown` undo may have written, so the target may be undone at its system while the outbox says `confirmed`. An operator decides from `stuck_compensations`.
- **An uncertain undo is sent again.** An `Idempotent` undo whose attempt is uncertain is sent again inside its window even when a case owns its target again. It may have run, so the gate finishes it (R6.3).
- **`NotIdempotent` at least once.** A crash between the `attempting` row and the request cannot be told from one after it. The effect ends `unknown`.
- **A fresh attempt budget after a withdrawal.** An effect that was refused, withdrawn and declared again keeps the attempts it has used (D10).
- **Atomic effects.** The effects of one run do not commit together.
- **Several runtimes.** Every property assumes H2.
