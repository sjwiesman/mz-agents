# Report: less stored state (angle `state`)

Directory: `/Users/sjwiesman/mz-agents/formal/simplify/state/`. Nothing outside it was edited. Nothing was committed.

**REPORT.md was not written.** The Write tool refused it ("Subagents should return findings as text, not write report files"), and I did not work around the refusal. This message is the full report; save it as `REPORT.md` if you want the file. The comparison tables (stored items, restatements) are also in section 12 of `MODEL.md`.

## Verdict

**Simpler, in stored state.** Six stored items are removed, two pairs of tables are merged, and none is added. Rules K1 to K8, every property of section 5 and every bound are unchanged. The price is four more derived relations, seven more Lean theorems, and one retention rule for maintenance.

All 10 scenario configs hold, all 23 mutations are violated, all 48 witnesses are reached, and Lean checks with no `sorry` and only the three core axioms. Nothing is unfinished.

## Simplicity score

| Measure | Before | After |
|---|---|---|
| Rules | 8, plus maintenance and recovery | 8, plus maintenance and recovery |
| Steps of K5 Gate | 7 | 6 (admit replaces reserve and recheck) |
| Jobs of K7 Settle | 3 (accept, case seal, scope seal) | 1, with a scope |
| TLA+ state variables | 27 | 23 |
| of which durable | 11: `runs`, `cseal`, `sseal`, `decl`, `kid`, `st`, `natt`, `hasAtt`, `expired`, `conf`, `res` | 8: `runs`, `acc`, `decl`, `st`, `natt`, `expired`, `conf`, `res` |
| of which runtime memory | 4: `inv`, `slr`, `fresh`, `clean` | 3: `inv`, `slr`, `fresh` |
| Derived relations (rows of section 3) | 29 | 33 |
| Stored tables the rules read | 8: `runs`, `intents`, `seals`, `accepted_runs`, `effect_declarers`, `case_declarers`, `outbox`, `conflict_resolutions` | 6: `runs`, `intents`, `accepted`, `declared`, `outbox`, `conflict_resolutions` |
| Tables added to today's schema | 3 | 2, and `seals` loses its case and scope rows |
| Outbox states | 9 | 6: `open`, `attempting`, `retryable`, `confirmed`, `failed`, `unknown` |
| Outbox row kinds written | 8 | 6 (the six above with `released` in place of `open`) |
| Seal row kinds written | 1, with a copy of the output | 0 |
| Transactions that must write two rows together | 1 (undo `confirmed` with target `compensated`) | 0 |
| TLA+ actions | 17 | 16 |
| Spec lines, all / without comments and blanks | 909 / 568 | 921 / 556 |
| Mutation switches | 20 | 23 |
| Lean theorems / lines | 40 / 588 | 47 / 708 |

The spec is not shorter overall: it carries three more mutation switches and three more witnesses, which exist to show that the stored items that stay are needed. Lean grows because a derived fact needs a lemma where a stored fact was a hypothesis.

## Every stored item: kept or removed

| Stored item of the baseline | Result | Derivation, or the counterexample that requires it |
|---|---|---|
| Case seal row (`cseal`) | **Removed** | `finished(c)`: a kept run of `c` is accepted and asked to end the case. The result is that run's output. |
| Seal output copy (`sseal.out`) | **Removed** | The output the accepted run recorded for the scope. Maintenance must keep that run (`Mut_M2`). |
| Step seal row (`sseal.run`) | **Kept, merged** into `accepted` as (run, `S`) | A step is sealed for a run whose body is rolled back and not accepted (witness `W_StepSealedUnaccepted` on `Step`), so it cannot be read off body acceptance. |
| `accepted_runs` | **Kept**, as scope `''` of `accepted` | `Mut_A2`. As a view over `rollback`: `Mut_A2V`, and Lean `Ownership.views_only_fix_forgets`. |
| `effect_declarers` | **Kept, merged** into `declared` | `Mut_C2`. Lean `Undo.keep_linking_runs_misses_shared_effects`. Not a function of the effect ID: several cases may declare one effect. |
| `case_declarers` | **Kept, merged** into `declared` | `Mut_C3`. As a view over the parent's kept runs: `Mut_C3V`. Not a function of the child ID, and not foldable into effect rows at record time, because a parent may declare the child later and the record reads nothing. |
| Outbox `admitted` | **Removed** | With one runtime and one handler per key the reservation excludes nobody. Admission is a read of `eligible` and the first `attempting` row. |
| Outbox `compensated` | **Removed** | `compensated(e)`: the undo of `e` is `confirmed`. Outbox rows of an undo already carry `compensates`. |
| Outbox `retryable` | **Kept** | `Mut_F6`, `Mut_UF6`. It cannot be `released`: the count restarts at a release, so retries would be unbounded and L4 fails (argued, not run). |
| Outbox `released` | **Kept as a row, removed as a state** | The row marks where the count and window restart. No rule tells it from "no row": both are `open`. |
| `hasAtt` | **Removed** | It is `natt[e] > 0`. |
| `clean` (refusal in memory) | **Removed** | Existed only for the F6 mutation. With F6 off the refusal writes no row and the next reader sees an uncertain attempt. |
| `natt`, `expired`, `conf`, `res`, `inv`, `slr`, `fresh`, `runs` | **Kept** | Counts and stamps over rows, environment time, operator input, and the memory that K1, K7 and K5 need between two statements. |

## What changed and why it is still correct

1. **The case seal is the acceptance of a run that asked to end its case.** The baseline's `acceptable` and `sealable(c, '')` differ in one conjunct, so the same recheck justifies both. Relies on S1 to S5, S7, O1, L3. Excludes Sealer C1, C2, C4 and `Pending_asis` by the same rules as before (A1, B2). Lean `sealed_is_accepted`, `sealed_owning` (the baseline hypothesis "the sealed run is done" is now proved).
2. **A seal's output is read from its run.** `accepted` holds (run, scope) only. `stale` leaves out a run that a scope acceptance names. Relies on S1 (fails under `Mut_M2`), S6, M1. Sealer C5 has no row to differ in.
3. **No reservation of a key.** The exposure between the read of `eligible` and the `attempting` row equals the baseline's exposure between recheck and `attempting` row. Relies on O4, O5, G4, G11, G13, U1, L5. "Recovery frees the key between `released` and the reserve" is excluded by having no reserve.
4. **`compensated` is the undo's `confirmed` row.** Every reader goes through `State(e)`. Relies on U2, G7. Lean `compensated_iff`, `no_undo_not_compensated`, `compensated_frees_key`. Reads a stored row, so no edge is added to the recursion of `cases`.
5. **`open` is one state.** The baseline tests `none` and `released` together everywhere.
6. **One table `declared`**, and **one table `accepted`**.

## Property table

Every property holds in every scenario config that checks it (37 on the seven liveness configs, 31 on `Deep`, `Stale`, `Full`, as in the baseline).

| # | TLC | Lean | Restatement and why it is not weaker |
|---|---|---|---|
| S1 SealFinal | holds | `seal_is_final` | Run and output of a seal never change, and a sealed scope has exactly one acceptance. Stronger. |
| S2 CaseSealOwns | holds | `sealed_owning` | None |
| S3 SealedEffectsKept | holds | `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` | None |
| S4, S5, S6 | hold | | None |
| S7 SealedWasValid | holds | `sealed_is_accepted` | None. It is now an instance of O1; still checked. |
| O1 AcceptedWasValid | holds | | None |
| O2 WithdrawalDecided | holds | `orphan_only_if_decided`, `unaccepted_orphans_nothing` | None |
| O3 ChildDropDecided | holds | | "Was declared" reads the child row of `declared` instead of `kid`. |
| O4, O5, G11, G13, U1 | hold | as in baseline, plus `undo_retry_*` | "Is admitted or passes a retry recheck". The flag is set at each `attempting` row that starts a request by choice, the same requests in both models. |
| G1, G4, L4 | hold | `eligible_key_free` | The states named leave out `admitted`, which does not exist. |
| G2, G3, G8, G9, G10, G12, G14 | hold | `retry_needs_admissible`, `final_never_eligible` | None |
| G5, G6, G7, L5 | hold | `final_never_eligible`, `reissue_eligible` | Stated over `State(e)`. |
| U2 UndoOnlyConfirmed | holds | `compensated_iff`, `no_undo_not_compensated` | An undo leaves `open` only for a target whose row is `confirmed`; a compensated effect has a `confirmed` row and an undo that wrote. The baseline equivalence is the definition. Its clause for a released undo follows from the admission clause and G7. |
| M1 MaintenanceInvisible | holds | `maintenance_invisible`, `maintenance_finished_invisible` | `Derived` also includes `finished`, the sealed run and the step seal. Stronger. |
| R1 | n/a | `cases_converges` | None |
| L1 Converges | holds | | `Stable` has no case-seal conjunct: a sealable case is acceptable. |
| L2, L3, L6 | hold | | None |

No property looks wrong. S7 is redundant here and is kept.

## Counterexample table

| Counterexample (section 8) | Excluded by |
|---|---|
| Late run owns the case; late run withholds sealed effects | `visible` (A1), `Mut_A1` |
| Run that executed S afresh stands against the seal | B1, `Mut_B1` |
| Case seal and step seal cross | One handler per case, `Mut_B2` |
| Two differing `sealed` rows | H2 with K7: one acceptance per scope, no stored output; `SealFinal` |
| Done run recorded invalid withdraws; rolled back parent drops a child | A2, `Mut_A2` |
| Run never valid withdraws once superseded | Acceptance is a row, `Mut_A2V`, Lean `views_only_fix_forgets` |
| `stale_runs` deletes the run that still owns | `stale` reads `completed`; M1 |
| Sealed-scope effect commits for a rolled back run | A3, Lean `wanted_has_standing_owner` |
| Unsettled child's dropped effect is undone | Acceptance needs `settled`; C1, `Mut_C1` |
| Maintenance deletes the run that orders two undos | Order reads `declared`, `Mut_C2` |
| Conflict resolves itself while a declarer is rolled back | D1, `Mut_D1` |
| `cases` oscillates | H7, Lean `cases_converges` |
| `reissue=` never runs | F1, `Mut_F1` |
| Retry after withdrawal | F2, `Mut_F2` |
| Released effect reads old rows as a crash | Count and window restart at a release; `UnknownIsHonest` |
| Idempotent effect never re-sent | F3, `Mut_F3` |
| Sweep writes over `confirmed` | Steps read the state they act on; `FinalIsStable` |
| Recovery frees the key before the reserve | No reservation exists; `KeyExclusive` |
| Clean refusal forgotten in a crash | F6, `Mut_F6` |
| Window closes between check and request | H5 |
| "At least one attempt"; two runtimes | Not a property; H2 |

## Results

Scenario constants in `mk.sh` are identical to `formal/spec/mk.sh`; only three mutation configs are added. The machine was heavily oversubscribed for most of the session (load average 40 to 230, 22 to 29 GB in the memory compressor), so times are not comparable with the baseline's.

| Config | Properties | Verdict | Distinct states | Depth | Time | Workers | Baseline states |
|---|---|---|---|---|---|---|---|
| Tree | all 37 | holds | 352,609 | 42 | 5m50s | 2 | 870,017 |
| Await | all 37 | holds | 747,957 | 41 | 40m19s | 2 | 1,883,994 |
| Order | all 37 | holds | 941,770 | 40 | 23m20s | 2 | 1,244,757 |
| Step | all 37 | holds | 326,071 | 27 | 5m47s | 2 | 1,618,732 |
| Pend | all 37 | holds | 1,064,886 | 38 | 22m26s | 2 | 2,488,216 |
| Operator | all 37 | holds | 375,942 | 42 | 5m08s | 2 | 990,493 |
| Reissue | all 37 | holds | 248,837 | 36 | 8m45s | 2 | 581,692 |
| Deep | safety 31 | holds | 3,964,935 | 48 | 15m56s | 4 | 10,740,031 |
| Stale | safety 31 | holds | 1,962,694 | 40 | 12m33s | 4 | 8,782,849 |
| Full | safety 31 | holds | 261,492 | 38 | 9m34s | 2 | 1,504,631 |

Mutations, all violated: `Mut_A1` CaseSealOwns (344 states), `Mut_A2` WithdrawalDecided (437), `Mut_A2V` WithdrawalDecided (1,940), `Mut_A4` SealedRunIsLive (655), `Mut_B1` StepSealRespected (197), `Mut_B2` StepSealRespected (588), `Mut_C1` NoUndoWhileUndecided (4,461), `Mut_C2` UndoNewestFirst (172,228), `Mut_C3` NoUndoWhileUndecided (19,739), `Mut_C3V` NoUndoWhileUndecided (70,887), `Mut_D1` NoContestedCommit (826), `Mut_F1` temporal EntitledIsAdmitted (92), `Mut_F2` NoStaleRetry (225), `Mut_F3` IdemFinalWasSent (992), `Mut_F6` UnknownIsHonest (116), `Mut_F8` temporal EntitledIsAdmitted (1,152), `Mut_F9` GivenUpIsDead (124), `Mut_F10` UnknownReissueIsChosen (17,030), `Mut_M2` SealFinal (5,856), `Mut_UR` RetryableIsRetried (4,467), `Mut_UF2` NoStaleRetry (10,915), `Mut_UF3` IdemFinalWasSent (7,428), `Mut_UF6` UnknownIsHonest (10,948). Each in under 40 s.

Witnesses, all reached (trace length in states):
- Tree: W_Compensated 12, W_TwoCompensated 23, W_ChildSealed 8, W_Unknown 6, W_Failed 5, W_Released 7, W_Retried 6, W_Maintained 10, W_UndoWithdrawn 11, W_ConflictSeen 8, W_UndoWaits 11, W_HeldOwned 6, W_Unsettled 5, W_BothConfirmed 16, W_UndoRetried 13, W_UndoRetriedDone 14, W_UndoRetryWithdrawn 14, W_UndoFailed 12, W_UndoUnknown 14, W_UndoResent 14, W_FinishedDropped 15
- Await: W_ChildSealed 8, W_Compensated 14, W_Failed 7, W_Unknown 8, W_ReissueConfirmed 11, W_FailedReissued 11, W_UnknownReissued 13, W_BothWritten 13
- Reissue: W_UnknownReissued 13, W_BothWritten 13, W_ConflictSeen 6, W_Resolved 2
- Step: W_StepSealed 5, W_StepSealedUnaccepted 6, W_ParentSealed 6, W_Maintained 9, W_Released 7
- Operator: W_Resolved 2, W_UndoFailed 12
- Order: W_TwoCompensated 18, W_UndoWaits 12, W_UndoUnknown 16, W_UndoRetryWithdrawn 16, W_Maintained 9
- Pend: W_Unsettled 5, W_ChildSealed 8, W_Compensated 13

Witness definitions that differ from the baseline: `W_Released` is `retryable` to `open` (no reservation to release); `W_UndoWithdrawn` is "an eligible undo stops being eligible with no request sent"; `W_Retried` and `W_StepSealedUnaccepted` are new.

Lean: `./lean-check.sh` exits 0, 47 theorems, no `sorry`, axioms `propext`, `Quot.sound`, `Classical.choice` only. The five record files compile into this directory's `.build/`.

## What I tried that failed

- **Acceptance as a view (`Mut_A2V`)**, the `viewsOnly` rule. Trace on `Order`, 10 states: C's run declares `e`, and `e` is `attempting`. x changes, so P is rolled back and C is unsettled. z changes; C's next run omits `e`, is done and current, so the view completes it. `e` is an orphan with no valid run having omitted it.
- **Acceptance as truncation** (delete older runs instead of writing a row). Not model checked. It makes maintenance visible, so M1 would have to go, and `decided` cannot tell an accepted first run from an unaccepted one.
- **Effect rows as a view (`Mut_C2`)** and **child rows as a view (`Mut_C3V`)**: maintenance deletes the linking run.
- **Declarers from IDs**: the engine lets several cases declare one effect and several parents declare one child. Not checked by TLC (the spec has one parent and one child).
- **A global undo order in place of `related`**: fails L6 when an unrelated later orphan's undo ended `failed`. Argued, not run.
- **`retryable` without a row (`Mut_F6`, `Mut_UF6`)**, and **`retryable` as `released`** (unbounded retries; argued, not run).
- **`retryable` as `admitted` again**, keeping the reservation. It passed the mutation configs. I replaced it with removing the reservation, which removes the same number of states and one transaction per admission.
- **Step seal from body acceptance**: `W_StepSealedUnaccepted`. No section 5 property fails without step seals; the reason to keep them is the run-once contract.
- **Deleting the run a step seal names (`Mut_M2`)**: `SealFinal` fails.

## Implementation impact (relative to section 9 of `formal/MODEL.md`)

- **Tables.** `accepted(run_id, scope, at)` replaces `accepted_runs` and the case and scope rows of `seals`. `declared(workflow, case_id, kind, ref)` replaces the two declarer tables, written by one `INSERT ... SELECT` in `_record`. `outbox` loses `admitted` and `compensated`.
- **Views.** `finished` and `seal_state` become joins of `accepted` with `runs` and the `scope` intents (base tables, so no new recursive edge into `cases`). `effect_state` gains one left join for `compensated`; `key_holders` and `voided` drop theirs. `stale_runs` keeps its existing guard for a run that sealed a scope.
- **Loops.** `Effects.handle` reads `eligible`, writes `attempting`, executes; the two-phase `_admit`, `_recheck` and the `admitted` recovery case go away (baseline K5 changes 8 and 9 are not needed). `_confirm` writes one row. `Sealer.handle` is one path with a scope. Recovery has two cases.
- **Costs.** A seal's output is a join, not a column. A consumer reading `outbox` for `state = 'compensated'` must read `effect_state`. A retained child's `expires_at` needs a home other than the case seal row.

## What you should check

1. **Removing `admitted` overlaps with any angle that touches the gate**, and it removes the row a multi-runtime design would most likely start from. The baseline's DD7 already took that position for seals. If another angle keeps the reservation, "`retryable` is `admitted` again" is the compatible alternative.
2. **An accepted run that asked to end is always finished.** Only Settler scheduling choices are lost, but confirm nothing unmodelled (retained children, cancellation) depends on "accepted, asked to end, not yet sealed".
3. **The retention rule M2** ties a seal's output to a run row. If another angle changes what maintenance deletes, `Mut_M2` must still fail.
4. **`Await` took 40m19s at 2 workers**, under the 45-minute limit but close, on an overloaded machine.
5. **Two spec edits were made while scenario runs were in progress**: a conjunct reorder in `Eligible` (state test first) and a stronger `W_StepSealedUnaccepted`. `Operator` and `Reissue`, the two that had started on the earlier text, were rerun on the final text with identical state counts and depths. `Order` started within about a minute of the reorder, so I cannot prove which text it parsed; the reorder is semantically neutral. Mutations and witnesses were all run on the final text.
6. The baseline's `out/Step.W_UndoRetried.log` shows that witness reached, but `Step.cfg` has `MaxUndoFails = 0`, which makes it unreachable in both specs. It is not in the baseline's claimed witness list, and I left it out.

## Files

- `/Users/sjwiesman/mz-agents/formal/simplify/state/MODEL.md` (self-contained, same structure as the baseline, results filled in, section 12 compares with the baseline)
- `/Users/sjwiesman/mz-agents/formal/simplify/state/Model.tla`
- `/Users/sjwiesman/mz-agents/formal/simplify/state/Model.lean`
- `/Users/sjwiesman/mz-agents/formal/simplify/state/mk.sh`, `check.sh`, `wit.sh`, `wit-all.sh`, `lean-check.sh`, `results.sh`, `mine.sh` (lists or stops only this directory's TLC runs, by working directory)
- 33 `.cfg` files; TLC logs under `out/` (git-ignored)