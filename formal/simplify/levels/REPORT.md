# Fewer commitment levels: report (angle directory `/Users/sjwiesman/mz-agents/formal/simplify/levels/`)

**REPORT.md was not written.** The harness refused the Write call for a report file ("Subagents should return findings as text"), and I did not work around it. This message is the full REPORT.md content; save it to `/Users/sjwiesman/mz-agents/formal/simplify/levels/REPORT.md` if you want the file. Every other deliverable is in place. Nothing outside `formal/simplify/levels/` was edited, nothing committed.

Files:
- `/Users/sjwiesman/mz-agents/formal/simplify/levels/MODEL.md` (self-contained, same structure as `formal/MODEL.md`, results filled in)
- `/Users/sjwiesman/mz-agents/formal/simplify/levels/Model.tla`, `mk.sh`, `check.sh`, `wit.sh`, `witnesses.sh` (runs every witness), 36 `.cfg` files, logs in `out/`
- `/Users/sjwiesman/mz-agents/formal/simplify/levels/Model.lean`, `lean.sh` (compiles the five record files of `formal/lean` into `.build/` here), `lean-toolchain`

## Verdict

**Partly simpler.** The stored commitment facts go from two to one, and the predicates over them form one chain. The number of gates does not go below two.

- **One fact.** The model stores the acceptance of a run and nothing else about commitment. The case seal is the acceptance of a run that asked to end the case. `base(c)`, the newest accepted run, is the only thing any relation reads of it.
- **One chain.** `exists ⊇ settled ⊇ stands ⊇ decided`, each one conjunct on the one before. `completed` is gone: it is "accepted". `decided` is `stands` and "the latest run is the base". `owning` is "the runs from the base to the latest". `stale` is "not owning". `finished` is "the base asked to end".
- **Two gates remain.** `stands` gates admissions and acceptance. `decided` gates undo. Neither can replace the other (`Mut_L1`, `Mut_L2`, `Mut_L3`). `settled` remains as the level a scope seal needs.
- **Liveness under hold is unchanged.** O5 fixes `decided` as the bar for an undo. With `stands` as the bar every property except O5 holds on `Tree`, `Order` and `Pend` (`Try_L2_*`), so the cost of DD3 is the cost of O5 and of no other property. That is a decision for the user, not something I traded.

## Simplicity score

| Measure | Before | After | Note |
|---|---|---|---|
| Rules | 8 | 8 | K7 has two jobs where it had three. |
| Settler jobs | 3: accept, case seal, scope seal | 2: accept, scope seal | |
| Stored commitment facts | 2: acceptance row, case seal row | 1: acceptance row | Scope seal unchanged. |
| State rows, MODEL.md section 2 | 12 | 12 | "Seals" holds scope seals only. |
| Derived relations, section 3 | 29 | 28 | Out: `visible`, `completed`, `sealable(c, '')`. In: `base`, `finished`, which were state. |
| Relations with an arm for a finished case | 5: `visible`, `latest`, `completed`, `owning`, `stale` | 1: `latest` | |
| Commitment predicates | 3 independent (`stands`, `completed`, `decided`) plus `settled` | 1 chain of 3 (`settled`, `stands`, `decided`) | |
| Stored tables the implementation needs | 8: `runs`, `intents`, `effect_declarers`, `case_declarers`, `accepted_runs`, `seals`, `outbox`, `conflict_resolutions` | 7: no `accepted_runs` | A case-scope row of `seals` is an acceptance. |
| Outbox states | 9 | 9 | Not this angle. |
| TLA+ variables | 27, plus run field `acc` | 27, no `acc` | `cseal` out, `base` in. |
| TLA+ actions | 17 | 17 | `Check` takes 2 jobs where it took 3. |
| TLA+ spec lines | 909 | 927 | Derived relations: 143 lines where they took 151. The growth is checks: 4 mutation switches, 2 properties, 3 witnesses. |
| TLA+ properties checked | 37 | 39 | X1 `LevelsNest`, X2 `BaseAdvances` added. |
| Mutation configs | 20 | 24 | `Mut_K4`, `Mut_L1`, `Mut_L2`, `Mut_L3` added. |
| Lean theorems | 40 | 47 | None dropped. 588 lines to 716. |
| Distinct states, same bounds | Tree 870,017. Stale 8,782,849. Deep 10,740,031 | Tree 226,361. Stale 1,275,467. Deep 2,456,407 | See "State counts". |

The line counts went up, not down. The simplification is in the definitions, not in file size.

## What changed and why it is still correct

**C1. The case seal is the acceptance of a run that asked to end.**
- Before: two rows, two Settler jobs. `acceptable(c)` and `sealable(c, '')` differ in one conjunct, `ends`, and the seal also accepts its run (DD1).
- After: one row, one job. `acceptable(c)`: `c` stands, is not decided, latest run done. `finished(c)`: the base asked to end.
- Why correct: `ends` is a field of the run, not of the state. So this model is the baseline restricted to schedules in which a run that asked to end is never accepted by the accept job. Map a state here to a baseline state by `cseal[c] = base[c]` when the base asked to end, else 0, and `acc` true for every run that was the base. An accept step for an ending run maps to the baseline's seal step, any other accept step to its accept step, every other step to itself, and every derived relation agrees under the map. Every baseline safety property therefore holds by inclusion. TLC checks them again, and checks liveness, which inclusion does not give.
- Relies on: S1 (no run of a finished case is acceptable, one handler per case), S7 (it is O1 for an ending run), L3.
- Behavior removed: the baseline could accept an ending run, see it rolled back before the seal, and re-run the case. Here the acceptance finishes the case. MODEL.md section 11 states it.

**C2. `base(c)` is the only reading of acceptance.**
- Before: a set of accepted runs read as `completed(r)` by `owning`, `stale` and `decided`.
- After: `owning(c)` is the runs from `base(c)` to `latest(c)`. `decided(c)` is `stands(c)` and `latest(c) = base(c)`. `stale` is a recorded run not in `owning`.
- Why correct: each reader used only the newest acceptance. "Latest run is accepted" is "latest run is the base" because acceptances are written in version order (X2). `completed` is "done and accepted", and only a done run is accepted (O1).
- Relies on: O1, X2, M1. Lean `base_older`, `base_newer`, `maintenance_invisible`, `late_maintenance_invisible`.

**C3. A finished case has no arm of its own except in `latest`.**
- `latest(c)` is the base for a finished case. `owning` is then the one sealed run, `stale` every other run, and `decided` holds.
- Why correct: S2 and S4 checked as before. `Mut_A1` violates S2. Lean `sealed_owning`, `sealed_owns`, `sealed_effect_not_orphan` hold without the hypothesis that the sealed run is done (`sealed_accepted` derives it). New `finished_decided`.
- Relies on: S2, S3, S4, S5. Counterexamples Sealer C1, C2, `Pending_asis`.

**C4. The levels are one chain.**
- `stands(c)`: settled, latest run neither failed nor rolled back. The conjunct "`c` is in `cases`" is dropped: a settled case exists. `decided(c)`: stands, and latest run is the base.
- Why correct: `decided` here implies the baseline's, and equals it on reachable states. Lean proves the equivalence for every state with `completed` as "done and accepted" (`decided_iff`) and the nesting (`levels_nest`). TLC checks the nesting as X1.
- Relies on: O4, O5, X1.

## Property table

"Same" means the TLA+ text is the baseline's with `cseal[c]` read as `base[c]`. TLC result is on every scenario config that checks the property.

| # | Property | TLC | Lean | Restatement and why not weaker |
|---|---|---|---|---|
| S1 | SealFinal | holds | `seal_is_final`, `record_sealed` | For a case: once finished, `base` does not change and the sealed run keeps its content. Baseline's clause under the map of C1, plus the run's content. Stronger. |
| S2 | CaseSealOwns | holds | `sealed_owning` | Same. |
| S3 | SealedEffectsKept | holds | `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` | Same. |
| S4 | SealedRunIsLive | holds | `finished_decided` | Same, plus "the case exists". Stronger. |
| S5 | NoLateOwner | holds | | Same. |
| S6 | StepSealRespected | holds | | Same. |
| S7 | SealedWasValid | holds | | Same. It is O1 for an ending run. |
| O1 | AcceptedWasValid | holds | | "The base was valid" in every state. Every accepted run is the base right after its acceptance and the history of valid runs only grows, so it covers every acceptance. Equivalent. |
| O2 | WithdrawalDecided | holds | `orphan_only_if_decided`, `unaccepted_orphans_nothing` | Same. |
| O3 | ChildDropDecided | holds | | Same. |
| O4 | NoHeldCommit | holds | `wanted_has_standing_owner`, `held_never_wanted` | Same. Written from base facts, does not read `stands`. |
| O5 | NoUndoWhileUndecided | holds | `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `undo_retry_waits` | Same text over `decided`, which implies the baseline's. At least as strong. |
| G1 to G14 | Gate | hold | as in the baseline | Same. |
| U1 | UndoNewestFirst | holds | `undo_newest_first`, `undo_one_at_a_time`, `undo_retry_newest_first` | Same. |
| U2 | UndoOnlyConfirmed | holds | | Same. |
| M1 | MaintenanceInvisible | holds | `maintenance_invisible`, `late_maintenance_invisible` | Relations compared add `stands`, `decided`, `finished`. Stronger. `stale` deletes the same runs as the baseline's two arms. |
| R1 | Convergence of `cases` | | `cases_converges` | Same. |
| L1 | Converges | holds | | `Stable` has no "case seal offered" conjunct. Whenever the baseline's `sealable(c, '')` holds, `acceptable(c)` holds here, so `Stable` here implies the baseline's. |
| L2 | Reactive | holds | | Same. |
| L3 | DoneIsDecided | holds | | "Newest run is accepted" reads "newest run is the base". |
| L4 | Settles | holds | | Same. |
| L5 | EntitledIsAdmitted | holds | `reissue_eligible` | `Entitled` spells out `valid` from `stands`, so `Mut_L1` cannot weaken the property along with the rule. Equal with every rule on. |
| L6 | OrphanIsUndone | holds | | Same. |
| X1 | LevelsNest | holds | `levels_nest`, `decided_iff` | New. |
| X2 | BaseAdvances | holds | | New. |

No property is dropped or weakened. S7 is redundant given O1 in this model and is still checked. Liveness (L1 to L6) is not checked on `Deep`, `Stale`, `Full`, as in the baseline.

## Counterexample table

| Counterexample | Property | What excludes it here |
|---|---|---|
| Run recorded after the case seal owns the case | S2, S3, S4, S5 | `latest` of a finished case is its base (C3). `Mut_A1`. Lean `late_record_invisible`. |
| Late run suspends and withholds the sealed run's effects | S4 | Same. Lean `finished_decided`. |
| Run that executed S afresh stands against the seal of S | S6, S5 | K2 unchanged. `Mut_B1`. |
| Case seal and step seal cross between recheck and write | S6 | K7 one handler per case, unchanged. `Mut_B2`. |
| Two differing `sealed` rows | S1 | H2. For a case: no run of a finished case is acceptable, and a record accepts nothing (Lean `record_sealed`). |
| Done run recorded invalid withdraws | O2 | Only the base bounds `owning`, a record accepts nothing. `Mut_A2`. Lean `unaccepted_orphans_nothing`. |
| Rolled back parent run drops a child | O3 | Same. `Mut_A2` config checks O3 too. |
| Run never valid withdraws once superseded | O2 | Acceptance is a row written after a recheck. `Ownership.views_only_fix_forgets`, `orphan_only_if_decided`. |
| `stale_runs` deletes the run that still owns | M1 | `stale` is the complement of `owning`. Lean `maintenance_invisible`, `late_maintenance_invisible`. |
| Sealed-scope effect commits for a rolled back run | O4 | K4 unchanged. Lean `wanted_has_standing_owner`. Lean only, as in the baseline. |
| Unsettled child's dropped effect is undone | O2, O5 | Acceptance needs `stands`, which needs `settled`. Undo needs `decided`. `Mut_C1`. Lean `no_undo_for_unsettled_declarer`. |
| Maintenance deletes the run that orders two undos | U1, M1 | K6 unchanged. `Mut_C2`. |
| Conflict resolves itself while one declarer is rolled back | G11 | K5 unchanged. `Mut_D1`. |
| Revisit handler re-declares its orphan, `cases` oscillates | R1 | H7 unchanged. Lean `cases_converges`. |
| `reissue=` after a failure never runs | L5 | K5.6 unchanged. `Mut_F1`. |
| Retry sent after the effect was withdrawn | G10 | K5.4 unchanged. `Mut_F2`. |
| Released effect reads its old rows as a crash | G8 | K5.4 unchanged. |
| Recovery never re-sends an `Idempotent` effect with `max_attempts` 1 | G9 | K5.5 unchanged. `Mut_F3`. |
| Sweep writes over `confirmed` | G7, G5 | K5.7 unchanged. |
| Recovery frees the key between `released` and the reserve | G5, G7 | K5.7 unchanged. |
| Clean refusal forgotten in a crash | G10, G8 | K5.3 unchanged. `Mut_F6`. |
| Window closes between its check and the request | G3 | H5 unchanged. |
| "At least one attempt per admitted effect" | L4, G9 | Not a property, as in the baseline. |
| Two runtimes adopt one effect | G2 | H2. Out of scope. |

## Results

Bounds are the baseline's, unchanged. TLC ran with 2 workers per config, 6 GB heap, at most two configs at once. The machine load average was 60 to 280 throughout, so times are not comparable with the baseline's. All runs below are on the final spec text.

### Scenario configs

| Config | Properties | Verdict | Distinct states | Depth | Time | Baseline states |
|---|---|---|---|---|---|---|
| Tree | all 39 | holds | 226,361 | 44 | 266 s | 870,017 |
| Await | all 39 | holds | 646,517 | 40 | 1540 s | 1,883,994 |
| Order | all 39 | holds | 747,791 | 43 | 1615 s | 1,244,757 |
| Step | all 39 | holds | 397,978 | 29 | 247 s | 1,618,732 |
| Pend | all 39 | holds | 1,032,400 | 40 | 1761 s | 2,488,216 |
| Operator | all 39 | holds | 248,488 | 44 | 347 s | 990,493 |
| Reissue | all 39 | holds | 244,634 | 37 | 545 s | 581,692 |
| Deep | safety 33 | holds | 2,456,407 | 50 | 1204 s | 10,740,031 |
| Stale | safety 33 | holds | 1,275,467 | 42 | 876 s | 8,782,849 |
| Full | safety 33 | holds | 415,253 | 43 | 529 s | 1,504,631 |

No config ran past 45 minutes.

### Mutation configs (each must be violated; all 24 are)

| Config | Violated | States | Depth |
|---|---|---|---|
| Mut_A1 | CaseSealOwns | 284 | 8 |
| Mut_A2 | WithdrawalDecided | 234 | 8 |
| Mut_A4 | SealedRunIsLive | 530 | 9 |
| Mut_B1 | StepSealRespected | 197 | 8 |
| Mut_B2 | StepSealRespected | 586 | 10 |
| Mut_C1 | NoUndoWhileUndecided | 8,837 | 14 |
| Mut_C2 | UndoNewestFirst | 261,987 | 19 |
| Mut_C3 | NoUndoWhileUndecided | 43,907 | 15 |
| Mut_D1 | NoContestedCommit | 1,231 | 10 |
| Mut_F1 | EntitledIsAdmitted (temporal) | 95 | |
| Mut_F2 | NoStaleRetry | 383 | 8 |
| Mut_F3 | IdemFinalWasSent | 1,494 | 11 |
| Mut_F6 | UnknownIsHonest | 748 | 9 |
| Mut_F8 | EntitledIsAdmitted (temporal) | 940 | |
| Mut_F9 | GivenUpIsDead | 136 | 12 |
| Mut_F10 | UnknownReissueIsChosen | 20,411 | 19 |
| Mut_UR | RetryableIsRetried | 8,846 | 14 |
| Mut_UF2 | NoStaleRetry | 18,055 | 16 |
| Mut_UF3 | IdemFinalWasSent | 12,548 | 16 |
| Mut_UF6 | UnknownIsHonest | 30,940 | 18 |
| Mut_K4 (new: an effect commits only for a case that stands) | NoHeldCommit | 98 | 6 |
| Mut_L1 (new: admission needs `stands`, not `decided`) | EntitledIsAdmitted (temporal) | 11 | |
| Mut_L2 (new: undo needs `decided`, not only `stands`) | NoUndoWhileUndecided | 28,109 | 16 |
| Mut_L3 (new: undo needs `decided`, not only "latest run accepted") | NoUndoWhileUndecided | 8,837 | 14 |

`Mut_A2` changed meaning with the vocabulary: "a run is accepted by a recheck, never at its record" (off: a done run becomes the base when recorded). Same rule A2, same property violated.

### Witnesses (each must be reached)

- Tree: W_Compensated, W_TwoCompensated, W_ChildSealed, W_Unknown, W_Failed, W_Released, W_Maintained, W_UndoWithdrawn, W_ConflictSeen, W_UndoWaits, W_HeldOwned, W_Unsettled, W_UndoRetried, W_UndoRetriedDone, W_UndoRetryWithdrawn, W_UndoFailed, W_UndoUnknown, W_UndoResent, W_FinishedDropped, plus new W_AcceptedOpen (decided and unfinished) and W_Reaccepted (base moves to a newer run): all reached.
- Await: W_FailedReissued, W_ReissueConfirmed, W_UnknownReissued, W_BothWritten, W_Unknown, W_Failed, W_ChildSealed, W_Compensated, plus new W_StandsUndecided (stands on a pending run, not decided): all reached.
- Reissue: W_FailedReissued, W_UnknownReissued, W_ConflictSeen, W_Resolved: all reached.
- Step: W_StepSealed, W_ParentSealed: reached.
- Operator: W_Resolved, W_UndoFailed: reached.
- Order: W_TwoCompensated, W_UndoWaits, W_UndoUnknown, W_UndoRetryWithdrawn, W_AcceptedOpen, W_Reaccepted: all reached.
- Pend: W_Unsettled, W_ChildSealed, W_Compensated, W_StandsUndecided: all reached.

Every witness the baseline's section 10 names is reached. One extra probe was not: `Step W_Reaccepted`. That is expected: P ends in `Step`, so its first acceptance is its seal and its base never moves. `witnesses.sh` still lists that line; it is not a claimed witness in MODEL.md.

### Experiments

`Try_L2_*`: `L2` off (undo wait reads `stands`), all properties except O5, liveness included.

| Config | Verdict | States | Depth | Time |
|---|---|---|---|---|
| Try_L2_Tree | holds | 228,407 | 44 | 284 s |
| Try_L2_Order | holds | 954,663 | 43 | 1769 s |
| Try_L2_Pend | holds | 1,092,628 | 40 | 1859 s |

### Lean

`./lean.sh`: silent. 47 theorems, no `sorry`, no axiom declared. Record files are compiled into `.build/` here and not edited. I did not run `#print axioms`.

Hypothesis changes against the baseline, for the coordinator to judge:
- `sealed_owning`, `sealed_owns`, `sealed_effect_not_orphan` lose "the sealed run is done".
- `late_record_invisible` and `record_world` gain "the recorded run is not accepted". K1 gives it: a record accepts nothing. Without a separate seal row, a record that carried an acceptance would move the base.
- New: `levels_nest`, `decided_iff`, `sealed_accepted`, `finished_decided`, `record_sealed`, `base_older`, `base_newer`, `late_maintenance_invisible` (and `asSealed_completed` restated).
- Two facts about reachable states stay TLC's, not Lean's: an accepted run is done (O1), acceptances are in version order (X2).

### State counts

Counts fall 1.7x to 6.9x at the same bounds. Two causes, both in the model:
- The baseline kept `acc` on every run. Flags of runs older than the newest accepted one are read by nothing and told states apart.
- The baseline had two paths to a finished case (accept then seal, or seal). This model has one.

## What was tried and failed

| Attempt | Result |
|---|---|
| One gate: admissions need `decided` | `Mut_L1`, `EntitledIsAdmitted` violated on `Await` with no input change, 11 states. C's run declares `e` and awaits it, so it is pending, never accepted, C never decided, `e` never admitted, the run pending for ever. |
| One gate: undo needs only `stands` | `Mut_L2`, O5 violated on `Pend`, 16-state trace. P declares C and awaits `f`, so P's run is pending. C commits `e2`, re-runs without it, and that run is accepted (which seals C). The undo of `e2` passes its recheck while P, which asked for `e2` through C, stands on a pending run. Every other property holds with this bar (`Try_L2_*`). |
| `decided` without `stands` (latest run accepted, valid or not) | `Mut_L3`, O5 violated on `Tree`, 14-state trace. P's run 2 omits `f`. x changes back between the Settler's recheck and its write, so run 2 is accepted and rolled back. The undo of `f` passes while P is due a re-run that declares `f` again. |
| No stored fact: acceptance as a view | Excluded by the record file `Ownership.views_only_fix_forgets`. With acceptance at the record and no recheck, `Mut_A2` violates `WithdrawalDecided`. |
| `finished` as "some accepted run asked to end" | Not maintenance-safe for every Lean state: pruning runs older than the base can delete an older accepted ending run. `finished` reads the base instead. |
| Scope seal on `stands` in place of `settled` | Not adopted, not run. No section 5 property forbids it, but it discards the work of a step whose run failed or was rolled back outside the step (DD12), and `settled` stays in the chain anyway. |
| `settled` reading acceptance (reverse of DD2) | Not checkable at these bounds: the spec has no parent that reads its child's result, which is the deadlock DD2 names. Left as argued, as in the baseline. |

## Implementation impact (relative to section 9 of `formal/MODEL.md`)

- **Tables.** `accepted_runs` is not added. `seals` keeps its shape. A case-scope (`''`) row is an acceptance naming a run, one per accepted run. `reserved`, `released`, `sealed` are not used for the case scope.
- **Views.**
  - `base`: newest case-scope row per case (`seal_state` computes it today).
  - `finished`: `base` joined to `runs` where the run asked to end; output and input come from the run. Readers unchanged.
  - `case_runs` is not added. `latest` is `base` for a finished case, else the newest run.
  - `owning_runs`: runs with a version from `base` to `latest`. `latest_done` removed.
  - `stale_runs`: `runs` anti-joined to `owning_runs`.
  - `decided`: `standing` joined to `base` on the latest run. `undo_waits` reads it.
  - `acceptable`: `standing`, not `decided`, latest run done. `sealable` has scope arms only.
- **Loops.** The Settler has one case job: recheck `acceptable`, insert one row. It does not ask whether the run ends the case and has no second pass to seal an accepted run. `Sealer.recover`, `reserved`, `released` go, as in the baseline. The case seal's retention stamp moves to the acceptance row of an ending run.
- **User-visible.** A run that returns and is accepted finishes its case in that write.
- **Unchanged.** K1, K2, K5, K6, K8, declarer tables, outbox, recovery.

## Not finished, and what to check

- REPORT.md is not on disk (see top).
- The "same number of stored tables minus one" claim depends on putting acceptances in `seals` as case-scope rows. If you prefer a separate `accepted_runs` table and no case-scope seal rows, the table count is unchanged and only the row kinds drop.
- C1 removes a baseline behavior (accept an ending run, then re-run before sealing). I argue it is a restriction of the baseline, so safety is inherited; confirm the user accepts "acceptance of an ending run is final" as the intended semantics.
- `Tree` no longer exercises "C's accepted, unsealed run withdraws", because C ends there. Withdrawal by an accepted run of an open case is exercised on `Order` (both open) and by P on `Tree`; withdrawal by the sealing run itself is exercised on `Tree` and `Pend`.
- The TLA+ spec tracks only `base[c]`, not the set of acceptances. This rests on X2 (`BaseAdvances`, checked) and on one case slot in the Settler.
- If the user is willing to restate O5 over `stands`, the model drops to one gate plus the base, and liveness under hold improves (undos stop waiting on unrelated pending approvals). `Try_L2_*` shows nothing else breaks at these bounds. I did not do this because it weakens O5.
- `MODEL.md` section 9 line references to today's SQL views were carried over from the baseline and adjusted by reading `sealer.py` only; the view-level changes were not checked against the SQL files.