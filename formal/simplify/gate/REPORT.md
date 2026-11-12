# Report: a simpler gate

Angle: one effect lifecycle for the gate (K5), its outbox, recovery, reissue and undo. Files: `MODEL.md`, `Model.tla`, `mk.sh`, `check.sh`, `wit.sh`, `witnesses.txt`, `Model.lean`, `check-lean.sh` in this directory. Baseline: `formal/MODEL.md`, `formal/spec`, `formal/lean` at commit 67fc3a7.

## Verdict

**Simpler.** The gate has two steps and six outbox states where the baseline has six steps and nine states. Retry, recovery, the first request, and the request after an effect was dropped and declared again are one transition. The idempotency classes are one parameter. Every property of section 5 holds at the baseline bounds, every counterexample of section 8 is excluded, every witness is reached and every mutation is violated. Conflict handling (DD5) is not simpler: both arms of `wants` are needed for G11 as stated.

Rules K1 to K4, K7, K8 and maintenance are the baseline rules, unchanged.

## Simplicity score

| Measure | Baseline | Gate |
|---|---|---|
| Rules (K1 to K8, maintenance, recovery) | 10 | 10 |
| Numbered parts of K5 | 7 | 5 |
| Outbox states | 9: `none`, `admitted`, `released`, `attempting`, `retryable`, `confirmed`, `failed`, `unknown`, `compensated` | 6: `idle`, `attempting`, `confirmed`, `failed`, `unknown`, `compensated` |
| Outbox row kinds the runtime writes | 8 | 6 (`admitted` and `released` are not written) |
| Edges of the effect lifecycle | 13 | 7 |
| Idempotency parameters per action | class and `ttl` | `ttl` (`NotIdempotent` is `ttl` 0) |
| Derived relations (section 3) | 29 | 28 (`eligible` is `admissible`) |
| Stored tables | `runs`, `intents`, `effect_declarers`, `case_declarers`, `accepted_runs`, `seals`, `outbox`, `conflict_resolutions` | the same 8 |
| Views of the gate | 11 | 10 (`eligible` removed) |
| Gate functions in `rt/effects.py` | `handle`, `_admit`, `_recheck`, `execute`, `recover`, `sweep`, `_adopt`, `_recover_one` | `handle`, `attempt`, `send`, `sweep` |
| TLA+ variables | 27 | 26 (`hasAtt` removed) |
| TLA+ actions | 17, of which gate 6: `Reserve`, `Recheck`, `Act`, `Retry`, `Resend`, `Unknown` | 13, of which gate 2: `Attempt`, `Send` |
| Spec lines, whole file | 909 | 913 |
| Spec lines, K5 and K6 actions | 119 | 78 |
| Rule switches in the spec (`Off`) | 20 | 25 |
| Properties checked by TLC | 37 | 38 (G4 is two properties) |
| Mutation configs | 20 | 25 |
| Witnesses | 37 | 40 |
| Lean theorems | 39 (`formal/MODEL.md` says 40, the file has 39) | 45 |
| Design decisions | 17 | 20 |
| Distinct states, `Tree` | 870,017 | 518,226 |

The whole spec file is about as long as before because it gained five rule switches, three witnesses and one property. The lifecycle itself shrank by a third.

## What changed and why it is still correct

### C1. No reservation (DD18)

- **Baseline.** `Reserve` writes `admitted` for an eligible effect. `Recheck`, in a later transaction, reads `admissible` and the key again and writes `attempting` or `released`. Recovery sends an `admitted` effect to the recheck.
- **Gate.** One step, `Attempt`: the handler reads `admissible` and writes `attempting`.
- **Why correct.** With one runtime (H2) and one handler per key (K5.5), the reservation excludes nobody: no other writer can put a row on the key between the read and the write. This is the argument of DD7 for case seals, applied to keys. Up to C5 and C7, each behavior of the gate model is a behavior of the baseline in which `Reserve` runs immediately before `Recheck`, and each baseline behavior in which the recheck releases is one in which the gate model does nothing. O4, O5, G11, G13 and U1 are checked at the `attempting` row, which is the instant the baseline checks them.
- **Counterexample it removes by construction.** Gate `sweep_gap` (recovery frees the key between `released` and the reserve): no such rows exist.

### C2. An effect between two attempts is idle and holds no key (DD19)

- **Baseline.** A clean `retryable` refusal writes `retryable`, which keeps the key. `Retry` reads `admissible` and writes `attempting` or `released`. The count and the window restart at `released`.
- **Gate.** The `retryable` row makes the effect `idle`, the state of an effect with no row. A retry is `Attempt`. Nothing is released because nothing is held.
- **Why correct.** An idle effect is known not to have written (G1, G6), so G5 needs no lock for it. The hold never decided who goes next: in the baseline a `retryable` effect that is valid and unconflicted blocks every other version of its key through `conflict` as well as through the lock, and one that is not is released at its retry recheck. `RetryKeepsKey` checks this in every config: no effect gets an `attempting` row while another effect of its key is between two attempts, valid and unconflicted. Lean `key_not_taken_from_wanted` proves it from the conflict rule for every state. So each gate behavior maps to a baseline behavior where the retry recheck of the dropped effect runs first.
- **Properties it relies on.** G4 as restated, G5, G10 (`Mut_F2`, `Mut_UF2`), G11.
- **Counterexample it removes by construction.** Gate `retry_naive` (a released effect reads its old rows as a crash): no `released` row exists, and an idle effect is never uncertain.

### C3. One step before every request, with two cases (K5.1)

- **Baseline.** `Recheck`, `Retry`, `Resend` and `Unknown` are four actions with four guards.
- **Gate.** `Attempt` has two cases by the state the handler reads. Idle: `admissible`, else nothing. Uncertain: window open, else `unknown`. Recovery and the sweep are this step.
- **Why correct.** The two cases partition the states that are not final. An idle effect has not written, so the only question is whether it should be sent (K4). An uncertain effect may have written, so the only question is whether a duplicate is safe (H5). G10, G9, G2, G3.

### C4. One table for the answer (K5.2)

- **Baseline.** `Act` nests the cases uncertain or not, attempt left or not, undo or not, in five branches.
- **Gate.** `ok` confirms. A `retryable` refusal with an attempt left puts the effect back where it was: idle if clean, uncertain if dirty. Any other refusal ends it: `failed` if clean, `unknown` if dirty.
- **Why correct.** It is the baseline's function, restated. Lean proves the table for all inputs: `unknown_needs_dirty` (G8), `dirty_never_failed_nor_idle` (G6), `retryable_is_retried` (G14).

### C5. The classes are the window, and the count has one reader (DD9, DD10)

- **Baseline.** `NotIdempotent` and `Idempotent` are two classes with separate guards. The count is read before a resend, with an exception for `Idempotent` (F3). The count and the window restart at a release.
- **Gate.** `NotIdempotent` is an empty window. The count is read only when a `retryable` refusal arrives. The window is read only before an uncertain request. The window opens at the first `attempting` row after the newest `retryable` row. The count never restarts.
- **Why correct.** With an empty window the uncertain case of `Attempt` always writes `unknown`, which is the baseline rule for `NotIdempotent` (G2, `Mut_W`). A `retryable` row is written only for a clean effect, so no write precedes it and timing the window after it is sound under H5 (G3). Because the count is not a guard of any request, the F3 bug has no place to occur: `Mut_F3` puts the guard back and violates G9.
- **Behavior that differs.** An effect that was refused, dropped and declared again continues its count where the baseline starts a new one. An effect that is retried long after a refusal has a window that opens at the retry, where the baseline's opens at the first attempt. No property reads either difference. Section 11 of `MODEL.md` lists the first.

### C6. `eligible` is `admissible`

- **Baseline.** `admissible` is the ownership and conflict conjuncts with a state test. `eligible` adds the key test and a narrower state test. The recheck reads `admissible` and the key.
- **Gate.** `admissible` is: idle, valid, no conflict, no blocker. The agenda and the handler read the same relation.
- **Why correct.** The baseline's recheck reads exactly this conjunction (`RecheckOK`). For a retry the key test is new, and it is implied: an effect blocked at its retry by another effect of its key lost the key to an effect that passed while it was not admissible.

### C7. A refusal may follow a write (DD20, a stronger environment)

- **Baseline spec.** A target that already wrote an effect inside its window never refuses a request for it. Under that assumption the rule "a refusal after an uncertain attempt ends `unknown`, not `failed`" cannot be falsified: with the rule off, the config `Mut_U` holds (298,244 states).
- **Gate spec.** A target may refuse any request. `Mut_U` then violates G6.
- **Why.** The rule is kept because a refusal can come from a gateway in front of the target. The stronger environment is what makes the rule checkable. It adds behaviors and removes none. H5 is restated to say so.

### Not changed

- The key lock and the reissue rule (K5.4, DD13): `blocks` and `yields` as in the baseline.
- The conflict rule (DD5) and the `first` policy (DD14).
- The undo as an effect (DD15, K6). It needed no change: `Attempt` and `Send` apply to it, and `undo_admissible` is its `valid` and `conflict`.
- One handler per key (K5.5, baseline K5.7).

## Property table

"TLC" is the result in every scenario config that checks the property: the seven liveness configs check all 38, and `Deep`, `Stale` and `Full` check the 32 safety properties. "Same" means the TLA+ formula is the baseline formula up to the state names.

| # | Property | TLC | Lean | Restatement, and why it is not weaker |
|---|---|---|---|---|
| S1 | SealFinal | holds | `seal_is_final` | Same. |
| S2 | CaseSealOwns | holds | `sealed_owning` | Same. |
| S3 | SealedEffectsKept | holds | `sealed_effect_not_orphan`, `late_record_invisible`, `finished_exists` | Stated for a larger set: every effect that is `attempting` or `confirmed` or ever had an `attempting` row, and that no case owns. The baseline set is the image of `admitted`, `attempting`, `retryable`, `confirmed`. Stronger. |
| S4 | SealedRunIsLive | holds | | Same. |
| S5 | NoLateOwner | holds | | Same. |
| S6 | StepSealRespected | holds | | Same. |
| S7 | SealedWasValid | holds | | Same. |
| O1 | AcceptedWasValid | holds | | Same. |
| O2 | WithdrawalDecided | holds | `orphan_only_if_decided`, `unaccepted_orphans_nothing` | The larger set of S3. Stronger. |
| O3 | ChildDropDecided | holds | | Same. |
| O4 | NoHeldCommit | holds | `wanted_has_standing_owner`, `held_never_wanted` | "Passes its recheck or a retry recheck" is "gets an `attempting` row while idle". The baseline's two events are the two ways into `attempting` from a state known not to have written. Here they are one event, and the test runs at every occurrence. Equal. |
| O5 | NoUndoWhileUndecided | holds | `no_undo_while_asker_undecided`, `no_undo_for_unsettled_declarer`, `no_undo_while_parent_redecides`, `undo_retry_waits` | As O4. Equal. |
| G1 | AppliedIsRecorded | holds | | A write happened only for an effect that is not idle and has an `attempting` row. The baseline excludes `none`, `released`, `admitted`. This also excludes the image of `retryable`. Stronger. |
| G2 | NonIdemAppliedOnce | holds | | Same. `NonIdem` is the set of effects with an empty window. |
| G3 | IdemAppliedOnce | holds | | Same. |
| G4 | KeyExclusive, RetryKeepsKey | holds | `admissible_key_free`, `key_not_taken_from_wanted` | Two parts. (a) At most one effect of a key is `attempting`, `confirmed` or `unknown`, not counting a replaced effect. (b) No effect gets an `attempting` row while another effect of its key is between two attempts, valid and unconflicted. The baseline also counts `admitted` and `retryable`. `admitted` does not exist. A `retryable` effect is idle here, and (b) is what its hold guaranteed: it keeps the key against every effect unless it is itself not admissible, in which case the baseline releases it. On requests sent and writes made the two statements allow the same behaviors. A replaced effect is one whose reissue is not idle, a smaller exemption than the baseline's "has left `none` and `released`". |
| G5 | OneWritePerKey | holds | | Same, with the smaller exemption of G4. |
| G6 | OutcomeTruth | holds | `dirty_never_failed_nor_idle` | Same, checked against a stronger environment (C7). |
| G7 | FinalIsStable | holds | `attempt_keeps_final`, `final_never_admissible` | Same. |
| G8 | UnknownIsHonest | holds | `unknown_needs_dirty` | Same. |
| G9 | IdemFinalWasSent | holds | `uncertain_needs_window` | Same. |
| G10 | NoStaleRetry, NoStaleResume | holds | `attempt_needs_admissible`, `stale_attempt_stays_idle`, `undo_retry_waits` | Same events. `staleRetry` is recorded when an `attempting` row is written for an idle effect that is not valid, has a conflict or is blocked. The baseline records it for a retry only and does not read the key. Stronger. |
| G11 | NoContestedCommit | holds | `uncontested_safe`, `wants_latest` | As O4. A contending version is an idle one: the image of `none` and `released`, plus the effects between two attempts. Stronger. |
| G12 | GivenUpIsDead | holds | `final_never_admissible`, `attempt_keeps_final` | "Never eligible, reserved or sent" is "never admissible or sent". No reservation exists, and `admissible` is the only way to a request for an effect that is not uncertain. Equal. |
| G13 | UnknownReissueIsChosen | holds | `not_reissue_blocked`, `gave_up_keeps_key` | As O4. Equal. |
| G14 | RetryableIsRetried | holds | `retryable_is_retried` | Same. |
| U1 | UndoNewestFirst | holds | `undo_newest_first`, `undo_one_at_a_time`, `undo_retry_newest_first` | As O4. An orphan "in flight" is one that is `attempting`. An unowned effect between two attempts is not in flight: it is not admissible, so no request for it can start, which is the state the baseline reaches by releasing it. Equal. |
| U2 | UndoOnlyConfirmed | holds | | "The undo is not `none`" is "the undo is not idle or has an `attempting` row". The baseline also covers an undo that was reserved and released without a request, a state that does not exist here. Equal on requests. |
| M1 | MaintenanceInvisible | holds | `maintenance_invisible` | Same. The derived tuple holds `admissible` where it held `admissible` and `eligible`. |
| R1 | Convergence of `cases` | not a TLC property | `cases_converges` | Same. |
| L1 | Converges | holds | | Stable: nothing is admissible and nothing is `attempting`. The baseline: nothing is eligible, `admitted`, `attempting` or `retryable`. A `retryable` effect is here idle with an attempt made. It is admissible, so the state is not stable, or it is not, which the baseline reaches by a release. Equal. |
| L2 | Reactive | holds | | Same. |
| L3 | DoneIsDecided | holds | | Same. |
| L4 | Settles | holds | | No effect stays `attempting`, and none stays admissible between two attempts. The second half is the baseline's "no effect stays `retryable`" for an effect that would be retried. For one that would be released, the baseline state `released` is here the same idle state. Equal. |
| L5 | EntitledIsAdmitted | holds | `reissue_admissible` | Entitled reads "idle" for "`none` or `released`", so it also covers an effect between two attempts. Stronger. |
| L6 | OrphanIsUndone | holds | | Same. |

Redundancy noted, and still checked: G2 and G3 are one statement over a partition of the effects, since the class is the window. The clause "stays as it is" of G12 is G7.

## Counterexample table

| Counterexample (section 8) | Excluded by | Evidence |
|---|---|---|
| A run recorded after the case seal owns the case | K1, K3: `visible` (A1). Unchanged | `Mut_A1` |
| The late run suspends and withholds the sealed run's effects | K3: `visible` (A1). Unchanged | S4 holds |
| A run that executed S afresh stands against the seal of S | K2 (B1). Unchanged | `Mut_B1` |
| A case seal and a step seal cross between recheck and write | K7 (B2). Unchanged | `Mut_B2` |
| Two differing `sealed` rows | H2. Unchanged | S1 holds |
| A done run recorded invalid withdraws | K3 (A2). Unchanged | `Mut_A2` |
| A rolled back parent run drops a child | K3 (A2). Unchanged | `Mut_A2`, O3 holds |
| A run never valid withdraws once superseded | K3 (A2). Unchanged | O2 holds |
| `stale_runs` deletes the run that still owns | Maintenance. Unchanged | M1 holds, Lean `maintenance_invisible` |
| A sealed-scope effect commits for a rolled back run | K4 (A3). Unchanged | Lean `wanted_has_standing_owner` |
| An unsettled child's dropped effect is undone | K7, K4 (C1). Unchanged | `Mut_C1`, `Mut_C3` |
| Maintenance deletes the run that orders two undos | K6 (C2). Unchanged | `Mut_C2` |
| A conflict resolves itself while one declarer is rolled back | K5.1: `admissible` reads `contended` over `wants` (D1, D2) | `Mut_D1`, `Mut_D2` |
| A revisit handler re-declares its orphan and `cases` oscillates | H7 (E1). Unchanged | Lean `cases_converges` |
| `reissue=` after a failure never runs | K5.4: a failed effect yields its key to its reissue (F1) | `Mut_F1`, witness `W_FailedReissued` |
| A retry is sent after the effect was withdrawn | K5.1: a retry is an attempt of an idle effect and reads `admissible` (F2) | `Mut_F2`, `Mut_UF2` |
| A released effect reads its old rows as a crash | Structure: no `released` row. Uncertain needs the state `attempting`, and a `retryable` row makes the effect idle | G8 holds, `Mut_F6` |
| Recovery never re-sends an `Idempotent` effect with `max_attempts` 1 | K5.3: the count is not read before a request (F3) | `Mut_F3`, `Mut_UF3` |
| The sweep writes over `confirmed` | K5.5. Structure: both steps are enabled only for `idle` and `attempting` | G7 holds, Lean `attempt_keeps_final` |
| Recovery frees the key between `released` and the reserve | Structure: no reservation and no `released` row. Recovery writes no row of its own | G5, G7 hold with crashes |
| A clean refusal is forgotten in a crash | K5.2: the `retryable` row (F6) | `Mut_F6`, `Mut_UF6` |
| The window closes between its check and the request | H5 with its slack, K5.3 (F7) | G3 holds, `Mut_W` |
| "At least one attempt per admitted effect" | Not a property. L4 and G9 replace it | |
| Two runtimes adopt one effect | H2. Out of scope | |

## Results

TLC with 2 workers per run and a heap of 6g, two runs at once on a machine shared with three other agents. Times are wall clock under that load. Lean 4.31.0.

### Scenario configs

| Config | Properties | Verdict | Distinct states | Baseline states | Depth | Time |
|---|---|---|---|---|---|---|
| `Tree` | all 38 | holds | 518,226 | 870,017 | 41 | 520s |
| `Await` | all 38 | holds | 1,345,280 | 1,883,994 | 41 | 2136s |
| `Order` | all 38 | holds | 540,386 | 1,244,757 | 38 | 889s |
| `Step` | all 38 | holds | 1,357,119 | 1,618,732 | 32 | 880s |
| `Pend` | all 38 | holds | 1,564,811 | 2,488,216 | 40 | 2120s |
| `Operator` | all 38 | holds | 539,242 | 990,493 | 41 | 524s |
| `Reissue` | all 38 | holds | 404,750 | 581,692 | 36 | 624s |
| `Deep_XX` | safety 32 | holds | 3,693,021 | part of Deep, 10,740,031 | 48 | 1306s |
| `Deep_XZ` | safety 32 | holds | 4,461,090 | part of Deep, 10,740,031 | 48 | 1160s |
| `Deep_ZX` | safety 32 | holds | 302,851 | part of Deep, 10,740,031 | 40 | 73s |
| `Deep_ZZ` | safety 32 | holds | 31,817 | part of Deep, 10,740,031 | 34 | 10s |
| `Stale` | safety 32 | holds | 4,233,217 | 8,782,849 | 44 | 2370s |
| `Full` | safety 32 | holds | 625,661 | 1,504,631 | 42 | 545s |

`Deep` is checked in four parts, `Deep_XX`, `Deep_XZ`, `Deep_ZX` and `Deep_ZZ`. Each is the config `Deep` with one action constraint of TLC (`PlanXX` to `PlanZZ` in `Model.tla`) that fixes the keys of the first two input changes. The constraint is no part of `Spec`. Every behavior of `Deep` has at most three changes over x and z, so it is a behavior of the part named by its first two changes, or of every part that agrees with the changes it has. The bounds are those of `Deep`. Unsplit, `Deep` reached 4,894,032 distinct states at depth 33 in 30 minutes with no violation and 493,878 states queued, and was stopped because it would have passed 45 minutes on the loaded machine. The baseline `Deep` has 10,740,031 states at depth 53.

The seven liveness configs and `Stale` and `Full` ran on `Model.tla` before the `Plan` operators and two comments were added to it. Those edits add definitions that no config but the four parts names. `Deep_XZ`, the mutations and the witnesses parse the final file.

### Mutations

Every one is violated.

| Config | Verdict | Distinct states when found | Depth | Time |
|---|---|---|---|---|
| `Mut_A1` | VIOLATED CaseSealOwns | 473 | 8 | 2s |
| `Mut_A2` | VIOLATED WithdrawalDecided | 442 | 8 | 2s |
| `Mut_A4` | VIOLATED SealedRunIsLive | 671 | 9 | 2s |
| `Mut_B1` | VIOLATED StepSealRespected | 264 | 8 | 2s |
| `Mut_B2` | VIOLATED StepSealRespected | 921 | 10 | 2s |
| `Mut_C1` | VIOLATED NoUndoWhileUndecided | 4,959 | 12 | 4s |
| `Mut_C2` | VIOLATED UndoNewestFirst | 148,399 | 17 | 39s |
| `Mut_C3` | VIOLATED NoUndoWhileUndecided | 18,313 | 13 | 6s |
| `Mut_D1` | VIOLATED NoContestedCommit | 844 | 9 | 2s |
| `Mut_D2` | VIOLATED NoContestedCommit | 844 | 9 | 2s |
| `Mut_F1` | VIOLATED EntitledIsAdmitted (temporal) | 152 |  | 2s |
| `Mut_F10` | VIOLATED UnknownReissueIsChosen | 17,771 | 17 | 8s |
| `Mut_F2` | VIOLATED NoStaleRetry | 226 | 7 | 2s |
| `Mut_F3` | VIOLATED IdemFinalWasSent | 1,066 | 10 | 2s |
| `Mut_F6` | VIOLATED UnknownIsHonest | 499 | 8 | 2s |
| `Mut_F8` | VIOLATED EntitledIsAdmitted (temporal) | 1,268 |  | 5s |
| `Mut_F9` | VIOLATED GivenUpIsDead | 125 | 11 | 2s |
| `Mut_H` | VIOLATED NoHeldCommit | 4 | 2 | 2s |
| `Mut_K` | VIOLATED KeyExclusive | 1,690 | 10 | 2s |
| `Mut_U` | VIOLATED OutcomeTruth | 1,265 | 10 | 2s |
| `Mut_UF2` | VIOLATED NoStaleRetry | 12,924 | 14 | 4s |
| `Mut_UF3` | VIOLATED IdemFinalWasSent | 9,586 | 14 | 4s |
| `Mut_UF6` | VIOLATED UnknownIsHonest | 28,303 | 16 | 8s |
| `Mut_UR` | VIOLATED RetryableIsRetried | 4,965 | 12 | 2s |
| `Mut_W` | VIOLATED NonIdemAppliedOnce | 257 | 7 | 2s |

### Witnesses

Every one is reached.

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

### Lean

`./check-lean.sh`: 45 theorems, no `sorry`, axioms `propext`, `Quot.sound`, `Classical.choice`. The five record files compile to `formal/simplify/gate/.build/`.

## What was tried and failed

| Attempt | Result |
|---|---|
| Drop the rule that a refusal after an uncertain attempt ends `unknown`: let a refusal settle the uncertainty, so the dirty track disappears. | Holds in the baseline environment, where a target that wrote never refuses. Fails once a refusal can come from in front of the target: `Mut_U`, G6 OutcomeTruth. `f` is attempted, the response is lost after the write, the effect is sent again inside its window, the request is refused, and the outbox says `failed` for an effect that wrote. The rule stays (DD20). |
| Simplify the conflict rule (DD5): a case wants only what its latest run names. | `Mut_D2`, G11 NoContestedCommit. A case whose latest run names nothing for the key still holds an idle version, and the other version passes the gate. The held arm stays. |
| Simplify the conflict rule: count only valid versions. | `Mut_D1`, G11. This is the baseline's own mutation. |
| Drop the window: send an uncertain effect again whenever it is uncertain. | `Mut_W`, G2 NonIdemAppliedOnce. |
| Drop the resend: end every uncertain effect `unknown`, which is every window empty. | The case of `Mut_F3` at `max_attempts` 1: G9 IdemFinalWasSent. A crash before the first request ends an effect that was never sent. |
| Drop the `retryable` row and keep the refusal in memory. | `Mut_F6`, G8 UnknownIsHonest. |
| Drop the `attempting` row: one step that reads `admissible` and sends. | Not expressible without losing G1: a crash after the request leaves a write with no row. Not run. |

Checked as an experiment and not adopted, because it changes which effects are sent:

- **A `failed` effect frees its key for every version.** In a copy of the spec with `failed` added to the states that do not block, `Reissue` holds all 38 properties (1,220,002 states, depth 40) and `Tree` holds all 38 (676,274 states, depth 41). So no property of section 5 needs a `failed` effect to hold its key against versions that are not its reissue: G4 and G5 do not count a `failed` effect, and G13 speaks of `unknown` alone. With that rule gone, the yield of a `failed` effect (F1) and `reissue_of` for a failure are not needed, and `yields` is about `unknown` alone. The model here keeps the baseline rule, since it decides what a user sees after a failure. The consequence under the standard of this task: the rule "a `failed` effect holds its key against other versions" has no mutation that fails. `Mut_F1` shows the yield is needed once that hold exists. Either a property should state the hold, or the hold should go.

Not tried:

- **Any refusal after an uncertain attempt ends `unknown`.** It removes the one self-loop of the dirty track. It turns a transient refusal of a duplicate into an operator page, and no property decides it.

## Implementation impact

Relative to section 9 of `formal/MODEL.md`. Sections K1 to K4, K7 and K8 are unchanged.

**Tables.** No table is added or removed. `outbox` loses two row kinds, `admitted` and `released`, and gains `retryable` as in the baseline plan.

**Views.**

- `effect_state` reports `idle` for an effect with no row or whose newest row is `retryable`. The ordering that puts a `released` head last is not needed.
- `eligible` is removed. `admissible` gains the key test with the reissue exception and the idle test. The agenda reads `admissible`.
- `key_holders`, `claims`, `orphans`, `stuck_effects`: the state lists lose `admitted` and `released`. An idle effect is in none of them.
- The budget and rate views read the first `attempting` row where they read `admitted_at`.
- `wanted_versions` is the baseline's, with "idle" for "absent or `released`".

**Loops.**

- `Effects.handle` becomes `attempt` then `send`, both under the key's lock. `_admit`, `_recheck`, the rivals check and every `released` write are removed.
- `recover` and `sweep` are one query, the `attempting` effects that are not in the process's fresh set, each passed to `attempt`. `_recover_one` and the owner comparison in `_adopt` are removed. Baseline changes 8 and 9 of K5 are not needed: there is no reservation to keep across a restart, and no second path.
- `execute` has no branch on the idempotency class. `NotIdempotent` is `ttl` 0.
- `_ATTEMPTS_SQL` counts every `attempting` row of the effect. The window query takes the first `attempting` row after the newest `retryable` row. This replaces baseline change 6, the count since the last `released` row.
- Baseline changes 4, 5 and 7 of K5 become one function: `send` writes the answer by the table of K5.2, and `attempt` is the only place a request starts.
- The undo path is the baseline plan's: an undo passes `attempt` and `send`.

**What the code must guarantee and the spec assumes.** One handler per key at a time, reading the outbox under the key's lock (K5.5). The fresh set is in memory only. The window check and the request are within one request timeout (H5).

## Not finished

- `Deep` as one config. It is covered by its four parts, which hold.
- Nothing else. Every other config, witness and mutation ran to its end.

## What the coordinator should check

1. **H2 carries more weight.** The baseline keeps a reservation row that a design with several runtimes might reuse. This model has none, by the argument DD7 already makes for seals. If several runtimes come into scope, keys need an ownership protocol.
2. **The count does not restart.** If a new budget of attempts after a drop and a re-declaration is wanted, it needs a rule and a row of its own.
3. **C7 strengthens the environment.** If another angle keeps the baseline environment, the rule U has no mutation there.
4. **`formal/MODEL.md` says 40 Lean theorems.** `formal/lean/Model.lean` has 39.
5. **The split of `Deep`.** The argument is in Results. A run of the unsplit config on an idle machine would remove the need for it.
6. **The `failed` hold.** No property needs it (see the experiment above). It is a decision for the owner of the model: state it as a property, or drop it with F1.
7. **Files outside the list of deliverables.** `witnesses.txt` (the witness list `wit.sh all` reads), `check-lean.sh`, `lean-toolchain` and `.gitignore`. Build output is in `.build/` and `out/`, both ignored.
