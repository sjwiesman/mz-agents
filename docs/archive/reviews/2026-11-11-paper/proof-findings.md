> Archived prototype. See the repository README for the supported runtime and API.


# Proof findings and engine fixes

Sources are the models under `formal/`:
- `formal/lean/`: `Kernel`, `Ownership`, `Undo`, `Conflict` and `Recursion`, 117 theorems with no `sorry`;
- `formal/tla/gate/`: 30 TLC configs;
- `formal/tla/sealer/`: 17 TLC configs.

Every model assumes one runtime that may crash and restart. Each fix is checked or proved in the model that found its bug. No model checks the fixes in combination.

## Fixes

### A. Which run owns a case
| # | Bug | Fix | Evidence |
|---|---|---|---|
| A1 | A run recorded after a case seal becomes the owner. The sealed run's effects are orphaned and undone, and the finished case never re-runs. One input change between the Sealer's recheck and its write is enough. | A finished case is owned by its sealed run. Add a view `case_runs` that drops runs of a finished case other than `finished.run_id`. `latest_done`, `owning_runs` and `latest` read it. | Sealer: `Case_asis`, `Pending_asis`, `Case_fixed` |
| A2 | A done run that is rolled back withdraws its effects. The parent-level version drops a child. Effects of a sealed scope pass the gate for an invalid run. | Add a table `accepted_runs(run_id, at)`. The runtime writes a row once a later recheck finds the run done, not in `rollback`, and not under an unsettled case. The Sealer writes one with each case seal. Only accepted runs count as completed in `owning_runs`, `latest_done` and `stale_runs`. A run of a finished case other than the sealed run is never accepted, which is A1. | Lean: `sql_invalid_done_run_withdraws`, `fix_orphan_only_if_decided`, `views_only_fix_forgets` |
| A3 | `held_effects` admits a sealed-scope effect whose owner's latest run is rolled back. | `held_effects` also requires that the owner's latest run is not in `rollback`. | Lean: `fix_gate_needs_valid_owner` |

### B. Scope seals
| # | Bug | Fix | Evidence |
|---|---|---|---|
| B1 | A run that executed scope S afresh is recorded after S sealed with a different output. It stays valid with decisions taken from the unsealed output. | In `live_intents`, an absent read of a sealed scope's own `sealed:` key stays live for every run except the one the seal names. | Sealer: `Step_asis`, `Step_rollback` |
| B2 | A case seal and a step seal of one case interleave between recheck and write. | Key the seal queue by case, not by case and scope (`runtime.py:134`). | Sealer: `Step_rollback`, `Step_fixed` |

### C. Undo
| # | Bug | Fix | Evidence |
|---|---|---|---|
| C1 | K4 is not implemented. A child under a re-deciding parent drops a confirmed effect and the effect is undone. | An undo waits while any live case that declares its target is unsettled or has its latest run in `rollback`. This needs C2. | Lean: `sql_undoes_for_unsettled_child`, `fix_no_undo_under_unsettled_ancestor` |
| C2 | Maintenance deletes the run that links two orphans, so both undos run at once. | `effect_declarers` becomes a table written when a run is recorded and deleted only by archiving. | Lean: `maintenance_loses_order`, `newest_first_across_maintenance` |

### D. Conflicts
| # | Bug | Fix | Evidence |
|---|---|---|---|
| D1 | A conflict resolves itself when one declarer is briefly rolled back. The same hole exists under `on_conflict="first"`. | Add a view `owned_versions` over `owned`. The conflict arms read it. Only the effect's own declaration must be valid. | Lean: `written_admits_contested`, `fixed_hold_safe`, `fixed_stable` |

### E. Recursion
| # | Bug | Fix | Evidence |
|---|---|---|---|
| E1 | `cases` is not monotone. A revisit handler that re-declares its orphan's effect makes it oscillate forever, so `cases` and everything after it hang. | The SDK raises `UsageError` when a revisit handler declares an effect ID from its `Revisit`. `cases` gets `ERROR AT RECURSION LIMIT`. Convergence is proved under stratification. | Lean: `loop_never_converges`, `converges`, `unique` |

### F. Effects gate (`effects.py`)
| # | Bug | Fix | Evidence |
|---|---|---|---|
| F1 | `reissue=` after a failure never runs. | `claims` and `key_holders` leave out a `failed` effect while a valid run declares a reissue of its key. | Gate: `reissue`, `reissue_fix` |
| F2 | A retry is sent with no recheck after the effect was withdrawn. | Read `admissible` before each retry. Count only the attempts since the last `released` row. | Gate: `retry`, `retry_naive`, `retry_fix` |
| F3 | With `max_attempts=1`, recovery never re-sends an Idempotent effect. | A resumed Idempotent effect gets one attempt inside its window. | Gate: `idem_sent`, `idem_sent_fix` |
| F4 | The sweep acts on a stale row and writes over `confirmed`. | Re-read the effect's state after `_live.add` and skip it unless it is still mid-flight. | Gate: `solo`, `sweep_stale` |
| F5 | Recovery frees the key between `released` and the re-reserve. | Skip the release for this runtime's own reservation. Split `_admit`. | Gate: `sweep_gap`, `solo_sweepfix` |
| F6 | A clean `retryable` outcome is held only in memory. | Write a `retryable` outbox row, or state the limit in the paper. | Gate: `resume`, `unknown`, `resume_fix` |
| F7 | The window check and the request are separate steps. | Check against `ttl` minus the client timeout. | Gate: `window`, `window_fix` |

## Out of scope for the POC
These configs need two runtimes:
- first-seal-wins;
- adoption of another runtime's effects (`adopt`, `nofix`);
- `Multi_*` sealer configs.

## Paper text the proofs force
- 6.2 "at least one attempt per admitted effect" is false. Replace it with the settlement property.
- 6.2 "no last-writer-wins": the key is a lock that the first version through the gate takes.
- 5.3 and 6.2 orphan "exactly when" holds only under stratification. State the condition.
- 6.3 "holds one statement and no decision" is wrong for the case seal.
- 6.1 must assume one runtime, and that stamp order equals commit order.
