# Lean models of the mz-workflows engine views

Lean 4.31.0, core only: no Mathlib, no lake package, no `sorry`, no added axioms. Each file is self-contained and silent on success:

```
cd formal/lean && for f in Kernel Ownership Undo Conflict Recursion; do lean $f.lean; done
```

`views/` is `src/mz_workflows/runtime/sql/views/`. Every definition cites the lines it transcribes. The transcription is by hand: nothing ties it to the SQL. Each model is one database at one timestamp, with one runtime.

In the tables, **CE** is a counterexample against the SQL as written (or against a candidate fix, where said), and **P** is a property proved of a rule for every database.

## Kernel

`Kernel.lean` is the starting point: K3 for one case (`withdraw`, `hold`, `hold_keeps`, `orphan_iff`), T6 under the old rule, seal-state finality and the undo order among orphans already known to be related. It is unchanged. `Ownership.lean` and `Undo.lean` generalize it.

## Ownership (K3, K4)

`Ownership.lean`. A `Rule` holds the two choices `owning_runs` makes: which runs are *completed* (they bound ownership and withdraw what they omit) and whether the newest run's declarations are *held*. Three rules:

| Rule | Completed | Newest run held | Mirrors |
|---|---|---|---|
| `sql` | `status = 'done'` | `status = 'failed'` | `views/02_cases.sql:61-65`, `:72-80` as written |
| `viewsOnly` | done and not in `rollback` | failed or in `rollback` | a candidate that adds no table |
| `fix` | has an `accepted_runs` row, and is done or a timed wait (a run pending on timers alone, `formal/MODEL.md` DD38) | failed or in `rollback` | the proposal below |

Abstractions, stated in the file header: `Run.fixed` flattens `reached` into the effects of the sealed scopes a run reaches. The gate is its ownership conjuncts only (`valid_intents`, `held_effects`). `found` is the union of the rounds of its recursion, and the loop from `orphaned` back into `sourced` is left to `Recursion.lean`.

### One case, any rule (generalizes Kernel)

| Theorem | Kind | Statement | SQL |
|---|---|---|---|
| `withdraw`, `hold`, `hold_keeps` | P | A completed run withdraws what it omits. Any other run holds it. No sequence of runs that are not completed withdraws anything. For effects and for child declarations. | `owning_runs` `02_cases.sql:72-80` |
| `unowned_iff` | P | A case has no declaration of X exactly when no retained run makes it, or a completed run omits it and so does every newer run. | `owning_runs`, `declarations` `:189-205` |
| `unowned_only_if_overridden` | P | If a retained run declares X and the case does not own X, a newer completed run omitted it. | same |
| `older_runs_irrelevant` | P | Runs older than the newest completed run own nothing, so deleting them changes nothing. | `stale_runs` `06_operations.sql:95-104` |
| `unheld_owned` | P | A declaration that is not held is a declaration. | `declarations.held` `:190`, `:205` |
| `sql_agrees_with_kernel` | P | Under `sql`, ownership here equals `owned` of `Kernel.lean`, so the Kernel theorems are instances. | |

### The case tree (finding 4)

| Theorem | Kind | Statement | SQL |
|---|---|---|---|
| `live_iff` | P | A case exists exactly when it is a root or case-sealed, or a found case has a declaration of it, held or not, and it is not cancelled. | `sourced`, `found` `02_cases.sql:268-285` |
| `liveN_iff_chain`, `liveN_mono`, `liveN_rel_mono` | P | Depth bound: round n of `found` holds exactly the cases at most n declarations below a base case. More rounds, or more declarations, find more cases. Every `liveN` statement holds at depth 64. | `found`, `ancestors` `:301-313` |
| `live_iff_stage` | P | If one more round finds nothing new, `found` is that round. Used to decide the counterexamples at the fixpoint. | `found` |
| `orphaned_iff`, `orphaned_iff_all_rounds` | P | K3 sound and complete across the tree: an effect is in `orphaned` exactly when it is past the gate and every found case, parent or child, never names it or has a completed run that omits it with every newer run omitting it. | `orphaned` `:286-294` |
| `tree_hold` | P | A run that is not completed, recorded by any case at any depth, orphans nothing: it withdraws no effect and drops no child. | `owning_runs`, `cases` |
| `settled_live`, `settled_parent`, `unsettled_below` | P | A settled case exists. A settled case that is not a base case has a settled parent whose newest run, not failed and not rolled back, declares it. A case all of whose settling parents are unsettled is unsettled. | `unsettled` `03_current.sql:251-266` |
| `held_never_admits` | P | K4, admission half: an effect every declaration of which is held or of an unsettled case does not pass the gate. | `held_effects` `05_gate.sql:83-90` |

### Finding 1: an invalid done run withdraws

| Theorem | Kind | Statement | SQL |
|---|---|---|---|
| `sql_invalid_done_run_withdraws` | CE | Root case, run 7 done declared confirmed effect 7, run 8 done, rolled back, omits it: the effect is in `orphaned`. | `owning_runs`, `orphaned` |
| `sql_invalid_parent_run_drops_child` | CE | The same one level down: a rolled back done parent run removes the child from `cases`, and the child's confirmed effect is in `orphaned`. | `declarations`, child arm `:272-275` |
| `sql_fixed_effect_admitted_for_invalid_run` | CE | The effect of a reached sealed scope passes `valid_intents` and `held_effects` while its only owner's newest run is rolled back. | `live_intents` `:349-353`, `valid_intents` `03_current.sql:241-244`, `held_effects` |
| `views_only_fix_forgets` | CE, against `viewsOnly` | Run 8 was never valid, run 9 suspends before the effect. Run 8 is now the newest done run and is not in `rollback`, so it withdraws. | `rollback` `03_current.sql:231-235` |
| `stale_runs_must_follow_rule` | CE, against `fix` with `stale_runs` unchanged | `stale_runs` deletes the run before a done run that is not accepted, and that withdraws its effect. | `06_operations.sql:101-104` |
| `fix_invalid_done_run_holds`, `fix_invalid_parent_run_keeps_child`, `fix_fixed_effect_waits` | P, on the CE databases | Under `fix` the effect stays owned, the child stays alive, the gate stays closed. | |
| `fix_unaccepted_holds` | P | Under `fix` a run with no `accepted_runs` row withdraws nothing. | |
| `fix_orphan_only_if_decided` | P | Under `fix`, if an effect is an orphan and a retained run of a found case names it, a newer run of that case that is accepted, and done or a timed wait, omits it, and so does every run after. | |
| `fix_gate_needs_valid_owner` | P | Under `fix`, an effect that passes the gate has a settled owner whose newest run names it, did not fail and is not rolled back. | |

### Finding 2: K4, no undo for an unsettled cell

| Theorem | Kind | Statement | SQL |
|---|---|---|---|
| `sql_undoes_for_unsettled_child` | CE | Parent rolled back, child unsettled, child's run 2 done omits confirmed effect 7: the child is in `unsettled` and the effect is in `orphaned`, so its `undo:` case, a root, exists. | `orphaned`, `undo:` arm `02_cases.sql:253-266`, `unsettled` |
| `w2_child_not_acceptable`, `fix_holds_for_unsettled_child` | P, on the CE database | The child's run cannot be accepted, and under `fix` the child still owns the effect. | |
| `fix_undo_needs_settled_declarers` | P | When the fixed arm admits an undo of e, every found case that declared e is settled and its newest run is not rolled back. This is the arm's second conjunct, so it holds by definition. | |
| `fix_no_undo_under_unsettled_ancestor` | P | If a found declarer of e is not a base case and every parent that settles it is unsettled, no undo of e is admitted. | |
| `fix_undo_declarer_chain` | P | When one is admitted, each declarer hangs from a base case by declarations of newest runs that neither failed nor are rolled back. | |

## Undo order under maintenance (K6, finding 3)

`Undo.lean`. `undoCase rel` is the `undo:` arm for any relation between effects. `relView` is the relation as written, through `effect_declarers` over the retained runs. `stale` is `stale_runs` clause by clause, and `maintain` is the two `DELETE`s.

| Theorem | Kind | Statement | SQL |
|---|---|---|---|
| `older_waits`, `one_at_a_time` | P, any relation | An orphan has no undo case while a related orphan with an undo is in flight or was confirmed later. Two related orphans never have undo cases together. | `02_cases.sql:253-266` |
| `no_relation_no_order` | P | With no relation every confirmed orphan with an undo has a case. | same |
| `maintenance_loses_order` | CE | Run 1 booked a flight then a hotel, run 2 omits both. Before the pass only the hotel has an undo case. The pass deletes run 1, and then both do. | `effect_declarers` `:208-212`, `stale_runs` `06_operations.sql:95-125`, `maintenance.sql:14-15` |
| `keep_preserves_rel`, `keep_preserves_cases_now` | P, candidate guard | A pass that spares every run naming a current orphan changes no undo case of the current orphans. | `stale_runs` plus a guard |
| `keep_linking_runs_misses_shared_effects` | CE, against the guard | Other cases still declare the two effects when the pass runs, so they are not orphans and the linking run goes. When those cases drop them, both undos go together. | same |
| `table_is_view`, `record_grows`, `relTable_symm` | P | The stored relation equals the view's while no run is deleted, only grows, and is symmetric. | proposed table |
| `maintenance_keeps_cases` | P | With the stored relation, any sequence of deletions of any runs changes no undo case. | |
| `newest_first_across_maintenance`, `one_at_a_time_across_maintenance` | P | After any such sequence an orphan still waits for every related orphan confirmed later, and at most one of two related orphans has an undo case. | |
| `fix_keeps_order` | P, on the CE databases | In both counterexamples the flight waits for the hotel. | |

## Proposed SQL for ownership and undo (sketches, not run)

Ranked by what they close.

1. **New table `accepted_runs (run_id text, at mz_timestamp)`**, insert-only. The runtime writes a row for a case's newest run after a read, in a strictly later transaction than the one that recorded the run, finds it done, not in `rollback`, and its case not in `unsettled`. The Sealer writes one with a case seal. `latest_done` (`02_cases.sql:61-65`) adds `AND EXISTS (SELECT FROM accepted_runs a WHERE a.run_id = runs.run_id)`, and `owning_runs` (`:80`) replaces `n.status <> 'done'` by "n is not done and accepted". `stale_runs` (`06_operations.sql:101-107`) replaces each "newer done run" by "newer done and accepted run". Both read base tables only, so no view cycle. Justified by `fix_unaccepted_holds`, `fix_orphan_only_if_decided`, `tree_hold`, `fix_holds_for_unsettled_child`, `older_runs_irrelevant`. `views_only_fix_forgets` shows reading `rollback` in `owning_runs` is not enough (and `rollback` is downstream of `owning_runs`), and `stale_runs_must_follow_rule` shows `stale_runs` has to change with it.
2. **New table `effect_declarers (effect_id text, workflow text, case_id text)`** replacing the view (`02_cases.sql:208-212`). The invoker inserts one row per effect intent in the transaction that records a run. Maintenance never deletes from it except when it archives the case. The `undo:` arm, the revisit arm and the archiving guards (`maintenance.sql:93`, `:105-123`) read it unchanged. Justified by `maintenance_keeps_cases`, `newest_first_across_maintenance`, `one_at_a_time_across_maintenance`. The cheaper guard in `stale_runs` is refuted by `keep_linking_runs_misses_shared_effects`.
3. **`held_effects` reads `rollback`** (`05_gate.sql:88-90`): the owner `p` must also satisfy `NOT EXISTS (SELECT FROM latest l JOIN rollback r USING (run_id) WHERE l.workflow = p.workflow AND l.case_id = p.case_id)`. `05_gate.sql` is after `03_current.sql`, so no cycle. This is `heldNew` of `fix`. Justified by `fix_gate_needs_valid_owner` against `sql_fixed_effect_admitted_for_invalid_run`.
4. **The undo waits for its declarers** (in `held_effects` or a view beside it): an effect with `compensates = e` is held while a case in `effect_declarers(e)` that is in `cases` is in `unsettled` or has its latest run in `rollback`. Needs table 2. Justified by `fix_undo_needs_settled_declarers`, `fix_no_undo_under_unsettled_ancestor`. It covers what 1 cannot: a run accepted while valid whose case becomes invalid or unsettled before the undo is admitted.

## What these models do not show

- Acceptance is a flag on a run. The protocol that writes it (a later recheck) is an obligation on the runtime, stated in `Acceptable`, not a transition system. A run valid only between two rechecks is never accepted and holds: safe, not complete.
- Under 1 a done run of a case that stays unsettled, or stays rolled back, withdraws nothing until it is accepted. That is K4, and it costs liveness.
- Fix 4 sees found declarers only. A child that an accepted parent run dropped is not found, so an undo of its effects does not wait if the parent later becomes unsettled. The decision was accepted while the parent was settled.
- One timestamp, one runtime. The order in which `compensated` rows are written over time is not modelled. `older_waits` is the state invariant behind it.
- `fix_undo_needs_settled_declarers` restates a conjunct of the fixed arm. Its content is the counterexample it answers and the two corollaries.

Axioms: `Ownership.lean` and `Undo.lean` use only `propext` and `Quot.sound`.

## Conflicts

`Conflict.lean` models the gate's conflict rule (`views/05_gate.sql`: `versions`, `candidates`, the `conflict` arm of `blocked_admissions`, `admissible`, `eligible`) for one action. A world is the list of effect declarations live cases own, each flagged `valid` when it is also in `valid_intents`. Check with `lean Conflict.lean`. It is self-contained and silent on success.

What is modelled: `on_conflict` `hold` and `first`, `conflict_resolutions`, and `claims`. What is left out: the settle window, pauses, checks, budgets and `held_effects`. Each only removes rows from `admissible`, so none of them can repair the finding.

**The finding is confirmed** (safety review, finding 4). `versions` reads `valid_intents`, so a declarer whose run is rolled back contributes no version, and the other version is alone.

| Theorem | Statement |
|---|---|
| `both_held` | Tickets X and Y declare refunds A and B for one key, both valid: neither is eligible. |
| `written_admits_contested` | Y's run is rolled back by an unrelated read. Y still owns B, no operator chose, and A is eligible. After A takes the key and Y re-runs, B is `superseded`. |
| `written_winner_is_an_accident` | Roll back X instead and B is eligible. The winner is whichever declarer was not rolled back. |
| `written_not_stable` | So admission as written depends on the validity of a run that does not declare the effect. |
| `written_first_flips` | The same under `on_conflict="first"`: the version whose window ends later wins while the earlier one's declarer is rolled back. |

**The fixed rule** (`admissibleF`) computes candidates and conflicts over every owned declaration, valid or not, and asks only that the effect's own declaration is valid.

| Theorem | Statement |
|---|---|
| `fixed_hold_safe` | Under `hold`, an admitted effect on key k is the operator's choice, or no owner of any validity declares another version of k. |
| `fixed_first_safe` | Under `first`, an admitted effect is the operator's choice, or no owned version of the key precedes it in (`ready_at`, effect ID). The tie-break reads nothing transient. |
| `fixed_blocks_while_contested` | While a second version is owned and the key is unresolved, no assignment of validity to any run admits the first. |
| `fixed_stable`, `fixed_eligible_stable` | Changing the validity of any declarations other than the effect's own, in any way and any number of times, leaves its admission unchanged. A rollback and re-run of an unrelated read is one such change. |
| `fixed_resolves` | An operator's choice still clears the conflict. |
| `fixed_eq_written_when_valid` | When every owned declaration is valid the two rules agree, so the fix changes behavior only while some run is rolled back or re-deciding. |

**Proposed SQL** (a sketch, not run). Add the versions live cases own, and read them where the gate compares versions:

```sql
CREATE VIEW owned_versions AS
SELECT o.ref AS effect_id, o.val ->> 'action' AS action, o.val ->> 'key' AS key, min(i.ready_at) AS ready_at
FROM owned o
JOIN intents i ON i.run_id = o.run_id AND i.kind = 'effect' AND i.ref = o.ref
WHERE o.kind = 'effect'
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = o.ref AND s.state = 'compensated')
GROUP BY 1, 2, 3;
```

- `candidates`, `first` arm: `NOT EXISTS (SELECT FROM owned_versions o WHERE ... precedes v)` in place of `FROM versions o`.
- `blocked_admissions`, `conflict` arm: for a key with no resolution and an action not in `first_actions`, `EXISTS (SELECT FROM owned_versions o WHERE o.action = c.action AND o.key = c.key AND o.effect_id <> c.effect_id)` in place of the self-join on `candidates`.
- `versions` itself stays over `valid_intents`: only a valid declaration may be admitted.

`owned` is downstream of `cases` and upstream of nothing the gate feeds, so this adds no recursion.

**What the fix does not do.**
- A version that does not exist yet cannot conflict. With `settle=0` the first version recorded is admitted before the second is declared. That is the key acting as a lock, and it is first-through-the-gate, not "neither commits".
- It costs liveness: an owner that stays rolled back, pending or failed keeps the key in conflict until it withdraws or an operator resolves it.
- The model has one runtime and one logical instant per step. The admission recheck reads `admissible` again, so it inherits the rule.

**What the paper may say.** As implemented: "Two versions that are valid candidates of one key at the same instant are both held back. A version whose declarer is rolled back or re-deciding is not a candidate, so the other may be admitted." With the fix: "A version is admitted only when no live case owns another version of its key, whatever the state of that case's runs, or when an operator or the action's `first` rule chose it."

## Recursion

`Recursion.lean` models the recursion of the `cases` view (`views/02_cases.sql`) as an operator on finite sets: `sourced` from `found` and `orphaned`, `found` from `sourced`, `orphaned` from `found` through its `NOT EXISTS`, and the second `NOT EXISTS` that orders undo cases. Check with `lean Recursion.lean`. It is self-contained and silent on success.

**Materialize's semantics** (the recursive CTE documentation). Every binding starts empty. Each iteration updates the bindings in order, each reading the new values of those before it. Iteration stops when no binding changes. The documentation warns that a query "might not converge (and may never terminate)", and says nothing about negation. The optional clause `WITH MUTUALLY RECURSIVE (RETURN AT RECURSION LIMIT n)` stops after n iterations and uses the current bindings, and `(ERROR AT RECURSION LIMIT n)` fails the query. There is no default limit, and `cases` sets none. `step` and `iter` transcribe this.

**The abstraction.** A set is a membership function over cases (workflow, case ID) or effect IDs. Rows carry more (input, parent), but every extra column is a function of membership in the previous bindings and of relations outside the recursion, so rows stop changing one round after membership does. `declarations`, `effect_state`, `effect_declarers`, `finished` and `facts` do not read `cases` and are inputs. The hold check arm is a positive edge from a found case, modelled with child declarations as `spawns`.

**The recursion is not monotone, and it can fail.**

| Theorem | Statement |
|---|---|
| `not_monotone` | Growing `found` shrinks `orphaned`. |
| `loop_no_fixpoint` | Instance `loop`: effect e is an orphan with no undo, and the run of its `revisit:` case declares e again. No assignment of the three bindings is a fixpoint. |
| `loop_iter`, `loop_never_converges` | On `loop` the iteration alternates between two states for ever. |
| `twin_two_fixpoints`, `twin_oscillates` | Instance `twin`: two handler cases declare each other's orphan. There are two fixpoints and no least one, and the iteration from empty oscillates and reaches neither. |

`loop` is reachable from user code. An effect ID is a hash of (action, key, args, issue) and is not scoped to a case (`protocol/identity.py`), so a `@wf.revisit` handler that calls `ctx.act` with an orphan's action and arguments declares the orphan itself. Nothing in the SDK or the SQL rejects that. Once the handler's run is recorded, `cases` has no value at that timestamp or any later one, and every view downstream of it waits, the ones that would seal the handler case included. This follows from the model and the documented semantics. It was not run against Materialize.

**It converges under a stratification.** `Strat` asks for ranks on cases and effects such that a child or check case ranks above its parent, a handler or undo case ranks above the orphan it comes from and above every effect that can block it, and an effect that can be an orphan ranks at or above every case that declares it.

| Theorem | Statement |
|---|---|
| `converges`, `stays` | With all ranks below N, `iter (N + 1)` is a fixpoint and the iteration stays there. |
| `unique` | Every fixpoint equals it. |
| `orphan_exact` | In it, an effect is an orphan exactly when it is past the gate and no found case declares it. |
| `loop_not_stratified` | The looping instance has no such ranks. |
| `strat_of_derived_clean`, `converges_of_derived_clean` | A condition in the engine's terms: child nesting is acyclic with depth below D, and no handler case, undo case or descendant of one declares an effect that can be an orphan (past the gate, compensating nothing, not retired). Then the view converges within 2D + 3 rounds to its only fixpoint. |

**Does the code enforce the condition?**
- Undo cases: yes. The `undo:` body is generated, has no children, and declares only an effect with `compensates` set, which `orphaned` excludes and whose ID includes its target.
- Hold check cases: yes. A check may only read.
- The undo order's `NOT EXISTS`: harmless. It makes an undo case depend negatively on other orphans, but undo cases declare nothing that can be an orphan.
- Revisit handlers: no. The handler is a full body with the workflow's children. It may declare the orphan, or start a child that does.
- Acyclic child nesting: not enforced in `cases` (`ancestors` only stops at depth 64). A cycle of child declarations is positive recursion, which converges by monotonicity. That case is outside `Strat` and is not proved here.

**Ways to enforce it**, smallest first: reject in the SDK a `ctx.act` in a revisit handler whose effect ID is in its `Revisit` (covers `loop`, not a child that declares it). Add `ERROR AT RECURSION LIMIT` to `cases` so a violation is an error and not a dataflow that never finishes. `RETURN AT RECURSION LIMIT` is wrong here: on `loop` it returns whichever of the two states the parity of the limit selects.

**What the paper may say.** "Exactly when" holds per fixpoint by definition, so the claim worth making is about the fixpoint: "The recursion passes through negation, so it is not monotone. It is stratified when no handler case, undo case or descendant of one declares an effect that can be an orphan. Then `cases` has exactly one fixpoint, Materialize's iteration reaches it in a number of rounds bounded by the nesting depth, and in it an effect is an orphan exactly when no declaration of a live case names it. Undo and check cases meet the condition by construction. A revisit handler that declares the effect it was given does not, and the view then has no value." Until the handler case is enforced, 6.2 should say "is defined as" or state the condition, and 6.1 should list convergence of `cases` as an assumption on handler bodies.

Axioms: both files use only `propext`, `Quot.sound` and, in three theorems of `Conflict.lean`, `Classical.choice`. No `sorry`.
