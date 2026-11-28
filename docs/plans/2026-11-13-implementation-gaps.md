# Implementation gaps

This checklist lists every place the code under `src/mz_agents/` differs from the execution model as the model and the user guide document it. It is the input to the implementation plan. Each item names the file and line, or the function or view where lines move often, what the model or guide says, and what the code does. A ticked item is one the code now does.

Sources: `formal/MODEL.md` (section 9, DD24, DD26 to DD31, section 11), the decision to add `@action(..., redo_after_undo: bool = True)`, and the guide under `docs/guide/`. Paths are relative to the repository root, and line numbers are those of the working tree on 2026-11-27. Effects are declared with `ctx.maintain` and `ctx.commit`. The engine has the `decisions` table, the `decision:` key, `reissue_of` on effect intents and the two-list `undoable:` key. It has no `accepted` or `declared` table and no `issue:` key, so most changes of section 9 outside operator decisions are open. Where the guide now documents the code as it is, an item cites the model alone and says so.

## SDK

- [x] `src/mz_agents/sdk/declarations.py:478` `action()` has no `retryable=` parameter. K5.11, DD31 and guide reference/declarations.md want `retryable: tuple[type[BaseException], ...] = ()` beside `permanent=`.
- [x] `src/mz_agents/sdk/declarations.py:325` `Action.__init__` has no `retryable` attribute. Guide reference/declarations.md lists `Action.retryable`.
- [x] `src/mz_agents/sdk/declarations.py:325` `Action.__init__` does not refuse a type that is in both `permanent=` and `retryable=`, or a subclass of a type in the other list. DD31, K5.11 and guide programming/actions.md want `UsageError` at declaration.
- [ ] `src/mz_agents/sdk/declarations.py:478` `action()` has no `redo_after_undo: bool = True` parameter, and `Action` (`:312`) stores no such flag. Required by the `redo_after_undo` decision.
- [ ] `src/mz_agents/protocol/models.py:181` `ActionDecl` carries no `redo_after_undo` flag, so the engine cannot keep the `issue:` arm from advancing for such an action. The decision says the manifest or the intent must carry it.
- [ ] `src/mz_agents/sdk/declarations.py:442` `Action.decl()` emits no `redo_after_undo` field into the manifest. Required by the `redo_after_undo` decision.
- [x] `src/mz_agents/sdk/invoke.py:301` `_classify` (called by `run_act`) answers `retryable` for an unclassified exception of an `Idempotent` action. K5.10 and DD27 want `unknown` for every idempotency class.
- [x] `src/mz_agents/sdk/invoke.py:301` `_classify` has no arm for `action.retryable` answering `retryable`. K5.11.
- [x] `src/mz_agents/sdk/ctx.py:661` `ctx.maintain` and `ctx.commit` (`:752`) have no `on_unknown: Literal["wait", "raise"] = "wait"` parameter. K5.12, DD28, guide reference/ctx.md.
- [x] `src/mz_agents/sdk/_pending.py:277` `EffectHandle._resolve` raises `EffectUnknownError` for every `unknown` outcome. K5.12 wants it only for `on_unknown="raise"`, and with `"wait"` a lookup of `decision:<effect_id>`.
- [x] `src/mz_agents/sdk/_pending.py:305` `EffectHandle` never reads `decision:<effect_id>`. K5.12 wants: absent ends the round pending, `done` returns the recorded result validated into the result type, `abandon` raises `EffectAbandonedError`, `reissue` declares the next issue with `reissue_of` set and resolves its outcome the same way.
- [x] `src/mz_agents/sdk/ctx.py:1027` `_effect_issue` (for `ctx.maintain(..., reissue=)`) does not refuse `reissue=` given an `EffectUnknownError`. K5.12, DD28, H9 want `UsageError`.
- [x] `src/mz_agents/sdk/ctx.py:1027` `_effect_issue` does not refuse `reissue=` given an `EffectAbandonedError`. K5.12, DD28 want `UsageError`.
- [ ] `src/mz_agents/sdk/ctx.py:733` the `Effect` that `ctx.maintain` records carries no `reissue_of`. `_reissue_unknown` (`:939`) sets it for an operator's reissue, but `reissue=` of a `failed` or `compensated` effect, and the next issue `_effect_issue` picks after an engine undo, record none. K5.3 and K5.13 want every intent that reissues to carry the effect ID it reissues.
- [x] `src/mz_agents/protocol/models.py:398` `Effect` has no `reissue_of` field. K5.3, K5.13.
- [ ] `src/mz_agents/sdk/ctx.py:661` `ctx.maintain` does not look up `issue:<wf>/<case>/<effect_id>` for the ID it computed. `_effect_issue` (`:1027`) walks the `outcome:` keys of successive issues instead. K5.13 and DD30 want every declaration, awaited or not, to read the key and declare the issue it gives.
- [ ] `src/mz_agents/sdk/ctx.py:1057` the automatic next issue is the loop in `_effect_issue`: in the body it moves past an issue whose `outcome:` is `compensated` with `auto` set (an `undo:` case or an update compensated it, `outcome:` arm of `current_base` in `views/03_current.sql:256`), and in a step or iteration up to its generation after an automatic undo. DD30 replaces the trigger with the `issue:` key, released per case.
- [ ] `src/mz_agents/sdk/ctx.py:1057` nothing stops an automatic next issue for an action with `redo_after_undo=False`. The decision wants such a case to keep the undone issue: an await raises `EffectUndoneError`, and an unawaited declaration sends nothing.
- [ ] `src/mz_agents/protocol/keys.py:15` `PREFIXES` has `decision:`, and `decision_key` (`:135`) builds it, but there is no `issue:` prefix and no builder for it. K5.13, DD30.
- [x] `src/mz_agents/sdk/errors.py:89` no `EffectAbandonedError(EffectFailedError)` class exists. K5.12 wants it with the effect ID, the issue and `decided_by`. Guide reference/errors.md lists the same fields.
- [x] `src/mz_agents/sdk/__init__.py:36` `EffectAbandonedError` is not exported. Guide reference/errors.md lists it in the hierarchy.
- [x] `src/mz_agents/sdk/_pending.py:395` `_Undo._resolve` does not read what the case has in flight. K6.6 and DD29 want the round pending while `open` has an `attempting` or `unknown`-without-decision entry, an `idle` entry the round declared or reached, or the round declared an effect with no `outcome:` yet.
- [x] `src/mz_agents/sdk/_pending.py:395` `_Undo._resolve` reads `undoable:` as a flat list of confirmed effects. K6.5 and K6.6 want the key to carry two lists, `open` and `undoable`.
- [x] `src/mz_agents/sdk/ctx.py:622` `ctx.undo()` waits for nothing before undoing. DD29 wants it first to wait until every owned effect is final, and for an operator's decision on an owned `unknown` effect (`_Undo._in_flight`, `sdk/_pending.py`).
- [x] `src/mz_agents/sdk/virtual.py:73` the `revisit:<wf>` handler body does not stop the handler from declaring an effect ID from its `Revisit`. K6.3, H7 want `UsageError`. No revisit handler exists any more: `undo_workflows` builds only `undo:` cases, and K6.3 says no handler case exists.
- [x] `src/mz_agents/sdk/ctx.py:661` `ctx.maintain` has no check for a revisit handler declaring one of its orphans. K6.3. Closed with the item above: there is no revisit handler.

## Client and CLI

- [ ] `src/mz_agents/client.py:311` `Client.__init__` does not set `transaction_isolation = 'strict serializable'`. K8, H1, guide operations/setup.md.
- [x] `src/mz_agents/client.py:630` `Client` has no `unknown_effects()` method. Operator decisions change 1, guide reference/client.md.
- [x] `src/mz_agents/client.py:82` no `UnknownEffect` dataclass exists. The intended fields are effect_id, workflow, case_id, action, key, args, issue, error, at, decision, decided_by.
- [x] `src/mz_agents/client.py:655` `Client` has no `decide(effect_id, choice, *, by, result=None, note=None)` method. Operator decisions change 1, guide reference/client.md.
- [x] `src/mz_agents/client.py:655` nothing checks, in one statement, that the effect is `unknown`, has no decision, that `result` is given only with `done`, and that `choice` is one of the three. Operator decisions change 1, guide operations/unknown-effects.md, which documents `ValueError` for each. `decide` checks and inserts in one `INSERT ... SELECT`.
- [ ] `src/mz_agents/client.py:697` `Client.resolve_conflict` inserts without any check. K5.3 and DD24 want it to accept a key whose holder is `failed` with no contended version.
- [ ] `src/mz_agents/client.py:697` `Client.resolve_conflict` does not refuse a key whose holder is `unknown`. K5.3, DD24.
- [ ] `src/mz_agents/client.py:697` `Client.resolve_conflict` docstring says nothing about the `failed` holder case. Guide patterns/shared-work.md says an operator may hand a failed effect's key to another version with `Client.resolve_conflict`.
- [x] `src/mz_agents/cli.py:143` no `decide` subcommand exists. Operator decisions change 3 and guide operations/cli.md want `mz-agents decide EFFECT_ID reissue|done|abandon --by NAME [--result JSON] [--note TEXT]`.
- [x] `src/mz_agents/cli.py:1` the module docstring's command list has no `decide` line and no `rollout` line. Guide operations/cli.md lists both.
- [x] `src/mz_agents/client.py:928` `describe_case`'s `what()` has no arm for a `decision:` key. Operator decisions change 3 and guide operations/cli.md want `mz-agents why` to print that the case waits on a decision for an effect, at a `ctx.maintain`, a `ctx.commit` or a `ctx.undo()`.
- [x] `src/mz_agents/client.py:932` `describe_case`'s `what()` has no arm for an `undoable:` key, so a saga waiting in `ctx.undo()` on what it has in flight is shown as the raw key. Operator decisions change 3.
- [ ] `src/mz_agents/client.py:835` `describe_case` lists held effects with states `admitted`, `attempting`, `confirmed`. K5.1 removes `admitted`.
- [ ] `src/mz_agents/client.py:926` `describe_case` treats `released` as a state (also the undo query at `:870`). K5.1 removes `released` and adds `idle`.
- [ ] `src/mz_agents/client.py:975` `describe_case` decides `sealing` versus `live` from `run.finished`. Under K3 and K7 every done run of a standing case is acceptable, so `sealing` no longer means only a run that asked to end. Guide reference/client.md documents `sealing` as the code has it.
- [ ] `src/mz_agents/runtime/rollout.py:287` the rollout plan reads `effect_state` with `state <> 'released'` to find effects that passed the gate. K5.1 adds `idle` rows and removes `released`, so this test would count an idle effect as past the gate.
- [ ] `src/mz_agents/testing.py:953` `Simulation.effects` maps a missing `effect_state` row to `emitted` or `dropped`. K5.1 gives an idle effect an `effect_state` row, which this query would report as `idle`. Guide reference/testing.md lists `emitted`, `dropped`, `admitted`, `attempting`, `confirmed`, `failed`, `unknown`, `compensated`, as the code has it.
- [ ] `src/mz_agents/runtime/audit.py:36` `TABLES` exports `runs`, `intents`, `outbox`, `seals` and `decisions`. It does not export `accepted` or `declared`, which carry the acceptances and the declarations, because neither table exists yet.

## Tables

- [x] `src/mz_agents/runtime/sql/tables.sql:29` no `declared(workflow, case_id, kind, ref)` table exists. K1. Done by review-response 2.7.
- [ ] `src/mz_agents/runtime/sql/tables.sql:29` no `accepted(run_id, scope, at)` table exists. K3, K7. Review-response 2.7 creates it and writes the acceptances of timed waits (scope `''`) only: done runs and seals are still read from `runs` and `seals`.
- [x] `src/mz_agents/runtime/sql/tables.sql:170` no `decisions(effect_id, choice, result, decided_by, note, at)` table exists. Operator decisions.
- [ ] `src/mz_agents/runtime/sql/tables.sql:141` `seals` holds case and scope rows with `reserved`, `sealed`, `released` states and `owner`. K7 keeps only `timer:` rows and a retained child's `expires_at`.
- [ ] `src/mz_agents/runtime/sql/tables.sql:103` the outbox comment lists states `admitted`, `released`, `compensated` and an `owner` reservation. K5 keeps `attempting`, `retryable`, `confirmed`, `failed`, `unknown` and writes no `admitted`, `released` or `compensated` row.
- [ ] `src/mz_agents/runtime/sql/tables.sql:35` the `intents` comment for an effect lists `{action, key, args, issue, value}` and no `reissue_of`, though the invoker writes it. K5.3, K5.13.
- [x] `src/mz_agents/runtime/invoker.py:378` the effect intent's `val` omits `reissue_of`. K5.3, K5.13.
- [x] `src/mz_agents/runtime/invoker.py:345` `_record` inserts no `declared` rows (done by review-response 2.7, from the response, skipping rows the case has). K1.1 wants one `INSERT ... SELECT` over the run's effect and child intents in the recording transaction.
- [ ] `src/mz_agents/runtime/sql/tables.sql:259` `archive_seals` exists but no archive or delete rule exists for `accepted` and `declared`. Maintenance change 1 wants both deleted only when the case is archived.

## Views

- [x] `src/mz_agents/runtime/sql/views/02_cases.sql:274` `effect_declarers` reads `intents` joined to `runs`. K1.2 wants the effect rows of `declared`. Done by review-response 2.7.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:321` the `undo:` arm of `cases` orders orphans through `effect_declarers` over runs. K6.1 wants it to join `declared`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:313` `cases` has no `ERROR AT RECURSION LIMIT`. K6.2, H7.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:119` `finished` reads `seal_state` scope `''` with state `sealed`. K3.2 wants `base` joined to `runs` where the run asked to end.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:127` no `base` view exists, and `latest_done` stands in. K3.1 removes `latest_done`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:393` `latest` is the newest run of a live case, also for a finished case. K3 and A1 want the sealed run for a finished case.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:138` `owning_runs` is the newest run plus every run since the newest done run while the newest is not done. K3.3 wants the runs from `base` to `latest`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:139` `owning_runs.held` marks every run but a non-failed newest run as held. K4 reads standing through `standing`, not a per-row flag. The `held` column has no counterpart in the model.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:414` `live_intents` drops every read made in a sealed scope. K2.1 wants the absent read of the scope's own `sealed:` key kept live for every run the seal does not name.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:414` `live_intents` has its own arm for a finished case (reads dropped through `finished`). K3.3 says `owned` and `live_intents` need no arm of their own for a finished case once `latest` is the sealed run.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:18` `effect_state` is the newest outbox head with `admitted`, `released` and a written `compensated` state. K5.1 wants `compensated` derived from the undo's `confirmed` row, `idle` for no row or a newest `retryable` row, and the newest row otherwise.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:8` `outbox_heads` groups by `(effect_id, owner)` for several runtimes. Under H2 and K5.1 the newest row per effect suffices.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:122` `key_holders` reads `outbox_heads` and filters `released` and `compensated` by hand. K5.1 wants it to read `effect_state` and leave out an idle effect.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:361` `orphaned` inside `cases` lists state `admitted`. K5.1 and K6 want `attempting` or `confirmed` from `effect_state`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:157` `voided` joins an effect `compensated` row and its undo's `confirmed` row. K5.1 wants it to read `effect_state` with `compensated` derived.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:86` `claim_holders`, and through it `claims` (`:94`), reads `state NOT IN ('released', 'compensated')`. K5.1 wants it over `effect_state`, leaving out an idle effect.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:138` `effect_status` reads `admitted` and `released`. K5.1.
- [x] `src/mz_agents/runtime/sql/views/03_current.sql:294` `current_base` has no `decision:<effect_id>` arm. Operator decisions want `{choice, result, decided_by}` from the first `decisions` row of the effect.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:200` `current_base` has no `issue:<wf>/<case>/<effect_id>` arm. K5.13 wants the first issue along `reissue_of` that is not `compensated`, or whose undo the case declared, listed only where it differs from the effect and only for effects a live read names.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:200` the missing `issue:` arm would need to stop at the compensated issue for an action with `redo_after_undo=False`. Required by the `redo_after_undo` decision.
- [x] `src/mz_agents/runtime/sql/views/03_current.sql:308` the `undoable:` arm gives one list of confirmed effects. K6.5 wants `open` (owned, compensate nothing, `idle`, `attempting`, or `unknown` with no `decisions` row, each with state and scopes) and `undoable`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:286` the `sealed:` arm reads `seal_state` over `seals`. K2.3 and K7 want `seal_state` built from `accepted` joined to the run, with the scope output from the run's `scope` intent.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:272` the `result:case:` arm reads `finished` over `seals`. K2.3 and K7 want it from `seal_state` over `accepted`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:396` `valid_intents` keeps every `fixed` row whatever its case's standing. K4.1 wants `fixed` rows of a case not in `standing` dropped.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:396` no `standing` view exists. K4 wants the settled cases whose latest run is neither failed nor in `rollback`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:396` no `decided` view exists. K4 wants the cases in `standing` whose latest run is their `base`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:406` `unsettled` settles a child through a non-held declaration of a non-rolled-back run. The model's `settled` is a child that `latest(p)` declares for a parent `p` that stands.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:12` `sealable` has a case arm, scope `''`, that requires `l.finished`. K7 removes the case arm and adds `acceptable(c, '')`: cases in `standing`, not in `decided`, unfinished, with a done latest run, whether or not it asked to end.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:46` `sealing` filters out a scope with a `reserved` seal row. K7 says `sealing` is `acceptable` and no reservation exists.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:12` no `acceptable` view exists. K7.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:11` `versions` filters a written `compensated` row. K5.1 wants `effect_state` with `compensated` derived.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:30` `candidates` has no reader of `wanted_versions`. K5.2 wants the `first` arm to read it.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:61` the `conflict` arm of `gate_blocks` compares candidates over `versions`. K5.2 and D1 want it to read `wanted_versions`, the per-case latest-run-else-owned versions left out once not idle.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:11` no `wanted_versions` view exists. K5.2.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:99` `budget_spend` reads the first `admitted` row as `admitted_at` and excludes `released`, and `over_budget` (`:170`) reads it through the window views. K5.8 wants the first `attempting` row.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:47` `held_effects` reads `owned.held` and `unsettled`. K4.1 wants the owner to be in `standing`, for body and sealed-scope effects alike.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:206` `admissible` does not require the effect to be idle. K5.3.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:206` `admissible` ignores key holders, and `eligible` (`:239`) adds the `claimed_against` test. K5.3 wants `admissible` itself to require that no effect holds the key against the effect.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:239` the reissue exemption covers only an `unknown` holder an operator chose to reissue (`reissue_yields` and `claimed_against`, `views/03_current.sql:101`), and lives in `eligible`, not `admissible`. There is none for the reissue of a `failed` holder. K5.3, K5.4, DD24 want both while the reissue is in `valid_intents`.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:206` `admissible` has no exemption for a `failed` holder when `conflict_resolutions` names the effect that asks. K5.3, DD24, G15.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql` `admissible` admits a compensating effect on the validity of its declaration alone, except that `blocked_admissions` holds an `undo:` case's undo whose target is in `undo_waits` (review-response 2.7). K4.4 wants `compensates = e` admitted only when `e` is an orphan outside `undo_waits`, or `e` is in `asked_undo`.
- [x] `src/mz_agents/runtime/sql/views/05_gate.sql:206` no `undo_waits` view exists (done by review-response 2.7, with `decided`). K4.2 wants the effects whose askers, the positive closure of `declared` effect rows through child rows, include a case in `cases` not in `decided`.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:206` no `undo_asks(effect_id, workflow, case_id)` view exists. K4.3.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:206` no `asked_undo` view exists. K4.3, DD26.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:239` `eligible` exists. K5 removes it and the gate's agenda reads `admissible`.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:9` `orphans` lists state `admitted`. K5.1.
- [x] `src/mz_agents/runtime/sql/views/06_operations.sql:58` `stuck_effects` lists `admitted` and `attempting` older than five minutes. Operator decisions want every `unknown` effect listed too, with `decision` and `decided_by`. Guide operations/observability.md and operations/unknown-effects.md query `stuck_effects WHERE state = 'unknown'`. The sweep reads `resumable_effects` (`:44`).
- [x] `src/mz_agents/runtime/sql/views/06_operations.sql:58` `stuck_effects` has no `error`, `issue`, `decision`, `decided_by` or `case_id` column. `Client.unknown_effects()` is to read it and return those fields.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:130` `stale_runs` is a hand-written set of conditions on newer done runs. K3.4 wants the runs not in `owning_runs`, minus a run a row of `accepted` with a non-empty scope names.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:152` `stale_runs` guards a scope-sealing run through `seal_state`. Maintenance change 1 wants the guard read from `accepted`.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:130` `stale_runs` keeps a run that declares an effect or child, or reads a seal or checkpoint, that no newer run does. Once `effect_declarers` reads `declared` this arm is not needed.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:159` `retired_runs` treats a `compensated` row as written. K5.1.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:101` the archiving guard lists `admitted`. K5.9 wants `effect_state`.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:106` the budget-window guard reads `admitted` rows. K5.8, K5.9 want the first `attempting` row.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:151` `archiving_effects` lists `compensated` and `released` as stored states. K5.9.
- [x] `src/mz_agents/runtime/sql/maintenance.sql:99` archiving reads `effect_declarers` over intents. K1.2 wants `declared`. Done by review-response 2.7: `effect_declarers` reads `declared`, which maintenance deletes only on archive.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:226` archiving moves case seals from `seals`. Under K7 a case's acceptances are in `accepted`, which maintenance deletes only on archive. Maintenance change 1.

## Runtime loops

- [ ] `src/mz_agents/runtime/db.py:43` `Database.connect` does not set `transaction_isolation = 'strict serializable'`. K8, H1, guide operations/setup.md.
- [ ] `src/mz_agents/runtime/db.py:43` `Database.connect` does not refuse a connection on which the setting does not take. H1, guide operations/setup.md and operations/recovery.md.
- [ ] `src/mz_agents/runtime/runtime.py:212` `_deploy` opens its own `psycopg.connect` without the isolation setting. K8.
- [ ] `src/mz_agents/runtime/runtime.py:108` `Runtime.run` calls `effects.recover()` before the loops. Recovery and Maintenance change 2 want a restart to run the loops, with recovery as one pass of the sweep. Guide operations/setup.md and operations/recovery.md say a restart runs the loops and nothing else, though recovery.md's list of what a start does includes the recovery.
- [ ] `src/mz_agents/runtime/runtime.py:110` `Runtime.run` calls `sealer.recover()`. K7.2 removes `Sealer.recover`.
- [ ] `src/mz_agents/runtime/runtime.py:130` the gate watches `eligible`. K5 wants it to watch `admissible`.
- [ ] `src/mz_agents/runtime/runtime.py:135` the Settler watches `sealing`. K7 wants `acceptable`.
- [x] `src/mz_agents/runtime/runtime.py:156` the seal queue is keyed by `(workflow, case_id, scope)`. K7.1 and B2 want one handler per `(workflow, case)`. Done by review-response 2.7 (`Sealer.handle_case`).
- [ ] `src/mz_agents/runtime/effects.py:273` `Effects._admit` and `_reserve` (`:315`) write an `admitted` row, recheck (`_recheck`, `:330`), and write `released`. K5 removes `_admit` and `_recheck`, and `attempt` reads `effect_state` then `admissible` under the key's lock.
- [ ] `src/mz_agents/runtime/effects.py:285` `_admit` keeps per-key contention backoff against other runtimes' reservations (`CONTENTION_BACKOFF`, `:144`). H2 and K5.5 have no reservation row and no rival runtime.
- [ ] `src/mz_agents/runtime/effects.py:217` the only in-process guard is the `_live` set per effect ID. K5.5 and F4 want one lock per key held across each step.
- [ ] `src/mz_agents/runtime/effects.py:481` `_adopt` runs from the sweep outside the per-key work queue. K5.5 wants the sweep to pass each effect to the same key handler.
- [ ] `src/mz_agents/runtime/effects.py:217` no set of fresh effects exists. K5.4 and K5.5 want `attempt` to add `e` after its `attempting` row and `send` to remove it, so the sweep tells fresh from uncertain. Guide operations/architecture.md says the runtime keeps this set in memory.
- [ ] `src/mz_agents/runtime/effects.py:357` `execute` retries inside one loop with in-memory state. K5 wants `attempt` and `send` as two steps, a retry being an attempt of an idle effect that reads `admissible` again (F2).
- [ ] `src/mz_agents/runtime/effects.py:458` a clean `retryable` refusal with an attempt left writes no row. K5.2 and F6 want a `retryable` row, which makes the effect idle. Guide programming/actions.md says a `retryable` answer makes the effect idle again.
- [ ] `src/mz_agents/runtime/effects.py:404` dirty is the in-memory `uncertain` flag. K5.5 wants one query: an `attempting` row of `e` directly followed by another `attempting` row.
- [x] `src/mz_agents/runtime/effects.py:404` `execute` reads the attempt count before sending a resumed effect, so a recovered `Idempotent` effect with `max_attempts` 1 ends `unknown` unsent. K5.3 and F3 want the count read only when a `retryable` refusal or an `unknown` answer arrives. A resumed effect now starts as a lost response, which reads only the window.
- [ ] `src/mz_agents/runtime/effects.py:401` the window opens at the first `attempting` row of the effect's life. K5.3 and K5.4 want it opened at the first `attempting` row after the newest `retryable` row.
- [ ] `src/mz_agents/runtime/effects.py:414` the window compares against `ttl_ms`. K5.3, K5.4 and F7 want `ttl` minus the client request timeout.
- [ ] `src/mz_agents/runtime/effects.py:380` `execute` branches on `isinstance(decl.idempotency, Idempotent)`. K5.6 wants `NotIdempotent` treated as `ttl` 0 with no branch on the class.
- [ ] `src/mz_agents/runtime/effects.py:508` `_recover_one` branches on the idempotency class and writes `unknown` for `NotIdempotent`. K5.6, K5.7.
- [x] `src/mz_agents/runtime/effects.py:448` a transport error or a 5xx (`httpx.HTTPError`) is read as an `unknown` answer that counts toward `max_attempts` and can end the effect `unknown`. K5.5 wants a lost response to write nothing and not read the count.
- [ ] `src/mz_agents/runtime/effects.py:110` `_confirm` writes the undo's `confirmed` row and the target's `compensated` row. K5.1 and K6 want one row, `compensated` being derived.
- [ ] `src/mz_agents/runtime/effects.py:461` `Effects.recover` and `sweep` (`:472`, through `resumable_effects`) adopt `admitted` and `attempting` effects, with a five-minute age bound for the sweep. K5.7 wants one query over `attempting` effects that are not fresh, with no age bound.
- [ ] `src/mz_agents/runtime/effects.py:517` `_recover_one` writes `released` for an `admitted` effect in its owner's name. K5.7 says no recovery path writes a row of its own.
- [ ] `src/mz_agents/runtime/sealer.py:121` `Sealer.handle` writes a `reserved` seal row before the recheck. K7.2.
- [ ] `src/mz_agents/runtime/sealer.py:143` `_settle` writes a `released` row on a failed recheck. K7.2 wants nothing written.
- [ ] `src/mz_agents/runtime/sealer.py:139` the Settler writes a `sealed` row with output and input into `seals`. K7.2 wants one `accepted(run_id, scope, at)` row and no output.
- [ ] `src/mz_agents/runtime/sealer.py:109` `Sealer.handle` branches on whether the scope is the case. K7.2 says the handler does not ask whether the run ends the case.
- [ ] `src/mz_agents/runtime/sealer.py:138` the retention stamp `expires_at` goes on the case seal row of `seals` (`_seal`, and `_seal_all` at `:61`). K7.3 wants it with the acceptance row of a run that asked to end.
- [ ] `src/mz_agents/runtime/sealer.py:213` `Sealer.recover` exists. K7.2 removes it.

## Tracing

- [ ] `src/mz_agents/runtime/effects.py:320` the gate emits an `admit` span with `mz_agents.admitted`. K5 has no admission and wants an `attempt` span, with whether it wrote `attempting` or `unknown`. Guide operations/observability.md documents the `admit` span as the code has it.
- [ ] `src/mz_agents/runtime/effects.py:428` the `act` span sets `mz_agents.outcome` from the answer class only. It records no `mz_agents.issue`, no clean or dirty fact, and no outbox row written (`confirmed`, `retryable`, `failed`, `unknown` or none).
- [x] `src/mz_agents/runtime/effects.py:450` a lost response is recorded on the `act` span as outcome `unknown`, the same as an `unknown` answer. K5.5 treats them differently. The span now records `lost`.
- [ ] `src/mz_agents/runtime/sealer.py:110` the Settler emits a `seal` span with `mz_agents.reserved` and outcome `sealed`, `released` or `skipped`. K7 wants an `accept` span with its scope. Guide operations/observability.md documents the `seal` span as the code has it.
- [ ] `src/mz_agents/runtime/sealer.py:225` `Sealer.recover` emits `seal` spans with `mz_agents.recovered`. K7.2 removes recovery.
- [ ] `src/mz_agents/runtime/tracing.py:4` the module docstring lists `invoke`, `admit`, `act`, `seal`. K5 and K7 want `invoke`, `attempt`, `act`, `accept`. The guide lists the code's four.
- [ ] `src/mz_agents/runtime/tracing.py:4` no span or attribute names an operator decision, the `issue:` key, a `retryable` row or an acceptance. Only `attempt` and `accept` spans are required.

## Docstrings

- [x] `src/mz_agents/sdk/declarations.py:97` `Idempotent` says an unclassified body exception counts as retryable. K5.10 and DD27 want it stated as `unknown`.
- [x] `src/mz_agents/sdk/declarations.py:116` `NotIdempotent` describes its own rule for unclassified exceptions. K5.10 wants the one rule stated, and the window of 0.
- [x] `src/mz_agents/sdk/declarations.py:503` `action()` says any other exception "is classified by `idempotency`". DD27 says it is `unknown`.
- [x] `src/mz_agents/sdk/declarations.py:523` `action()` documents no `retryable` parameter and no overlap refusal. DD31.
- [ ] `src/mz_agents/sdk/errors.py:193` `OutcomeUnknownError` does not say that every unclassified action exception is treated the same way. K5.10, guide reference/errors.md.
- [ ] `src/mz_agents/sdk/errors.py:180` `RetryableError` does not mention types listed in `retryable=`. Guide reference/errors.md.
- [x] `src/mz_agents/sdk/errors.py:101` `EffectUnknownError` says an operator must reconcile it, and not that it is raised only under `on_unknown="raise"`. Guide reference/errors.md.
- [ ] `src/mz_agents/sdk/errors.py:64` `EffectUndoneError` says the ID never runs again and only `reissue=` declares it anew. DD30 moves a released issue on its own, so the error is raised only in a case that asked for the undo.
- [x] `src/mz_agents/sdk/errors.py:1` the module docstring's list of effect errors has no `EffectAbandonedError`. It now says an `EffectError` is also raised when an operator abandoned the effect.
- [x] `src/mz_agents/sdk/ctx.py:661` the `ctx.maintain` docstring documents no `on_unknown`, no decision handling and no `reissue=` refusal for unknown or abandoned errors. K5.12.
- [x] `src/mz_agents/sdk/ctx.py:661` the `ctx.maintain` docstring says a failed or undone effect runs again only in a step after an automatic undo. DD30 says a declaration after an engine undo declares the next issue.
- [ ] `src/mz_agents/sdk/ctx.py:622` the `ctx.undo` docstring does not say it waits for what the case has in flight or for a decision on an owned `unknown` effect. DD29.
- [ ] `src/mz_agents/runtime/effects.py:1` the module docstring describes reserve-then-recheck, `admitted` and `released` rows, and several runtimes. K5.
- [ ] `src/mz_agents/runtime/effects.py:357` the `execute` docstring describes the window from the first attempt and the in-loop retry. K5.3 to K5.5.
- [ ] `src/mz_agents/runtime/sealer.py:1` the module docstring describes `reserved`, `sealed`, `released` seal rows and several runtimes. K7.
- [ ] `src/mz_agents/runtime/runtime.py:1` the module docstring says several runtimes may run with reservations, and names `eligible` and `sealing`. H2, K5, K7.
- [ ] `src/mz_agents/runtime/runtime.py:47` the `RuntimeConfig` docstring says the sweep recovers effects in `stuck_effects`. K5.7.
- [ ] `src/mz_agents/runtime/runtime.py:97` the `Runtime.run` docstring says it recovers mid-flight effects and seals before the loops. Recovery wants only the loops.
- [ ] `src/mz_agents/runtime/sql/tables.sql:130` the `seals` comment describes case and scope seals with reservations. K7.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:200` the `admissible` comment says it ignores whether the key is claimed and must tolerate its own reservation. K5.3.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:4` the `sealable` and `sealing` comments describe the case arm and the reservation. K7.
- [ ] `src/mz_agents/client.py:697` the `resolve_conflict` docstring does not mention the `failed` holder or the refusal of an `unknown` holder. DD24.
- [ ] `src/mz_agents/client.py:305` the `Client` docstring does not say it sets strict serializable isolation. Guide operations/setup.md.
- [ ] `src/mz_agents/client.py:138` the `CaseDescription` docstring says `sealing` means the runtime is about to seal it. K7 says about to accept it. Guide reference/client.md has the code's wording.
- [ ] `src/mz_agents/client.py:616` the `Client.pause` docstring says "admitted". Wording only, K5 has no admission row. `Client.cancel` no longer exists.
- [ ] `src/mz_agents/testing.py:947` `Simulation.effects` lists status `admitted` and omits `compensated`, which the query returns. Guide reference/testing.md lists both.
- [ ] `src/mz_agents/testing.py:803` `Simulation.settle` says "no effect eligible" and "no case waiting to be sealed". K5 and K7 say admissible and accepted. Guide reference/testing.md has the code's wording.
- [ ] `src/mz_agents/runtime/audit.py:1` the module docstring lists `seals` as holding case seals. K7 moves them to `accepted`.

## Unclear

- `src/mz_agents/runtime/sql/views/06_operations.sql:36` `stuck_compensations` lists every undo effect that is `failed` or `unknown`, including an asked undo whose target is still owned. K6.4 says "an orphan whose undo is failed or unknown". Unclear whether an asked undo should be listed.
- `src/mz_agents/runtime/sql/views/03_current.sql:138` the `superseded` status and `EffectSupersededError` have no counterpart in the model's states. The guide keeps them. Unclear whether the `outcome:` arm should keep `superseded` once it reads `effect_state` with `idle`.
- Section 11 of the model says it "has no switch" for a write repeated after an undo, while the `redo_after_undo` decision adds one. The model file needs updating, not the code.
- Whether the voiding of steps (`voided`, and the generation loop in `_effect_issue` in `sdk/ctx.py`) survives DD30 or is replaced by the `issue:` key. K5.1 still names `voided` as a reader of `effect_state`, so it seems to stay, but the generation path overlaps with DD30.
- `src/mz_agents/runtime/audit.py:36` whether `accepted` and `declared` belong in the export once they exist. `decisions` is exported and never archived.
