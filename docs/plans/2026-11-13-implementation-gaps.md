# Implementation gaps

This checklist lists every place the code under `src/mz_agents/` differs from the execution model as the user guide documents it. It is the input to the implementation plan. Each item names the file and line, what the model or guide says, and what the code does.

Sources: `formal/MODEL.md` at commit 7c7729d (section 9, DD24, DD26 to DD31, section 11), the decision to add `@action(..., redo_after_undo: bool = True)`, and the guide under `docs/guide/`. Paths are relative to the repository root, and line numbers are those of the working tree on 2026-11-13. The code implements the baseline engine: it has no `accepted`, `declared` or `decisions` table, no `reissue_of`, and no `issue:` or `decision:` key, so most changes of section 9 are open. K1.3 and the `undoable` half of K6.5 already hold, and `undo:` cases and `ctx.undo()` already compute the same undo effect ID.

## SDK

- [ ] `src/mz_agents/sdk/declarations.py:338` `action()` has no `retryable=` parameter. K5.11, DD31 and guide reference/declarations.md want `retryable: tuple[type[BaseException], ...] = ()` beside `permanent=`.
- [ ] `src/mz_agents/sdk/declarations.py:220` `Action.__init__` has no `retryable` attribute. Guide reference/declarations.md lists `Action.retryable`.
- [ ] `src/mz_agents/sdk/declarations.py:245` `Action.__init__` does not refuse a type that is in both `permanent=` and `retryable=`, or a subclass of a type in the other list. DD31, K5.11 and guide programming/actions.md want `UsageError` at declaration.
- [ ] `src/mz_agents/sdk/declarations.py:338` `action()` has no `redo_after_undo: bool = True` parameter, and `Action` stores no such flag. Required by the `redo_after_undo` decision.
- [ ] `src/mz_agents/protocol/models.py:170` `ActionDecl` carries no `redo_after_undo` flag, so the engine cannot keep the `issue:` arm from advancing for such an action. The decision says the manifest or the intent must carry it.
- [ ] `src/mz_agents/sdk/declarations.py:314` `Action.decl()` emits no `redo_after_undo` field into the manifest. Required by the `redo_after_undo` decision.
- [ ] `src/mz_agents/sdk/invoke.py:216` `run_act` answers `retryable` for an unclassified exception of an `Idempotent` action. K5.10 and DD27 want `unknown` for every idempotency class.
- [ ] `src/mz_agents/sdk/invoke.py:207` `run_act` has no `except action.retryable` arm answering `retryable`. K5.11.
- [ ] `src/mz_agents/sdk/ctx.py:1653` `ctx.act` has no `on_unknown: Literal["wait", "raise"] = "wait"` parameter. K5.12, DD28, guide reference/ctx.md.
- [ ] `src/mz_agents/sdk/ctx.py:336` `EffectHandle._resolve` raises `EffectUnknownError` for every `unknown` outcome. K5.12 wants it only for `on_unknown="raise"`, and with `"wait"` a lookup of `decision:<effect_id>`.
- [ ] `src/mz_agents/sdk/ctx.py:310` `EffectHandle._resolve` never reads `decision:<effect_id>`. K5.12 wants: absent ends the round pending, `done` returns the recorded result validated into the result type, `abandon` raises `EffectAbandonedError`, `reissue` declares the next issue with `reissue_of` set and resolves its outcome the same way.
- [ ] `src/mz_agents/sdk/ctx.py:1727` `ctx.act` does not refuse `reissue=` given an `EffectUnknownError`. K5.12, DD28, H9 want `UsageError`. Today an `EffectUnknownError` of the same effect passes the ID check and bumps the issue.
- [ ] `src/mz_agents/sdk/ctx.py:1727` `ctx.act` does not refuse `reissue=` given an `EffectAbandonedError`. K5.12, DD28 want `UsageError`.
- [ ] `src/mz_agents/sdk/ctx.py:1745` `ctx.act` declares no `reissue_of` on the `Effect` it records. K5.3 and K5.13 want the intent to carry the effect ID it reissues.
- [ ] `src/mz_agents/protocol/models.py:370` `Effect` has no `reissue_of` field. K5.3, K5.13.
- [ ] `src/mz_agents/sdk/ctx.py:1726` `ctx.act` does not look up `issue:<wf>/<case>/<effect_id>` for the ID it computed. K5.13 and DD30 want every declaration, awaited or not, to read the key and declare the issue it gives.
- [ ] `src/mz_agents/sdk/ctx.py:1736` the only automatic reissue today is the `_generation` loop for a step run afresh after an automatic undo, which reads `outcome:` keys. DD30 replaces the trigger with the `issue:` key, released per case.
- [ ] `src/mz_agents/sdk/ctx.py:1736` nothing stops an automatic next issue for an action with `redo_after_undo=False`. The decision wants such a case to keep the undone issue: an await raises `EffectUndoneError`, and an unawaited declaration sends nothing.
- [ ] `src/mz_agents/protocol/keys.py:17` `PREFIXES` has no `issue:` and no `decision:` prefix, and no builder for either key. K5.12, K5.13, DD28, DD30.
- [ ] `src/mz_agents/sdk/errors.py:81` no `EffectAbandonedError(EffectFailedError)` class exists. K5.12 wants it with the effect ID, the issue and `decided_by`. Guide reference/errors.md also lists `note`.
- [ ] `src/mz_agents/sdk/__init__.py:44` `EffectAbandonedError` is not exported. Guide reference/errors.md lists it in the hierarchy.
- [ ] `src/mz_agents/sdk/ctx.py:406` `_Undo._resolve` does not read what the case has in flight. K6.6 and DD29 want the round pending while `open` has an `attempting` or `unknown`-without-decision entry, an `idle` entry the round declared or reached, or the round declared an effect with no `outcome:` yet.
- [ ] `src/mz_agents/sdk/ctx.py:407` `_Undo._resolve` reads `undoable:` as a flat list of confirmed effects. K6.5 and K6.6 want the key to carry two lists, `open` and `undoable`.
- [ ] `src/mz_agents/sdk/ctx.py:1555` `ctx.undo()` waits for nothing before undoing. Guide reference/ctx.md says it first waits until every owned effect is final and waits for an operator's decision on an owned `unknown` effect.
- [ ] `src/mz_agents/sdk/virtual.py:122` the `revisit:<wf>` handler body does not stop the handler from declaring an effect ID from its `Revisit`. K6.3, H7 and guide reference/ctx.md want `UsageError`.
- [ ] `src/mz_agents/sdk/ctx.py:1653` `ctx.act` has no check for a revisit handler declaring one of its orphans. K6.3. The check may live here or in the revisit body.

## Client and CLI

- [ ] `src/mz_agents/client.py:283` `Client.__init__` does not set `transaction_isolation = 'strict serializable'`. K8, H1, guide reference/client.md and operations/setup.md.
- [ ] `src/mz_agents/client.py:274` `Client` has no `unknown_effects()` method. Operator decisions change 1, guide reference/client.md.
- [ ] `src/mz_agents/client.py:40` no `UnknownEffect` dataclass exists. The intended fields are effect_id, workflow, case_id, action, key, args, issue, error, at, decision, decided_by.
- [ ] `src/mz_agents/client.py:274` `Client` has no `decide(effect_id, choice, *, by, result=None, note=None)` method. Operator decisions change 1, guide reference/client.md.
- [ ] `src/mz_agents/client.py:274` nothing checks, in one strictly serializable transaction, that the effect is `unknown`, has no decision, that `result` is given only with `done`, and that `choice` is one of the three. Operator decisions change 1, guide operations/unknown-effects.md, which documents `ValueError` for each.
- [ ] `src/mz_agents/client.py:534` `Client.resolve_conflict` inserts without any check. K5.3 and DD24 want it to accept a key whose holder is `failed` with no contended version.
- [ ] `src/mz_agents/client.py:534` `Client.resolve_conflict` does not refuse a key whose holder is `unknown`. K5.3, DD24.
- [ ] `src/mz_agents/client.py:534` `Client.resolve_conflict` docstring says nothing about the `failed` holder case. Guide reference/client.md says a resolution may choose another version over a `failed` effect.
- [ ] `src/mz_agents/cli.py:369` no `decide` subcommand exists. Operator decisions change 3 and guide operations/cli.md want `mz-agents decide EFFECT_ID reissue|done|abandon --by NAME [--result JSON] [--note TEXT]`.
- [ ] `src/mz_agents/cli.py:3` the module docstring's command list has no `decide` line and no `rollout` line. Guide operations/cli.md lists both.
- [ ] `src/mz_agents/client.py:741` `describe_case`'s `what()` has no arm for a `decision:` key. Operator decisions change 3 and guide operations/cli.md want `mz-agents why` to print `waits on a decision for effect ...`, at a `ctx.act` or a `ctx.undo()`.
- [ ] `src/mz_agents/client.py:741` `describe_case`'s `what()` has no arm for an `undoable:` key, so a saga waiting in `ctx.undo()` on what it has in flight is shown as the raw key. Operator decisions change 3.
- [ ] `src/mz_agents/client.py:666` `describe_case` lists held effects with states `admitted`, `attempting`, `confirmed`. K5.1 removes `admitted`.
- [ ] `src/mz_agents/client.py:759` `describe_case` treats `released` as a state. K5.1 removes `released` and adds `idle`.
- [ ] `src/mz_agents/client.py:796` `describe_case` decides `sealing` versus `open` from `run.finished`. Under K3 and K7 every done run of a standing case is acceptable, so `sealing` no longer means only a run that asked to end. Guide reference/client.md says `sealing` is "about to accept it".
- [ ] `src/mz_agents/runtime/rollout.py:306` the rollout plan reads `effect_state` with `state <> 'released'` to find effects that passed the gate. K5.1 adds `idle` rows and removes `released`, so this test would count an idle effect as past the gate.
- [ ] `src/mz_agents/testing.py:883` `Simulation.effects` maps a missing `effect_state` row to `emitted` or `dropped`. K5.1 gives an idle effect an `effect_state` row, which this query would report as `idle`. Guide reference/testing.md lists `emitted`, `dropped`, `attempting`, `confirmed`, `failed`, `unknown`, `compensated`.
- [ ] `src/mz_agents/runtime/audit.py:38` `TABLES` exports `runs`, `intents`, `outbox`, `seals`. It does not export `accepted`, `declared` or `decisions`, which carry the acceptances and the operator decisions.

## Tables

- [ ] `src/mz_agents/runtime/sql/tables.sql:43` no `declared(workflow, case_id, kind, ref)` table exists. K1 and guide operations/architecture.md.
- [ ] `src/mz_agents/runtime/sql/tables.sql:43` no `accepted(run_id, scope, at)` table exists. K3, K7.
- [ ] `src/mz_agents/runtime/sql/tables.sql:140` no `decisions(effect_id, choice, result, decided_by, note, at)` table exists. Operator decisions, guide operations/architecture.md.
- [ ] `src/mz_agents/runtime/sql/tables.sql:117` `seals` holds case and scope rows with `reserved`, `sealed`, `released` states and `owner`. K7 keeps only `timer:` rows and a retained child's `expires_at`.
- [ ] `src/mz_agents/runtime/sql/tables.sql:81` the outbox comment lists states `admitted`, `released`, `compensated` and an `owner` reservation. K5 keeps `attempting`, `retryable`, `confirmed`, `failed`, `unknown` and writes no `admitted`, `released` or `compensated` row.
- [ ] `src/mz_agents/runtime/sql/tables.sql:35` the `intents` comment for an effect lists `{action, key, args, issue, value}` and no `reissue_of`. K5.3, K5.13 and guide operations/architecture.md list `reissue_of`.
- [ ] `src/mz_agents/runtime/invoker.py:375` the effect intent's `val` omits `reissue_of`. K5.3, K5.13.
- [ ] `src/mz_agents/runtime/invoker.py:446` `_record` inserts no `declared` rows. K1.1 wants one `INSERT ... SELECT` over the run's effect and child intents in the recording transaction.
- [ ] `src/mz_agents/runtime/sql/tables.sql:220` `archive_seals` exists but no archive or delete rule exists for `accepted` and `declared`. Maintenance change 1 and guide operations/maintenance.md want both deleted only when the case is archived.

## Views

- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:207` `effect_declarers` reads `intents` joined to `runs`. K1.2 wants the effect rows of `declared`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:253` the `undo:` arm of `cases` orders orphans through `effect_declarers` over runs. K6.1 wants it to join `declared`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:234` `cases` has no `ERROR AT RECURSION LIMIT`. K6.2, H7.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:53` `finished` reads `seal_state` scope `''` with state `sealed`. K3.2 wants `base` joined to `runs` where the run asked to end.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:58` no `base` view exists, and `latest_done` stands in. K3.1 removes `latest_done`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:316` `latest` is the newest run of a live case, also for a finished case. K3 and A1 want the sealed run for a finished case.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:72` `owning_runs` is the newest run plus every run since the newest done run while the newest is not done. K3.3 wants the runs from `base` to `latest`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:73` `owning_runs.held` marks every run but a non-failed newest run as held. K4 reads standing through `standing`, not a per-row flag. The `held` column has no counterpart in the model.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:337` `live_intents` drops every read made in a sealed scope. K2.1 wants the absent read of the scope's own `sealed:` key kept live for every run the seal does not name.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:337` `live_intents` has its own arm for a finished case (reads dropped through `finished`). K3.3 says `owned` and `live_intents` need no arm of their own for a finished case once `latest` is the sealed run.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:17` `effect_state` is the newest outbox head with `admitted`, `released` and a written `compensated` state. K5.1 wants `compensated` derived from the undo's `confirmed` row, `idle` for no row or a newest `retryable` row, and the newest row otherwise.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:7` `outbox_heads` groups by `(effect_id, owner)` for several runtimes. Under H2 and K5.1 the newest row per effect suffices.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:27` `key_holders` filters `released` and `compensated` by hand. K5.1 wants it to read `effect_state` and leave out an idle effect.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:286` `orphaned` inside `cases` lists state `admitted`. K5.1 and K6 want `attempting` or `confirmed` from `effect_state`.
- [ ] `src/mz_agents/runtime/sql/views/02_cases.sql:91` `voided` joins an effect `compensated` row and its undo's `confirmed` row. K5.1 wants it to read `effect_state` with `compensated` derived.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:33` `claims` reads `state NOT IN ('released', 'compensated')`. K5.1 wants it over `effect_state`, leaving out an idle effect.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:43` `effect_status` reads `admitted` and `released`. K5.1.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:111` `current_base` has no `decision:<effect_id>` arm. Operator decisions want `{choice, result, decided_by}` from the first `decisions` row of the effect.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:111` `current_base` has no `issue:<wf>/<case>/<effect_id>` arm. K5.13 wants the first issue along `reissue_of` that is not `compensated`, or whose undo the case declared, listed only where it differs from the effect and only for effects a live read names.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:111` the missing `issue:` arm would need to stop at the compensated issue for an action with `redo_after_undo=False`. Required by the `redo_after_undo` decision.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:200` the `undoable:` arm gives one list of confirmed effects. K6.5 wants `open` (owned, compensate nothing, `idle`, `attempting`, or `unknown` with no `decisions` row, each with state and scopes) and `undoable`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:190` the `sealed:` arm reads `seal_state` over `seals`. K2.3 and K7 want `seal_state` built from `accepted` joined to the run, with the scope output from the run's `scope` intent.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:176` the `result:case:` arm reads `finished` over `seals`. K2.3 and K7 want it from `seal_state` over `accepted`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:241` `valid_intents` keeps every `fixed` row whatever its case's standing. K4.1 wants `fixed` rows of a case not in `standing` dropped.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:251` no `standing` view exists. K4 wants the settled cases whose latest run is neither failed nor in `rollback`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:251` no `decided` view exists. K4 wants the cases in `standing` whose latest run is their `base`.
- [ ] `src/mz_agents/runtime/sql/views/03_current.sql:258` `unsettled` settles a child through a non-held declaration of a non-rolled-back run. The model's `settled` is a child that `latest(p)` declares for a parent `p` that stands.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:12` `sealable` has a case arm, scope `''`, that requires `l.finished`. K7 removes the case arm and adds `acceptable(c, '')`: cases in `standing`, not in `decided`, unfinished, with a done latest run, whether or not it asked to end.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:46` `sealing` filters out a scope with a `reserved` seal row. K7 says `sealing` is `acceptable` and no reservation exists.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:12` no `acceptable` view exists. K7, guide operations/architecture.md.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:8` `versions` filters a written `compensated` row. K5.1 wants `effect_state` with `compensated` derived.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:27` `candidates` has no reader of `wanted_versions`. K5.2 wants the `first` arm to read it.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:98` the `conflict` arm of `blocked_commits` compares candidates over `versions`. K5.2 and D1 want it to read `wanted_versions`, the per-case latest-run-else-owned versions left out once not idle.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:8` no `wanted_versions` view exists. K5.2, guide operations/architecture.md.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:48` `over_budget` reads the first `admitted` row as `admitted_at` and excludes `released`. K5.8 wants the first `attempting` row.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:83` `held_effects` reads `owned.held` and `unsettled`. K4.1 wants the owner to be in `standing`, for body and sealed-scope effects alike.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` `admissible` does not require the effect to be idle. K5.3.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` `admissible` ignores key holders, and `eligible` adds the `claims` test. K5.3 wants `admissible` itself to require that no effect holds the key against the effect.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` `admissible` has no exemption for the reissue of a `failed` or `unknown` holder while the reissue is in `valid_intents`. K5.3, K5.4, DD24.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` `admissible` has no exemption for a `failed` holder when `conflict_resolutions` names the effect that asks. K5.3, DD24, G15.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` `admissible` admits a compensating effect on the validity of its declaration alone. K4.4 wants `compensates = e` admitted only when `e` is an orphan outside `undo_waits`, or `e` is in `asked_undo`.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` no `undo_waits` view exists. K4.2 wants the effects whose askers, the positive closure of `declared` effect rows through child rows, include a case in `cases` not in `decided`. Guide operations/observability.md documents it as an ops view.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` no `undo_asks(effect_id, workflow, case_id)` view exists. K4.3.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:127` no `asked_undo` view exists. K4.3, DD26.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:137` `eligible` exists. K5 removes it and the gate's agenda reads `admissible`.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:7` `orphans` lists state `admitted`. K5.1.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:22` `stuck_effects` lists `admitted` and `attempting` older than five minutes. Operator decisions want every `unknown` effect listed too, with `decision` and `decided_by`. Guide operations/observability.md and operations/unknown-effects.md query `stuck_effects WHERE state = 'unknown'`.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:23` `stuck_effects` has no `error`, `issue`, `decision`, `decided_by` or `case_id` column. `Client.unknown_effects()` is to read it and return those fields.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:95` `stale_runs` is a hand-written set of conditions on newer done runs. K3.4 wants the runs not in `owning_runs`, minus a run a row of `accepted` with a non-empty scope names.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:117` `stale_runs` guards a scope-sealing run through `seal_state`. Maintenance change 1 wants the guard read from `accepted`.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:119` `stale_runs` keeps a run whose effect a revisit handler needs, because revisit cases are found through intents. Once `effect_declarers` reads `declared` this arm is not needed.
- [ ] `src/mz_agents/runtime/sql/views/06_operations.sql:131` `retired_runs` treats a `compensated` row as written. K5.1.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:98` the archiving guard lists `admitted`. K5.9 wants `effect_state`.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:103` the budget-window guard reads `admitted` rows. K5.8, K5.9 want the first `attempting` row.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:152` `archiving_effects` lists `compensated` and `released` as stored states. K5.9.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:96` archiving reads `effect_declarers` over intents. K1.2 wants `declared`.
- [ ] `src/mz_agents/runtime/sql/maintenance.sql:217` archiving moves case seals from `seals`. Under K7 a case's acceptances are in `accepted`, which maintenance deletes only on archive. Maintenance change 1.

## Runtime loops

- [ ] `src/mz_agents/runtime/db.py:43` `Database.connect` does not set `transaction_isolation = 'strict serializable'`. K8, H1.
- [ ] `src/mz_agents/runtime/db.py:41` `Database.connect` does not refuse a connection on which the setting does not take. H1, guide operations/setup.md and operations/recovery.md.
- [ ] `src/mz_agents/runtime/runtime.py:170` `_deploy` opens its own `psycopg.connect` without the isolation setting. K8.
- [ ] `src/mz_agents/runtime/runtime.py:99` `Runtime.run` calls `effects.recover()` before the loops. Recovery and Maintenance change 2 want a restart to run the loops, with recovery as one pass of the sweep.
- [ ] `src/mz_agents/runtime/runtime.py:101` `Runtime.run` calls `sealer.recover()`. K7.2 removes `Sealer.recover`.
- [ ] `src/mz_agents/runtime/runtime.py:122` the gate watches `eligible`. K5 wants it to watch `admissible`.
- [ ] `src/mz_agents/runtime/runtime.py:125` the Settler watches `sealing`. K7 wants `acceptable`.
- [ ] `src/mz_agents/runtime/runtime.py:134` the seal queue is keyed by `(workflow, case_id, scope)`. K7.1 and B2 want one handler per `(workflow, case)`.
- [ ] `src/mz_agents/runtime/effects.py:163` `Effects._admit` writes an `admitted` row, rechecks, and writes `released`. K5 removes `_admit` and `_recheck`, and `attempt` reads `effect_state` then `admissible` under the key's lock.
- [ ] `src/mz_agents/runtime/effects.py:178` `_admit` keeps per-key contention backoff against other runtimes' reservations. H2 and K5.5 have no reservation row and no rival runtime.
- [ ] `src/mz_agents/runtime/effects.py:140` the only in-process guard is the `_live` set per effect ID. K5.5 and F4 want one lock per key held across each step.
- [ ] `src/mz_agents/runtime/effects.py:282` `_adopt` runs from the sweep outside the per-key work queue. K5.5 wants the sweep to pass each effect to the same key handler.
- [ ] `src/mz_agents/runtime/effects.py:140` no set of fresh effects exists. K5.4 and K5.5 want `attempt` to add `e` after its `attempting` row and `send` to remove it, so the sweep tells fresh from uncertain.
- [ ] `src/mz_agents/runtime/effects.py:224` `execute` retries inside one loop with in-memory state. K5 wants `attempt` and `send` as two steps, a retry being an attempt of an idle effect that reads `admissible` again (F2).
- [ ] `src/mz_agents/runtime/effects.py:255` a clean `retryable` refusal with an attempt left writes no row. K5.2 and F6 want a `retryable` row, which makes the effect idle.
- [ ] `src/mz_agents/runtime/effects.py:222` dirty is the in-memory `uncertain` flag. K5.5 wants one query: an `attempting` row of `e` directly followed by another `attempting` row.
- [ ] `src/mz_agents/runtime/effects.py:226` `execute` reads the attempt count before sending a resumed effect, so a recovered `Idempotent` effect with `max_attempts` 1 ends `unknown` unsent. K5.3 and F3 want the count read only when a `retryable` refusal or an `unknown` answer arrives.
- [ ] `src/mz_agents/runtime/effects.py:221` the window opens at the first `attempting` row of the effect's life. K5.3 and K5.4 want it opened at the first `attempting` row after the newest `retryable` row.
- [ ] `src/mz_agents/runtime/effects.py:228` the window compares against `ttl_ms`. K5.3, K5.4 and F7 want `ttl` minus the client request timeout.
- [ ] `src/mz_agents/runtime/effects.py:218` `execute` branches on `isinstance(decl.idempotency, Idempotent)`. K5.6 wants `NotIdempotent` treated as `ttl` 0 with no branch on the class.
- [ ] `src/mz_agents/runtime/effects.py:310` `_recover_one` branches on the idempotency class and writes `unknown` for `NotIdempotent`. K5.6, K5.7.
- [ ] `src/mz_agents/runtime/effects.py:256` a transport error or a 5xx (`httpx.HTTPError`) is read as an `unknown` answer that counts toward `max_attempts` and can end the effect `unknown`. K5.5 wants a lost response to write nothing and not read the count.
- [ ] `src/mz_agents/runtime/effects.py:78` `_confirm` writes the undo's `confirmed` row and the target's `compensated` row. K5.1 and K6 want one row, `compensated` being derived.
- [ ] `src/mz_agents/runtime/effects.py:263` `Effects.recover` and `sweep` adopt `admitted` and `attempting` effects, with a five-minute age bound for the sweep. K5.7 wants one query over `attempting` effects that are not fresh, with no age bound.
- [ ] `src/mz_agents/runtime/effects.py:305` `_recover_one` writes `released` for an `admitted` effect in its owner's name. K5.7 says no recovery path writes a row of its own.
- [ ] `src/mz_agents/runtime/sealer.py:121` `Sealer.handle` writes a `reserved` seal row before the recheck. K7.2.
- [ ] `src/mz_agents/runtime/sealer.py:143` `_settle` writes a `released` row on a failed recheck. K7.2 wants nothing written.
- [ ] `src/mz_agents/runtime/sealer.py:139` the Settler writes a `sealed` row with output and input into `seals`. K7.2 wants one `accepted(run_id, scope, at)` row and no output.
- [ ] `src/mz_agents/runtime/sealer.py:109` `Sealer.handle` branches on whether the scope is the case. K7.2 says the handler does not ask whether the run ends the case.
- [ ] `src/mz_agents/runtime/sealer.py:138` the retention stamp `expires_at` goes on the case seal row of `seals`. K7.3 wants it with the acceptance row of a run that asked to end.
- [ ] `src/mz_agents/runtime/sealer.py:213` `Sealer.recover` exists. K7.2 removes it.

## Tracing

- [ ] `src/mz_agents/runtime/effects.py:170` the gate emits an `admit` span with `mz_agents.admitted`. Guide operations/observability.md documents an `attempt` span, with whether it wrote `attempting` or `unknown`.
- [ ] `src/mz_agents/runtime/effects.py:237` the `act` span sets `mz_agents.outcome` from the answer class only. It records no `mz_agents.issue`, no clean or dirty fact, and no outbox row written (`confirmed`, `retryable`, `failed`, `unknown` or none).
- [ ] `src/mz_agents/runtime/effects.py:257` a lost response is recorded on the `act` span as outcome `unknown`, the same as an `unknown` answer. K5.5 treats them differently.
- [ ] `src/mz_agents/runtime/sealer.py:110` the Settler emits a `seal` span with `mz_agents.reserved` and outcome `sealed`, `released` or `skipped`. Guide operations/observability.md documents an `accept` span with its scope.
- [ ] `src/mz_agents/runtime/sealer.py:225` `Sealer.recover` emits `seal` spans with `mz_agents.recovered`. The guide has no such span, and K7.2 removes recovery.
- [ ] `src/mz_agents/runtime/tracing.py:4` the module docstring lists `invoke`, `admit`, `act`, `seal`. The guide lists `invoke`, `attempt`, `act`, `accept`.
- [ ] `src/mz_agents/runtime/tracing.py:4` no span or attribute names an operator decision, the `issue:` key, a `retryable` row or an acceptance. The guide names none either beyond `attempt` and `accept`, so only those two are required.

## Docstrings

- [ ] `src/mz_agents/sdk/declarations.py:86` `Idempotent` says an unclassified body exception counts as retryable. K5.10 and DD27 want it stated as `unknown`.
- [ ] `src/mz_agents/sdk/declarations.py:102` `NotIdempotent` describes its own rule for unclassified exceptions. K5.10 wants the one rule stated, and the window of 0.
- [ ] `src/mz_agents/sdk/declarations.py:359` `action()` says any other exception "is classified by `idempotency`". DD27 says it is `unknown`.
- [ ] `src/mz_agents/sdk/declarations.py:375` `action()` documents no `retryable` parameter and no overlap refusal. DD31.
- [ ] `src/mz_agents/sdk/errors.py:161` `OutcomeUnknownError` does not say that every unclassified action exception is treated the same way. K5.10, guide reference/errors.md.
- [ ] `src/mz_agents/sdk/errors.py:148` `RetryableError` does not mention types listed in `retryable=`. Guide reference/errors.md.
- [ ] `src/mz_agents/sdk/errors.py:81` `EffectUnknownError` says an operator must reconcile it, and not that it is raised only under `on_unknown="raise"`. Guide reference/errors.md.
- [ ] `src/mz_agents/sdk/errors.py:69` `EffectUndoneError` says the ID never runs again and only `reissue=` declares it anew. DD30 moves a released issue on its own, so the error is raised only in a case that asked for the undo.
- [ ] `src/mz_agents/sdk/errors.py:3` the module docstring's list of effect errors has no `EffectAbandonedError`.
- [ ] `src/mz_agents/sdk/ctx.py:1662` the `ctx.act` docstring documents no `on_unknown`, no decision handling and no `reissue=` refusal for unknown or abandoned errors. K5.12.
- [ ] `src/mz_agents/sdk/ctx.py:1697` the `ctx.act` docstring says a failed or undone effect runs again only in a step after an automatic undo. DD30 says a declaration after an engine undo declares the next issue.
- [ ] `src/mz_agents/sdk/ctx.py:1556` the `ctx.undo` docstring does not say it waits for what the case has in flight or for a decision on an owned `unknown` effect. DD29.
- [ ] `src/mz_agents/runtime/effects.py:1` the module docstring describes reserve-then-recheck, `admitted` and `released` rows, and several runtimes. K5.
- [ ] `src/mz_agents/runtime/effects.py:206` the `execute` docstring describes the window from the first attempt and the in-loop retry. K5.3 to K5.5.
- [ ] `src/mz_agents/runtime/sealer.py:1` the module docstring describes `reserved`, `sealed`, `released` seal rows and several runtimes. K7.
- [ ] `src/mz_agents/runtime/runtime.py:1` the module docstring says several runtimes may run with reservations, and names `eligible` and `sealing`. H2, K5, K7.
- [ ] `src/mz_agents/runtime/runtime.py:43` the `RuntimeConfig` docstring says the sweep recovers effects in `stuck_effects`. K5.7.
- [ ] `src/mz_agents/runtime/runtime.py:88` the `Runtime.run` docstring says it recovers mid-flight effects and seals before the loops. Recovery wants only the loops.
- [ ] `src/mz_agents/runtime/sql/tables.sql:106` the `seals` comment describes case and scope seals with reservations. K7.
- [ ] `src/mz_agents/runtime/sql/views/05_gate.sql:122` the `admissible` comment says it ignores whether the key is claimed and must tolerate its own reservation. K5.3.
- [ ] `src/mz_agents/runtime/sql/views/04_agenda.sql:4` the `sealable` and `sealing` comments describe the case arm and the reservation. K7.
- [ ] `src/mz_agents/client.py:534` the `resolve_conflict` docstring does not mention the `failed` holder or the refusal of an `unknown` holder. DD24.
- [ ] `src/mz_agents/client.py:275` the `Client` docstring does not say it sets strict serializable isolation. Guide reference/client.md.
- [ ] `src/mz_agents/client.py:109` the `CaseDescription` docstring says `sealing` means the runtime is about to seal it. The guide says about to accept it.
- [ ] `src/mz_agents/client.py:329` `Client.cancel` and `pause` docstrings say "admitted". Wording only, K5 has no admission row.
- [ ] `src/mz_agents/testing.py:877` `Simulation.effects` lists status `admitted` and omits `compensated`. Guide reference/testing.md.
- [ ] `src/mz_agents/testing.py:741` `Simulation.settle` says "no effect eligible" and "no case waiting to be sealed". Guide reference/testing.md says admissible and accepted.
- [ ] `src/mz_agents/runtime/audit.py:1` the module docstring lists `seals` as holding case seals. K7 moves them to `accepted`.

## Unclear

- `src/mz_agents/runtime/sql/views/06_operations.sql:15` `stuck_compensations` lists every undo effect that is `failed` or `unknown`, including an asked undo whose target is still owned. K6.4 says "an orphan whose undo is failed or unknown". Unclear whether an asked undo should be listed.
- `src/mz_agents/runtime/sql/views/03_current.sql:43` the `superseded` status and `EffectSupersededError` have no counterpart in the model's states. The guide keeps them. Unclear whether the `outcome:` arm should keep `superseded` once it reads `effect_state` with `idle`.
- Section 11 of the model says it "has no switch" for a write repeated after an undo, while the `redo_after_undo` decision adds one. The model file needs updating, not the code.
- Whether the voiding of steps (`voided`, the `_generation` loop in `ctx.act`) survives DD30 or is replaced by the `issue:` key. K5.1 still names `voided` as a reader of `effect_state`, so it seems to stay, but the `_generation` reissue path in `ctx.act` overlaps with DD30.
- `src/mz_agents/runtime/audit.py:38` whether `accepted`, `declared` and `decisions` belong in the export. The guide (operations/cli.md, operations/maintenance.md) names only runs, intents, outbox rows and deadline rows.
