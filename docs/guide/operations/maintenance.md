# Maintenance and archiving

This page explains what maintenance deletes and archives, how retention works, how to run a pass by hand, and how to export an audit trail. It is for operators who own the storage and the audit requirements of a deployment.

## Why maintenance exists

The engine's tables are insert-only. Every run, read, declaration and outbox transition adds rows, and none is updated. Maintenance keeps the tables from growing without bound. It deletes rows no view reads anymore, and moves the rows of long-finished cases to archive tables that no view reads. It never changes what any view says about an unfinished case.

The runtime runs maintenance every `RuntimeConfig.maintenance_every` (default 5 minutes). Maintenance is a set of SQL statements, so it is safe to run at any moment, also while the runtime works. A failed pass is logged and the next pass tries again.

## What it deletes

- **Stale runs**, with their reads and declarations. A run is stale when it is no longer one of its case's *owning runs* (the runs from its newest accepted run to its latest) and no seal of a step or iteration names it. The view `stale_runs` lists them.
- **Superseded results**, replaced by a newer result for the same call.
- **The calls, approvals, answers, logs and event facts** of cases finished more than `retention` ago.

It keeps every owning run of every case, every run a seal names, and every row of `declared`, `accepted` and `outbox` of a case that is not archived.

## What it archives

A finished case is archived when it finished more than `RuntimeConfig.retention` ago (default 7 days) and its effects are all final:

- Every effect it owns is `confirmed`, `failed` or `compensated`.
- None it declared is `attempting` or `unknown`, or still counts against a budget window.
- No orphan it declared waits for an undo or a revisit handler.
- Every child it declares is finished.

Archiving moves its runs, intents and deadline rows to `archive_runs`, `archive_intents` and `archive_seals`, with `archived_at`. It deletes its `accepted` and `declared` rows and its `start` fact, so the case ID is free: a new row with the same key in the case relation starts a new case. A cancelled case's `cancel` fact stays, so a cancelled ID never comes back.

A case that something else still names stays until a later pass: a row of its case relation, a parent that is not archived, or a live read of its result. A retained child (`ctx.child(..., retain=...)`) whose result expired is archived whatever names it.

A case that declared an `unknown` effect is not archived, decided or not. Its rows stay in the hot tables as the record of the effect.

### The outbox after archiving

An effect that only archived cases declared, and that is no orphan, is compacted:

- A `confirmed` or `failed` effect keeps one copy of its newest row, marked `retired`. Its business key stays taken and its outcome stays readable, for as long as the engine runs. Its earlier rows move to `archive_outbox`.
- A `compensated` effect moves whole, with the rows of its undo, and its business key is free.

## Choosing retention

`retention` is how long a finished case stays queryable in the hot tables. Keep it longer than:

- Every budget window of your actions, because an effect counts against its budget until the window passes.
- Every wait a reader of the case's result may have, such as a parent or an application polling `case_results`.

Longer retention costs storage and memory in the views, not correctness.

## Running a pass by hand

```
mz-agents maintain --retention-days 30 http://refunds-1:8765
```

Runs one pass with the given retention. Pass the same manifests as for `deploy`. Use it for a one-off pass, for example after a large cancel, or when the runtime's timer is off (`maintenance_every=None`).

## Exporting an audit trail

Archiving keeps runs, intents, outbox rows and deadline rows. Calls, approvals, answers, logs and events of archived cases are deleted, not archived. If you need those for audit, export before retention passes, or keep retention long enough.

```
mz-agents export --since 2026-11-01 --out audit.jsonl
```

writes every run, intent, outbox row and deadline row stamped at or after the time, from the hot tables and the archive tables, as JSON lines:

```
{"table":"runs","archived_at":1762981200000,"row":{"run_id":"5f29...","workflow":"order_exception",...}}
```

`archived_at` is null for a row not archived yet. Run it on a schedule and ship the file to your audit store. `--since` takes epoch milliseconds or an ISO 8601 time.

## Resetting

`mz-agents reset --yes` drops the engine schema and every row in it. It is for development. In production it forgets every case and every effect, including effects that were sent and that the engine would have undone.
