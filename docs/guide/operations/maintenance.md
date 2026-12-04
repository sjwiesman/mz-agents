# Maintenance and archiving

This page explains what maintenance deletes and archives, how retention works, how to run a pass by hand, and how to export an audit trail. It is for operators who own the storage and the audit requirements of a deployment.

## Why maintenance exists

The engine's tables are insert-only. Every run, read, declaration and outbox transition adds rows, and none is updated. Maintenance keeps the tables from growing without bound. It deletes rows no view reads anymore, and moves the rows of cases that ended long ago to archive tables that no view reads. It never changes what any view says about a live case.

The runtime runs maintenance every `RuntimeConfig.maintenance_every` (default 5 minutes). Maintenance is a set of SQL statements, so it is safe to run at any moment, also while the runtime works. A failed pass is logged and the next pass tries again.

## What it deletes

- **Stale runs**, with their reads and declarations. A run is stale when a newer run of its case is done, and no seal of a step or iteration names it, and it declared no effect that is committed through it. The view `stale_runs` lists them.
- **Superseded results**, replaced by a newer result for the same call.
- **The reads of a case that ended with `ctx.end`**, once every effect it declares is settled. Its effect declarations stay.
- **The calls, approvals, answers, logs and event facts** of cases that ended with `ctx.end` more than `retention` ago.

It keeps the newest run and the newest done run of every case, every run a seal names, every run that committed an effect, and every `outbox` row of an effect a case that is not archived declared.

## What it archives

Maintenance archives a case that ended, however it ended:

- **By `ctx.end`.** It is archived once it ended more than `RuntimeConfig.retention` ago (default 7 days).
- **By departure.** Its row left the cases view and `grace` passed. It is archived once its newest run is older than `retention`.
- **By stop.** `Client.stop` or `mz-workflows stop` ended it. It is archived once its newest run is older than `retention`.

In each case its effects must be final first:

- Every effect it still owns is `confirmed`, `failed` or `compensated`.
- None it declared is `admitted`, `attempting` or `unknown`, or still counts against a budget window.
- No orphan it declared waits for its undo. The maintained effects of a case that ended by departure or stop are undone first.
- Every child it declares has ended with `ctx.end`.

Archiving moves its runs, intents and deadline rows to `archive_runs`, `archive_intents` and `archive_seals`, with `archived_at`, and deletes its `start` fact. The `stays` rows stay, so a row that comes back is numbered as its next stay (`KEY~n`) and never reuses an archived case ID. A case started from code has its ID free again: a `start` with the same ID starts a new case. A stopped case's `stop` fact stays, so a stopped ID never comes back.

A case that ended with `ctx.end` and that something else still names keeps its seal and its result until a later pass: a row of its cases view, a parent that is not archived, or a live read of its result. A retained child (`ctx.child(..., retain=...)`) whose result expired is archived whatever names it.

A case that declared an `unknown` effect is not archived, decided or not. Its rows stay in the hot tables as the record of the effect.

### The outbox after archiving

An effect that only archived cases declared, and that is no orphan, is compacted:

- A `confirmed` or `failed` effect keeps one copy of its newest row, marked `retired`. Its outcome stays readable for as long as the engine runs, and it is never an orphan, so nothing undoes it. A retired effect frees its business key: a later case may act on the same key. Its earlier rows move to `archive_outbox`.
- A `compensated` effect moves whole, with the rows of its undo, and its business key is free.
- An effect whose every reservation was released moves whole, whatever its case.

## Choosing retention

`retention` is how long an ended case stays queryable in the hot tables. Keep it longer than:

- Every budget window of your actions, because an effect counts against its budget until the window passes.
- Every wait a reader of the case's result may have, such as a parent or an application polling `case_results`.

Longer retention costs storage and memory in the views, not correctness.

## Running a pass by hand

```
mz-workflows maintain --retention-days 30 http://refunds-1:8765
```

Runs one pass with the given retention. Pass the same manifests as for `deploy`. Use it for a one-off pass, for example after stopping many cases, or when the runtime's timer is off (`maintenance_every=None`).

## Exporting an audit trail

Archiving keeps runs, intents, outbox rows and deadline rows. Calls, approvals, answers, logs and events of archived cases are deleted, not archived. If you need those for audit, export before retention passes, or keep retention long enough.

```
mz-workflows export --since 2026-11-01 --out audit.jsonl
```

writes every run, intent, outbox row and deadline row stamped at or after the time, from the hot tables and the archive tables, as JSON lines:

```
{"table":"runs","archived_at":1762981200000,"row":{"run_id":"5f29...","workflow":"order_exception",...}}
```

`archived_at` is null for a row not archived yet. Run it on a schedule and ship the file to your audit store. `--since` takes epoch milliseconds or an ISO 8601 time.

## Resetting

`mz-workflows reset --yes` drops the engine schema and every row in it. It is for development. In production it forgets every case and every effect, including effects that were sent and that the engine would have undone.
