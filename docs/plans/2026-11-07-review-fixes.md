# Fixes from the adversarial review of the engine

Status: proposed, not implemented.

Five findings of the review are bugs in the engine as built. This plan covers them in order of severity. Each section states the failure, the fix, and the tests. The findings against the two proposed designs are folded into those plans (`2026-11-06-own-writes.md`, `2026-11-07-read-rounds.md`), and the table at the end maps every finding to its verdict and where it is addressed.

## 1. A finishing run validates itself

### Failure

`finished` is every case whose latest run has `finished = true` (`02_cases.sql:102-103`), and `live_intents` drops the reads of a finished case the moment that run is latest, while keeping its effects (`02_cases.sql:107-113`). A run is recorded after its read transaction closes (`invoker.py:209`). If a premise changes in between, the model says the run lands already rolled back. For a finishing run that is false: the run is recorded, the case is finished at once, its reads stop counting, `rollback` has nothing to compare, and its effects stay live and admissible. A step that reads `ship = true`, declares the shipment and calls `ctx.finish()` ships even though `ship` flipped before the run was recorded, and the case can never re-run.

### Fix

Finishing becomes a transition the runtime accepts after a recheck, with the same shape as effect admission. Recording the run is the reservation. The run's reads stay live until a `finishes` row accepts it.

Table:

```sql
CREATE TABLE IF NOT EXISTS finishes (workflow text, case_id text, run_id text, at mz_timestamp);
```

Views (`02_cases.sql`):

```sql
CREATE VIEW finished AS
SELECT DISTINCT l.workflow, l.case_id
FROM latest l
JOIN finishes f USING (run_id)
WHERE l.finished;

CREATE VIEW finishing AS
SELECT l.run_id, l.workflow, l.case_id
FROM latest l
WHERE l.finished AND l.status = 'done'
  AND NOT EXISTS (SELECT FROM finishes f WHERE f.run_id = l.run_id)
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id);

CREATE DEFAULT INDEX ON finishing;
```

`live_intents` keeps using `finished`, so a finishing run's reads count until acceptance. `result:case:` in `current_base` and `case_results` select the finishing run through `finishes` rather than `latest WHERE finished`, so a parent consumes a child's result only once the child has ended. `finishing` is defined after `rollback`, which means it moves from `02_cases.sql` to `04_agenda.sql`.

Runtime: a fifth subscription, `finishing -> Finisher.accept`. The handler reads `finishing` for the run strictly after the watcher offered it, and inserts the `finishes` row if the run is still there:

```python
async def accept(self, row: tuple) -> None:
    run_id, workflow, case_id = row
    async with self.pool.connection() as conn:
        cur = await conn.execute("SELECT 1 FROM finishing WHERE run_id = %s", [run_id])
        if await cur.fetchone() is None:
            return  # Rolled back since it was offered. The case is due again.
        await conn.execute("INSERT INTO finishes (workflow, case_id, run_id, at) VALUES (%s, %s, %s, now())",
                           [workflow, case_id, run_id])
```

The case ends when the `finishes` row commits. Every change committed before the recheck is seen: the run is rolled back, `finishing` drops it, `due` lists the case, and the re-run decides again. A change committed between the recheck and the insert is not reacted to, exactly like a change after the case ended. That window holds one statement and no network call, which is the same residue admission has between its recheck and `/act`.

Maintenance: `DELETE FROM finishes WHERE run_id NOT IN (SELECT run_id FROM runs)`, after the `stale_runs` deletes.

### Tests

- Engine: record a finishing run whose recorded read differs from `current`. Assert the case is not in `finished`, the run is in `rollback`, the case is in `due`, and its effects are not in `admissible`.
- Engine: record a finishing run whose reads match, insert `finishes`, change a read. Assert the case stays finished and nothing is due.
- Sim: a step that declares an effect and finishes, with the premise flipped between the invoke and the record (hook the endpoint to flip it). Assert the effect is never admitted and the re-run lands.
- Sim: finish with the runtime killed between the record and the accept. Assert the restart accepts it and `result:case:` appears.

## 2. Idempotency windows do not survive restarts or backoff

### Failure

`execute` starts its clock when called (`effects.py:115`) and checks `ttl_ms` before the backoff sleep (`effects.py:137`, `146`), so the attempt after the sleep can fall outside the window. `_recover_one` calls `execute` again for an `attempting` idempotent effect (`effects.py:181`), which resets the clock and the attempt count. A refund that succeeded at the provider before a crash, recovered after the provider's deduplication record expired, is sent again and performed again. The paper's claim that an `Idempotent` action is retried within `ttl` and deduplicated to once is false across a crash.

### Fix

The outbox already persists every attempt. Derive the window and the attempt count from it, and check immediately before every send, recovery included.

```sql
CREATE VIEW attempts AS
SELECT effect_id, min(at) AS first_at, count(*) AS attempts
FROM outbox
WHERE state = 'attempting'
GROUP BY effect_id;
```

```python
async def execute(self, conn, eff):
    decl, client = self.registry.action(eff["action"])
    idempotent = isinstance(decl.idempotency, Idempotent)
    while True:
        cur = await conn.execute("SELECT first_at::text, attempts FROM attempts WHERE effect_id = %s", [eff["effect_id"]])
        row = await cur.fetchone()
        first_at, attempt = (None, 0) if row is None else (int(row[0]), int(row[1]))
        now = await self.db.now(conn)
        if first_at is not None and (not idempotent or now >= first_at + decl.idempotency.ttl_ms):
            # A retry past the target's deduplication window could execute twice.
            await _outbox(conn, eff, "unknown", "idempotency window closed before the outcome was known")
            return
        if attempt >= decl.retry.max_attempts:
            await _outbox(conn, eff, "unknown" if last_cls == "unknown" else "failed", last_error)
            return
        attempt += 1
        await _outbox(conn, eff, "attempting")
        ...send, classify, decide whether to retry as today...
        await asyncio.sleep(backoff)
```

The window opens at the first `attempting` row, which the runtime writes before the first send, so it never overstates what the target promised. Both clocks come from Materialize (`db.now`), so runtime clock skew does not enter. A non-idempotent effect with any prior attempt is `unknown` at once, which is what recovery does today, now in one place. `_recover_one` calls `execute` for `attempting` effects of every idempotency class and lets it decide.

The retry decision after a classified failure is unchanged. What changes is that the check sits at the top of the loop, after the sleep, and reads durable state.

### Tests

- Runtime: an idempotent action whose first attempt raises a transport error, with `ttl` shorter than the backoff. Assert exactly one `/act` request and a final `unknown` naming the window.
- Runtime: write `attempting` rows older than `ttl` into the outbox, call `recover`. Assert no `/act` request and a final `unknown`.
- Runtime: `attempting` rows younger than `ttl`, `recover`. Assert one more request with the same idempotency key and `attempt` equal to the row count plus one.

## 3. Admission does not check whose claim it holds

### Failure

`admissible` ignores claims so that the runtime's recheck is not blocked by its own reservation (`05_gate.sql:75-100`). The recheck therefore also ignores every other effect's claim on the same (action, key). The effect queue keys work by `effect_id` (`runtime.py:89`), and a queued task whose row has left `eligible` still runs when a slot frees (`watch.py:144-156`). Two versions E1 and E2 of one key, wanted alternately as inputs flap, can both be queued. E1 reserves, rechecks and executes. Inputs move to E2, its stale task runs, it reserves, its recheck finds E2 the only wanted version and admissible, and it executes. Both versions of one business key have run under one runtime.

### Fix

Three parts.

A reservation is confirmed only when the key has no other holder:

```sql
CREATE VIEW claim_holders AS
SELECT DISTINCT s.effect_id, s.action, s.key
FROM effect_state s
WHERE s.state <> 'released'
  AND NOT (s.state = 'failed' AND EXISTS (
      SELECT FROM live_intents i WHERE i.kind = 'effect' AND i.val ->> 'supersedes' = s.effect_id));

CREATE VIEW claims AS
SELECT DISTINCT action, key FROM claim_holders;

CREATE VIEW clear_to_run AS
SELECT a.*
FROM admissible a
WHERE NOT EXISTS (SELECT FROM claim_holders h
                  WHERE h.action = a.action AND h.key = a.key AND h.effect_id <> a.effect_id);

CREATE INDEX clear_to_run_effect_id ON clear_to_run (effect_id);
```

`Effects._admissible` reads `clear_to_run`. A reservation whose key another effect holds is released, whatever the other effect's state.

The effect queue keys work by business key: `WorkQueue("effect", eligible, lambda r: (r[1], r[2]), ...)`. Two versions of one key are never in flight together in one runtime, so two fresh reservations cannot each see the other and both release.

`WorkQueue._handle` drops work whose row left the view while it waited for a slot:

```python
async with self._slots:
    if row not in self.watcher.rows:
        return
    await self.handler(row)
```

### Tests

- Engine: outbox rows admitting E1 on key K, then an `admitted` row for E2 on K with E2 the only wanted version. Assert E2 is in `admissible` and not in `clear_to_run`.
- Runtime: a watcher snapshot holding two `eligible` rows for one key, a handler that records which effect ids reach `/act`. Assert at most one does and the other is `released`.
- Runtime: a row dispatched, removed from the watcher before the slot frees. Assert the handler is not called.

## 4. Revisit compensates an effect another case still wants

### Failure

Effects are global: equal (action, key, args, issue) from any case is one effect. `orphans` is global too, an effect no live run declares (`06_operations.sql:5-9`). The revisit arm of `cases` is not: it opens a `revisit:<wf>:<step>` case whenever the withdrawing step's latest done run stops declaring an effect past the gate (`02_cases.sql:27-43`), without asking whether another case still declares it. Cases A and B share shipment E. A re-decides and withdraws it, B still wants it. A's revisit case opens and the documented handler recalls B's shipment.

### Fix

The revisit arm opens only for effects nobody declares. Inside the `cases` recursion `latest_run` is the set of live runs, so the global check is one more `NOT EXISTS`:

```sql
SELECT 'revisit:' || o.workflow || ':' || o.step, o.case_id, jsonb_build_object('effects', ...), NULL, NULL
FROM (SELECT DISTINCT r.workflow, r.case_id, r.step, s.effect_id, s.action, s.args, s.state
      FROM effect_state s
      JOIN intents i ON i.kind = 'effect' AND i.ref = s.effect_id
      JOIN runs r ON r.run_id = i.run_id
      JOIN revisit_handlers h ON h.workflow = r.workflow AND h.step = r.step
      WHERE s.state IN ('admitted', 'attempting', 'executed', 'confirmed')
        AND NOT EXISTS (SELECT FROM intents j JOIN latest_run l USING (run_id)
                        WHERE j.kind = 'effect' AND j.ref = s.effect_id)
        AND NOT EXISTS (SELECT FROM latest_run l
                        WHERE l.workflow = r.workflow AND l.case_id = r.case_id AND l.step = r.step
                          AND l.status <> 'done')) o
GROUP BY o.workflow, o.case_id, o.step
```

The first `NOT EXISTS` is `orphans` restated inside the recursion. The second keeps the existing rule that a pending run of the withdrawing step is still deciding.

When several cases shared an effect and all withdraw it, every step that declared it gets a revisit case. Compensations are effects with business keys, so handlers that agree produce one compensation and handlers that disagree produce a conflict for an operator. The handler docs say so.

### Tests

- Engine: two cases declaring one effect past the gate, one withdraws. Assert no revisit case. The other withdraws. Assert one revisit case per withdrawing (case, step), each listing the effect.
- Sim: the shipping example with two tickets for one order. Assert the shipment is recalled only after both tickets stop wanting it, and exactly one recall effect runs.

## 5. Children of a re-deciding parent can commit

### Failure

A child exists while its parent's latest done or pending run declares it (`02_cases.sql:59-70`), with no rollback check. `waiting_on_ancestor` keeps the child out of `due` while an ancestor's latest run is rolled back (`03_current.sql:237-241`, `04_agenda.sql:67`), but `admissible` and `approvals` do not consult it (`05_gate.sql:78-100`, `06_operations.sql:38-52`). A child whose effect reads only its input has no `depends` row, so the effect commits while the parent is re-deciding whether the child should exist. A failed parent re-run is not in `rollback` unless its reads changed, so it holds nothing at all.

The review proposes withdrawing the child at once. That would cancel it: every effect it has committed becomes an orphan and is compensated, on a parent's transient failure. The consistent rule is the one `step_blocked` applies to downstream steps: keep the child alive, hold what it wants to commit, and let the parent's next done or pending run decide.

### Fix

```sql
CREATE VIEW waiting_on_ancestor AS
SELECT DISTINCT a.workflow, a.case_id
FROM ancestors a
JOIN latest l ON l.workflow = a.anc_workflow AND l.case_id = a.anc_case
WHERE l.status = 'failed' OR EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id);
```

`admissible` gains a conjunct:

```sql
AND NOT EXISTS (
    SELECT FROM valid_intents i
    JOIN waiting_on_ancestor w ON w.workflow = i.workflow AND w.case_id = i.case_id
    WHERE i.kind = 'effect' AND i.ref = c.effect_id)
```

`approvals` gains `AND NOT EXISTS (SELECT FROM waiting_on_ancestor w WHERE w.workflow = l.workflow AND w.case_id = l.case_id)`, so a request leaves the queue while an ancestor re-decides, as it does while an upstream step does. `held` gains the reason `waiting on an ancestor's re-decision` before the `depends` reason.

`cases.latest_run` keeps selecting the newest done or pending run. A comment states the contract: a child survives its parent's rolled-back or failed re-run and is held meanwhile, and is withdrawn only when the parent's next done or pending run does not declare it.

### Tests

- Engine: parent run declaring child C, rolled back by a changed read. C's effect past its settle window reads only C's input. Assert C is in `cases`, not in `due`, its effect is not in `admissible`, and `held` says why.
- Engine: the parent's latest run is `failed` with unchanged reads. Same assertions.
- Engine: the parent re-runs done without the child. Assert C leaves `cases` and its effect is an orphan.
- Sim: parent spawns a child, child declares an effect, the parent's premise flips and flips back. Assert the child's effect runs once and only after the parent's re-run re-declares the child.

## Order of work

1. Finish acceptance (section 1). It is the only finding that loses an invalidation silently.
2. Admission claim check and per-key queue (section 3). Two versions of one key executing is the gate's one job.
3. Idempotency window from the outbox (section 2).
4. Revisit on global withdrawal (section 4).
5. Ancestor hold on admission and approvals (section 5).

Each lands with its tests and a commit. Sections 1 and 3 touch `effects.py` and `watch.py`, so they share a branch.

## Findings and where they are addressed

| # | Finding | Verdict | Addressed in |
|---|---|---|---|
| 1 | Recovery re-executes past the idempotency window | valid | this plan, section 2. Paper 3.5, 5.7, 6.2 |
| 2 | One runtime can run two versions of one key | valid | this plan, section 3. Paper 3.5, 5.5, 6.1 |
| 3 | `ctx.finish()` validates a stale commit | valid | this plan, section 1. Paper 3.3, 5.3, 5.5, 6.2, 6.3 |
| 4 | Revisit compensates an effect another case wants | valid | this plan, section 4. Paper 3.7, 5.3, 6.2 |
| 5 | Children of a rolled-back or failed parent can commit | valid, different fix: hold rather than withdraw | this plan, section 5. Paper 3.3, 3.4, 3.5, 3.6, 6.2 |
| 6 | Skipping frozen keys blesses a wrong read | valid | own-writes plan: the effective value. Paper 3.8, 5.3 |
| 7 | Freezing only at admission misses late emitters | valid | own-writes plan: freeze attachment per declarer. Paper 3.8 |
| 8 | Freezing an unanswered tool read | valid | own-writes plan: completed observations only. Paper 3.8 |
| 9 | A second reader's `fresh_for` never applies | valid, and true today | own-writes plan: freshness in the call identity. Paper 3.4 |
| 10 | `depends` on values hidden by `frozen` | valid | own-writes plan: provenance of the winning value. Paper 3.8, 5.3 |
| 11 | Convergence across `read_at` values is unproven | valid | read-rounds plan: stable read set assumption, dead-want budget. Paper 5.5, 6.1, 6.2 |
| 12 | Endpoint errors discard learned keys | valid | read-rounds plan: persist on every exit. Paper 5.5 |
| 13 | Unverified `needs` responses | valid | read-rounds plan: verify every round. Paper 5.5, 6.2 |
| 14 | Tied tentative writers | valid | own-writes plan: one writer order. Paper 3.6, 5.3 |
