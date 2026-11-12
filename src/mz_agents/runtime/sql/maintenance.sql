-- mz-agents engine: maintenance. Run on a timer, at any moment. Each statement
-- deletes rows no view can see (by the insert-only write discipline), deletes
-- rows past the retention period, or moves the rows of an archived case to the
-- `archive_` tables, which no view reads. The retention period is
-- RuntimeConfig.retention.
--
-- `maintenance_clock` holds one row, `at`: the pass's logical time, read with
-- mz_now() before the first statement and bound by the caller
-- (EngineSchema.maintenance_statements). Retention cutoffs, `expires_at` checks
-- and `archived_at` stamps all read it, so they are on the clock the seals and
-- facts are stamped with. Materialize rejects mz_now() in a write statement.

-- Superseded runs. Intents first: stale_runs is computed from runs.
DELETE FROM intents WHERE run_id IN (SELECT run_id FROM stale_runs);
DELETE FROM runs    WHERE run_id IN (SELECT run_id FROM stale_runs);

-- Results replaced by a newer result for the same call.
DELETE FROM results WHERE (fingerprint, at) IN (
    SELECT r.fingerprint, r.at
    FROM results r
    WHERE EXISTS (SELECT FROM results n WHERE n.fingerprint = r.fingerprint AND n.at > r.at));

-- Reads of finished cases' latest runs, and their children once case-sealed,
-- after every effect they declare has its key claimed. Effect intents stay:
-- `orphans` tells an effect the case still declares from one nothing declares
-- by them. A child not yet case-sealed is owned by the finished case, and runs
-- to its end. Reads of `sealed:` and `checkpoint:` keys stay: they are what
-- reaches the steps and iterations whose effects the case owns.
DELETE FROM intents
WHERE run_id IN (SELECT run_id FROM retired_runs)
  AND ((kind = 'read' AND key NOT LIKE 'sealed:%' AND key NOT LIKE 'checkpoint:%')
       OR (kind = 'child' AND (val ->> 'workflow', val ->> 'case_id') IN (SELECT workflow, case_id FROM finished)));

-- Retention: the calls, approvals and their answers, logs and event facts of
-- cases finished over the retention period ago. Logs of superseded runs are
-- kept until then: they are the audit trail.
DELETE FROM approval_responses WHERE fingerprint IN (
    SELECT c.fingerprint
    FROM requests c
    JOIN finished f ON f.workflow = c.workflow AND f.case_id = c.request ->> 'case'
    WHERE c.kind = 'person' AND f.at < (SELECT at FROM maintenance_clock)::timestamptz - /*@RETENTION@*/);

DELETE FROM requests WHERE fingerprint IN (
    SELECT c.fingerprint
    FROM requests c
    JOIN finished f ON f.workflow = c.workflow AND f.case_id = c.request ->> 'case'
    WHERE f.at < (SELECT at FROM maintenance_clock)::timestamptz - /*@RETENTION@*/);

-- Results of requests deleted above.
DELETE FROM results r
WHERE NOT EXISTS (SELECT FROM requests c WHERE c.fingerprint = r.fingerprint);

DELETE FROM logs WHERE (workflow, case_id) IN (
    SELECT workflow, case_id FROM finished
    WHERE at < (SELECT at FROM maintenance_clock)::timestamptz - /*@RETENTION@*/);

DELETE FROM facts WHERE kind = 'event' AND (workflow, case_id) IN (
    SELECT workflow, case_id FROM finished
    WHERE at < (SELECT at FROM maintenance_clock)::timestamptz - /*@RETENTION@*/);

-- Archiving. A case is archived once it sealed over the retention period ago,
-- or its retained result expired, and is settled: every effect it owns has its
-- key claimed or was compensated, none it declared is reserved, in flight or
-- unknown, or still counts against a budget window, no orphan it declared
-- awaits its undo or its workflow's revisit handler, and every child it
-- declares is finished. Its runs, intents
-- and seals move to the archive, and its `start` facts are deleted, so its ID
-- is free again. A `cancel` fact stays, so a cancelled case never comes back.
--
-- `named`: a source other than its seal still names the case. A row of its
-- case relation, a declaration as a child of a case not archived, a live read
-- of its `result:case:` key, or the effect a `hold:` or `undo:` case or the
-- orphans a revisit handler's case is about. Its case seal then stays, so it
-- stays finished with its result, and moves once nothing names it. A case
-- whose retained result expired is never named: its seal moves, so the next
-- parent that declares it runs it afresh.
--
-- The snapshot is a temporary table, so every statement below moves the same
-- cases, whatever the earlier statements change in the views.
DROP TABLE IF EXISTS archiving_cases;
CREATE TEMPORARY TABLE archiving_cases (workflow text, case_id text, named bool);
INSERT INTO archiving_cases
SELECT f.workflow, f.case_id,
       (f.expires_at IS NULL OR f.expires_at > (SELECT at FROM maintenance_clock))
       AND ((f.workflow, f.case_id) IN (/*@CASE_RELATIONS@*/)
       OR EXISTS (SELECT FROM owned o
                  WHERE o.kind = 'child' AND o.val ->> 'workflow' = f.workflow AND o.val ->> 'case_id' = f.case_id)
       OR EXISTS (SELECT FROM live_intents i
                  WHERE i.kind = 'read' AND i.key = 'result:case:' || ESC(f.workflow) || '/' || ESC(f.case_id))
       OR (f.workflow LIKE 'hold:%' AND EXISTS (SELECT FROM owned o WHERE o.kind = 'effect' AND o.ref = f.case_id))
       OR (f.workflow LIKE 'undo:%' AND EXISTS (SELECT FROM orphans s WHERE s.effect_id = f.case_id))
       OR EXISTS (SELECT FROM revisit_handlers h
                  JOIN effect_declarers x ON x.workflow = h.workflow
                  JOIN orphans s ON s.effect_id = x.effect_id
                  WHERE h.handler = f.workflow AND x.case_id = f.case_id))
FROM finished f
WHERE (f.at < (SELECT at FROM maintenance_clock)::timestamptz - /*@RETENTION@*/
       OR f.expires_at <= (SELECT at FROM maintenance_clock))
  AND NOT EXISTS (
      SELECT FROM owned o
      WHERE o.workflow = f.workflow AND o.case_id = f.case_id AND o.kind = 'effect'
        AND NOT EXISTS (SELECT FROM claims k WHERE k.action = o.val ->> 'action' AND k.key = o.val ->> 'key')
        AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = o.ref AND s.state = 'compensated'))
  AND NOT EXISTS (
      SELECT FROM effect_declarers x
      JOIN effect_state s ON s.effect_id = x.effect_id
      WHERE x.workflow = f.workflow AND x.case_id = f.case_id AND s.state IN ('admitted', 'attempting', 'unknown'))
  AND NOT EXISTS (
      SELECT FROM effect_declarers x
      JOIN outbox o ON o.effect_id = x.effect_id
      JOIN budgets b ON b.action = o.action
      WHERE x.workflow = f.workflow AND x.case_id = f.case_id AND o.state = 'admitted'
        AND (SELECT at FROM maintenance_clock) < o.at::timestamptz
                    + greatest(coalesce(b.rate_ms, 0), coalesce(b.value_ms, 0)) * INTERVAL '1 millisecond')
  AND NOT EXISTS (
      SELECT FROM effect_declarers x
      JOIN orphans s ON s.effect_id = x.effect_id
      WHERE x.workflow = f.workflow AND x.case_id = f.case_id
        AND (EXISTS (SELECT FROM undo_actions u WHERE u.action = s.action)
             OR EXISTS (SELECT FROM revisit_handlers h
                        WHERE h.workflow = f.workflow
                          AND NOT EXISTS (SELECT FROM finished g
                                          WHERE g.workflow = h.handler AND g.case_id = f.case_id))))
  AND NOT EXISTS (
      SELECT FROM owned o
      WHERE o.workflow = f.workflow AND o.case_id = f.case_id AND o.kind = 'child'
        AND NOT EXISTS (SELECT FROM finished g
                        WHERE g.workflow = o.val ->> 'workflow' AND g.case_id = o.val ->> 'case_id'));

-- The calls, approvals and their answers, logs and event facts of the cases
-- archived, whatever the retention arms above saw, so a case that runs again
-- under an archived ID asks its questions afresh.
DELETE FROM approval_responses WHERE fingerprint IN (
    SELECT c.fingerprint
    FROM requests c
    JOIN archiving_cases a ON a.workflow = c.workflow AND a.case_id = c.request ->> 'case'
    WHERE c.kind = 'person');

DELETE FROM requests WHERE fingerprint IN (
    SELECT c.fingerprint
    FROM requests c
    JOIN archiving_cases a ON a.workflow = c.workflow AND a.case_id = c.request ->> 'case');

DELETE FROM results r
WHERE NOT EXISTS (SELECT FROM requests c WHERE c.fingerprint = r.fingerprint);

DELETE FROM logs WHERE (workflow, case_id) IN (SELECT workflow, case_id FROM archiving_cases);

DELETE FROM facts WHERE kind = 'event' AND (workflow, case_id) IN (SELECT workflow, case_id FROM archiving_cases);

-- The effects to compact, each with its state and its newest outbox row's
-- time: those archived cases declared that no other case's runs declare and
-- that are no orphans, and any effect whose every reservation was released,
-- which is as if it had no rows.
DROP TABLE IF EXISTS archiving_effects;
CREATE TEMPORARY TABLE archiving_effects (effect_id text, state text, upto mz_timestamp);
INSERT INTO archiving_effects
SELECT s.effect_id, s.state, max(o.at)
FROM effect_state s
JOIN outbox o ON o.effect_id = s.effect_id
WHERE s.state IN ('confirmed', 'failed', 'compensated', 'released')
  AND EXISTS (SELECT FROM effect_declarers x
              JOIN archiving_cases a ON a.workflow = x.workflow AND a.case_id = x.case_id
              WHERE x.effect_id = s.effect_id)
  AND NOT EXISTS (SELECT FROM effect_declarers x
                  WHERE x.effect_id = s.effect_id
                    AND NOT EXISTS (SELECT FROM archiving_cases a
                                    WHERE a.workflow = x.workflow AND a.case_id = x.case_id))
  AND NOT EXISTS (SELECT FROM orphans r WHERE r.effect_id = s.effect_id)
GROUP BY s.effect_id, s.state
UNION ALL
SELECT s.effect_id, s.state, max(o.at)
FROM effect_state s
JOIN outbox o ON o.effect_id = s.effect_id
WHERE s.state = 'released'
  AND NOT EXISTS (SELECT FROM effect_declarers x
                  JOIN archiving_cases a ON a.workflow = x.workflow AND a.case_id = x.case_id
                  WHERE x.effect_id = s.effect_id)
GROUP BY s.effect_id, s.state;

-- Claim compaction, first for the effects that keep their key: a `confirmed`
-- or `failed` effect gets one `retired` row, a copy of its newest row stamped
-- just after it, before its declarations leave, so it is never an orphan. Its
-- earlier rows move.
INSERT INTO outbox (workflow, effect_id, action, key, args, state, error, result, compensates, owner, at,
                    code_version, retired)
SELECT s.workflow, s.effect_id, s.action, s.key, s.args, s.state, s.error, s.result, s.compensates, s.owner,
       (a.upto::text::bigint + 1)::text::mz_timestamp, s.code_version, true
FROM effect_state s
JOIN archiving_effects a ON a.effect_id = s.effect_id
WHERE a.state IN ('confirmed', 'failed');

INSERT INTO archive_outbox
SELECT o.*, (SELECT at FROM maintenance_clock)
FROM outbox o
JOIN archiving_effects a ON a.effect_id = o.effect_id
WHERE a.state IN ('confirmed', 'failed') AND o.at <= a.upto;

DELETE FROM outbox o
WHERE EXISTS (SELECT FROM archiving_effects a
              WHERE a.effect_id = o.effect_id AND a.state IN ('confirmed', 'failed') AND o.at <= a.upto);

-- The archived cases' intents, then their runs.
INSERT INTO archive_intents
SELECT i.*, (SELECT at FROM maintenance_clock)
FROM intents i
WHERE i.run_id IN (SELECT r.run_id FROM runs r
                   JOIN archiving_cases a ON a.workflow = r.workflow AND a.case_id = r.case_id);

DELETE FROM intents
WHERE run_id IN (SELECT r.run_id FROM runs r
                 JOIN archiving_cases a ON a.workflow = r.workflow AND a.case_id = r.case_id);

INSERT INTO archive_runs
SELECT r.*, (SELECT at FROM maintenance_clock)
FROM runs r
JOIN archiving_cases a ON a.workflow = r.workflow AND a.case_id = r.case_id;

DELETE FROM runs WHERE (workflow, case_id) IN (SELECT workflow, case_id FROM archiving_cases);

-- Their `start` facts go before their case seals, so a case never exists
-- without its seal and runs again.
DELETE FROM facts WHERE kind = 'start' AND (workflow, case_id) IN (
    SELECT workflow, case_id FROM archiving_cases WHERE NOT named);

INSERT INTO archive_seals
SELECT s.*, (SELECT at FROM maintenance_clock)
FROM seals s
JOIN archiving_cases a ON a.workflow = s.workflow AND a.case_id = s.case_id
WHERE s.scope <> '' OR NOT a.named;

DELETE FROM seals s
WHERE EXISTS (SELECT FROM archiving_cases a
              WHERE a.workflow = s.workflow AND a.case_id = s.case_id AND (s.scope <> '' OR NOT a.named));

-- Claim compaction for the effects that free their key: every row of a
-- `released` effect, and of a `compensated` one once its declarations left
-- above, so it never becomes a version again.
INSERT INTO archive_outbox
SELECT o.*, (SELECT at FROM maintenance_clock)
FROM outbox o
JOIN archiving_effects a ON a.effect_id = o.effect_id
WHERE a.state IN ('compensated', 'released') AND o.at <= a.upto;

DELETE FROM outbox o
WHERE EXISTS (SELECT FROM archiving_effects a
              WHERE a.effect_id = o.effect_id AND a.state IN ('compensated', 'released') AND o.at <= a.upto);

DROP TABLE archiving_effects;
DROP TABLE archiving_cases;
DROP TABLE maintenance_clock;
