-- mz-workflows engine: maintenance. Run on a timer, at any moment. Each statement
-- deletes rows no view can see (by the insert-only write discipline), deletes
-- rows past the retention period, or moves the rows of an archived case to the
-- `archive_` tables, which no view reads. The retention period is
-- RuntimeConfig.retention.

-- Superseded runs. Intents first: stale_runs is computed from runs. A stale
-- run's `declared` rows and `accepted` row stay: the undo order and the undo
-- wait read the first, and a stale run is never the base.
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
    WHERE c.kind = 'person' AND f.at < now() - /*@RETENTION@*/);

DELETE FROM requests WHERE fingerprint IN (
    SELECT c.fingerprint
    FROM requests c
    JOIN finished f ON f.workflow = c.workflow AND f.case_id = c.request ->> 'case'
    WHERE f.at < now() - /*@RETENTION@*/);

-- Results of requests deleted above.
DELETE FROM results r
WHERE NOT EXISTS (SELECT FROM requests c WHERE c.fingerprint = r.fingerprint);

DELETE FROM logs WHERE (workflow, case_id) IN (
    SELECT workflow, case_id FROM finished WHERE at < now() - /*@RETENTION@*/);

DELETE FROM event_inbox WHERE (workflow, case_id) IN (
    SELECT workflow, case_id FROM finished WHERE at < now() - /*@RETENTION@*/);

DELETE FROM event_positions WHERE (workflow, case_id) IN (
    SELECT workflow, case_id FROM finished WHERE at < now() - /*@RETENTION@*/);

-- Archiving. A case is archived once it ended over the retention period ago
-- (it sealed with `ctx.end`, or its newest run is that old and it no longer
-- exists: its row left, or it was stopped), or its retained result expired,
-- and is settled: every effect it owns has its
-- key claimed, stays as an ended case's, or was compensated, none it declared is reserved, in flight or
-- unknown, or still counts against a budget window, no orphan it declared
-- awaits its undo, and every child it declares is finished. Its runs, intents
-- and seals move to the archive, and its `start` facts are deleted, so its ID
-- is free again. A `stop` fact stays, so a stopped case never comes back.
--
-- `named`: a source other than its seal still names the case. A row of its
-- case relation, a declaration as a child of a case not archived, a live read
-- of its `result:case:` key, or the effect a `hold:` or `undo:` case is about. Its case seal then stays, so it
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
       (f.expires_at IS NULL OR f.expires_at > now())
       AND ((f.workflow, f.case_id) IN (/*@CASE_RELATIONS@*/)
       OR EXISTS (SELECT FROM owned o
                  WHERE o.kind = 'child' AND o.val ->> 'workflow' = f.workflow AND o.val ->> 'case_id' = f.case_id)
       OR EXISTS (SELECT FROM live_intents i
                  WHERE i.kind = 'read' AND i.key = 'result:case:' || ESC(f.workflow) || '/' || ESC(f.case_id))
       OR (f.workflow LIKE 'hold:%' AND EXISTS (SELECT FROM owned o WHERE o.kind = 'effect' AND o.ref = f.case_id))
       OR (f.workflow LIKE 'undo:%' AND EXISTS (SELECT FROM orphans s WHERE s.effect_id = f.case_id)))
FROM (SELECT workflow, case_id, at, expires_at FROM finished
      UNION ALL
      SELECT r.workflow, r.case_id, max(r.at), NULL::mz_timestamp
      FROM runs r
      WHERE NOT EXISTS (SELECT FROM cases c WHERE c.workflow = r.workflow AND c.case_id = r.case_id)
        AND NOT EXISTS (SELECT FROM finished g WHERE g.workflow = r.workflow AND g.case_id = r.case_id)
      GROUP BY r.workflow, r.case_id) f
WHERE (f.at < now() - /*@RETENTION@*/ OR f.expires_at <= now())
  AND NOT EXISTS (
      SELECT FROM owned o
      WHERE o.workflow = f.workflow AND o.case_id = f.case_id AND o.kind = 'effect'
        AND NOT EXISTS (SELECT FROM claims k WHERE k.action = o.val ->> 'action' AND k.key = o.val ->> 'key')
        AND NOT EXISTS (SELECT FROM ended_effects x WHERE x.effect_id = o.ref)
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
        AND now() < o.at::timestamptz
                    + greatest(coalesce(b.rate_ms, 0), coalesce(b.value_ms, 0)) * INTERVAL '1 millisecond')
  AND NOT EXISTS (
      SELECT FROM effect_declarers x
      JOIN orphans s ON s.effect_id = x.effect_id
      WHERE x.workflow = f.workflow AND x.case_id = f.case_id
        AND EXISTS (SELECT FROM undo_actions u WHERE u.action = s.action))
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

DELETE FROM event_inbox WHERE (workflow, case_id) IN (SELECT workflow, case_id FROM archiving_cases);

DELETE FROM event_positions WHERE (workflow, case_id) IN (SELECT workflow, case_id FROM archiving_cases);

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

-- A compensated effect whose admission recorded ended effects that still have
-- outbox rows stays, so those effects never hold their key again.
DELETE FROM archiving_effects a
WHERE a.state = 'compensated'
  AND EXISTS (SELECT FROM outbox o
              JOIN outbox n ON n.effect_id IN (SELECT jsonb_array_elements_text(o.ended))
              WHERE o.effect_id = a.effect_id AND o.ended IS NOT NULL);

-- Claim compaction, first for the effects that keep their key: a `confirmed`
-- or `failed` effect gets one `retired` row, a copy of its newest row stamped
-- just after it, before its declarations leave, so it is never an orphan. It
-- keeps the ended effects its admission recorded. Its earlier rows move.
INSERT INTO outbox (workflow, effect_id, action, key, args, state, error, result, compensates, owner, at,
                    code_version, retired, ended)
SELECT s.workflow, s.effect_id, s.action, s.key, s.args, s.state, s.error, s.result, s.compensates, s.owner,
       (a.upto::text::bigint + 1)::text::mz_timestamp, s.code_version, true, e.ended
FROM effect_state s
JOIN archiving_effects a ON a.effect_id = s.effect_id
LEFT JOIN (SELECT DISTINCT ON (effect_id) effect_id, ended FROM outbox
           WHERE ended IS NOT NULL ORDER BY effect_id, at) e ON e.effect_id = s.effect_id
WHERE a.state IN ('confirmed', 'failed');

INSERT INTO archive_outbox
SELECT o.*, now()
FROM outbox o
JOIN archiving_effects a ON a.effect_id = o.effect_id
WHERE a.state IN ('confirmed', 'failed') AND o.at <= a.upto;

DELETE FROM outbox o
WHERE EXISTS (SELECT FROM archiving_effects a
              WHERE a.effect_id = o.effect_id AND a.state IN ('confirmed', 'failed') AND o.at <= a.upto);

-- The archived cases' intents, then their runs.
INSERT INTO archive_intents
SELECT i.*, now()
FROM intents i
WHERE i.run_id IN (SELECT r.run_id FROM runs r
                   JOIN archiving_cases a ON a.workflow = r.workflow AND a.case_id = r.case_id);

DELETE FROM intents
WHERE run_id IN (SELECT r.run_id FROM runs r
                 JOIN archiving_cases a ON a.workflow = r.workflow AND a.case_id = r.case_id);

INSERT INTO archive_runs
SELECT r.*, now()
FROM runs r
JOIN archiving_cases a ON a.workflow = r.workflow AND a.case_id = r.case_id;

DELETE FROM accepted
WHERE run_id IN (SELECT r.run_id FROM runs r
                 JOIN archiving_cases a ON a.workflow = r.workflow AND a.case_id = r.case_id);

DELETE FROM runs WHERE (workflow, case_id) IN (SELECT workflow, case_id FROM archiving_cases);

-- What the archived cases declared, which the undo order and the undo wait
-- read while the case lives.
DELETE FROM declared WHERE (workflow, case_id) IN (SELECT workflow, case_id FROM archiving_cases);

-- Their `start` facts go before their case seals, so a case never exists
-- without its seal and runs again.
DELETE FROM facts WHERE kind = 'start' AND (workflow, case_id) IN (
    SELECT workflow, case_id FROM archiving_cases WHERE NOT named);

INSERT INTO archive_seals
SELECT s.*, now()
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
SELECT o.*, now()
FROM outbox o
JOIN archiving_effects a ON a.effect_id = o.effect_id
WHERE a.state IN ('compensated', 'released') AND o.at <= a.upto;

DELETE FROM outbox o
WHERE EXISTS (SELECT FROM archiving_effects a
              WHERE a.effect_id = o.effect_id AND a.state IN ('compensated', 'released') AND o.at <= a.upto);

DROP TABLE archiving_effects;
DROP TABLE archiving_cases;

-- Deployed sets other than the current one, and manifests in no current set
-- that no kept run or request names, past the retention period.
DELETE FROM deployed_sets WHERE (hashes, at) IN (
    SELECT hashes, at FROM stale_deployed_sets WHERE at < now() - /*@RETENTION@*/);

DELETE FROM deployed_manifests WHERE (hash, at) IN (
    SELECT hash, at FROM stale_deployed_manifests WHERE at < now() - /*@RETENTION@*/);

-- Objects: the roots of owners no longer kept, then every object no kept root
-- reaches, with its edges. An object a run reports is written with the run that
-- roots it, so it is reachable from the moment it is visible.
DELETE FROM run_folds WHERE run_id NOT IN (SELECT owner FROM kept_object_owners);
DELETE FROM object_roots WHERE owner NOT IN (SELECT owner FROM kept_object_owners);

DELETE FROM object_edges WHERE parent IN (SELECT oid FROM stale_objects);

DELETE FROM objects WHERE oid IN (SELECT oid FROM stale_objects);
