-- What a run sees and whether it still holds: the world as keys, effect claims,
-- every key's current value, and the runs whose reads no longer match it
-- (rollback).

-- User relations and engine inputs as `row:`, `input:` and `events:` keys. The
-- generated arms read one column of one relation each, and a SQL NULL column is
-- present as JSON null.
CREATE VIEW world AS
/*@WORLD_ARMS@*/
          SELECT 'input:' || ESC(workflow) || '/' || ESC(case_id) AS key, input AS val
          FROM cases
          WHERE input IS NOT NULL
UNION ALL SELECT 'events:' || ESC(workflow) || '/' || ESC(case_id) || '/' || ESC(name),
                 jsonb_agg(payload ORDER BY at)
          FROM events
          GROUP BY workflow, case_id, name;

-- (action, key) pairs held by an effect whose reservation was not released.
-- Only one effect can hold a key, and it keeps it, except as below.
CREATE VIEW claims AS
SELECT DISTINCT action, key
FROM effect_state s
WHERE state <> 'released'
  -- A failed effect gives up its key once a live effect deliberately supersedes it.
  AND NOT (state = 'failed' AND EXISTS (
      SELECT FROM live_intents i WHERE i.kind = 'effect' AND i.val ->> 'supersedes' = s.effect_id));

-- An emitted version that never got its key, because another version holds
-- it, is superseded. A released effect has no status: it never ran.
CREATE VIEW effect_status AS
SELECT effect_id, state
FROM effect_state
WHERE state <> 'released'
UNION ALL
SELECT DISTINCT i.ref, 'superseded'
FROM live_intents i
WHERE i.kind = 'effect'
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref AND s.state <> 'released')
  AND EXISTS (SELECT FROM claims c WHERE c.action = i.val ->> 'action' AND c.key = i.val ->> 'key');

-- Each approver's latest answer per request. The fingerprint covers the material
-- fields, so an answer binds to exactly what the reviewer approved, and a request
-- whose material changes is a new request with no answer.
CREATE VIEW valid_responses AS
SELECT DISTINCT ON (fingerprint, approver) *
FROM approval_responses
ORDER BY fingerprint, approver, at DESC;

-- The code version each case of a workflow with a rollout row runs. A draining
-- rollout keeps a case on the version of its newest run. Otherwise canary_percent
-- of cases, chosen by a hash of the case ID, run the canary.
CREATE VIEW assigned_version AS
SELECT c.workflow, c.case_id,
       CASE WHEN r.drain AND l.code_version IS NOT NULL THEN l.code_version
            WHEN r.canary IS NOT NULL AND crc32(c.case_id) % 100 < r.canary_percent THEN r.canary
            ELSE r.live
       END AS version
FROM cases c
JOIN (SELECT DISTINCT ON (workflow) * FROM rollout ORDER BY workflow, at DESC) r USING (workflow)
LEFT JOIN (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, code_version
           FROM latest
           ORDER BY workflow, case_id, at DESC) l USING (workflow, case_id);

-- Every key's committed value, except race: keys. `since` is when the value
-- appeared, and is NULL for values with no such time. Only a value with a `since`
-- before the deadline can win a race in `current`. The after: and before: arms are
-- temporal filters on the read's fire_at.
CREATE VIEW current_base AS
          SELECT w.key, w.val, NULL::mz_timestamp AS since
          FROM world w
UNION ALL SELECT 'result:' || fingerprint, jsonb_build_object('result', result, 'error', error), at
          FROM latest_results
UNION ALL SELECT 'result:' || r.fingerprint,
                 jsonb_build_object('result', jsonb_build_object('outcome', r.outcome, 'note', r.note,
                                                                 'approver', r.approver, 'edited', r.edited),
                                    'error', NULL),
                 r.at
          FROM (SELECT DISTINCT ON (fingerprint) * FROM valid_responses ORDER BY fingerprint, at DESC) r
UNION ALL SELECT DISTINCT i.key, jsonb_build_object('fired_at', i.fire_at), i.fire_at
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'after:%' AND mz_now() >= i.fire_at
UNION ALL SELECT DISTINCT i.key, to_jsonb(true), NULL::mz_timestamp
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'before:%' AND mz_now() < i.fire_at
UNION ALL SELECT 'outcome:' || s.effect_id, to_jsonb(s.state), es.at
          FROM effect_status s
          LEFT JOIN effect_state es USING (effect_id)
          WHERE s.state IN ('confirmed', 'failed', 'unknown', 'superseded')
-- A step's output: its latest done run, so a re-run that suspends does not make
-- downstream steps flicker. A step that returned None is present as JSON null.
UNION ALL SELECT 'output:' || ESC(d.workflow) || '/' || ESC(d.case_id) || '/' || ESC(d.step),
                 coalesce(d.output, 'null'::jsonb), d.at
          FROM (SELECT DISTINCT ON (workflow, case_id, step) *
                FROM runs
                WHERE status = 'done'
                ORDER BY workflow, case_id, step, version DESC) d
          JOIN cases USING (workflow, case_id)
-- A child's result: the output of the run that finished it.
UNION ALL SELECT 'result:case:' || ESC(f.workflow) || '/' || ESC(f.case_id), coalesce(f.output, 'null'::jsonb), f.at
          FROM (SELECT DISTINCT ON (workflow, case_id) * FROM latest WHERE finished
                ORDER BY workflow, case_id, at DESC) f
UNION ALL SELECT 'orphans:' || ESC(o.workflow) || '/' || ESC(i.case_id),
                 jsonb_agg(jsonb_build_object('effect_id', o.effect_id, 'action', o.action,
                                              'args', o.args, 'state', o.state)),
                 NULL::mz_timestamp
          FROM effect_state o
          JOIN (SELECT DISTINCT ref, case_id, workflow
                FROM intents
                JOIN runs USING (run_id)
                WHERE kind = 'effect') i
            ON i.ref = o.effect_id AND i.workflow = o.workflow
          WHERE o.state IN ('admitted', 'attempting', 'executed', 'confirmed')
            AND NOT EXISTS (SELECT FROM live_intents l WHERE l.kind = 'effect' AND l.ref = o.effect_id)
          GROUP BY o.workflow, i.case_id
UNION ALL SELECT 'version:' || ESC(workflow) || '/' || ESC(case_id), to_jsonb(version), NULL::mz_timestamp
          FROM assigned_version;

-- current_base plus race: keys. A race takes the raced key's value if it appeared
-- before fire_at, else {"timed_out": true} once mz_now() reaches fire_at. A late
-- answer therefore never replaces a timeout.
CREATE VIEW current AS
SELECT key, val
FROM current_base
UNION ALL
SELECT DISTINCT i.key, c.val
FROM live_intents i
JOIN current_base c ON c.key = i.ref
WHERE i.kind = 'read' AND i.key LIKE 'race:%' AND c.since < i.fire_at
UNION ALL
SELECT DISTINCT i.key, '{"timed_out": true}'::jsonb
FROM live_intents i
WHERE i.kind = 'read' AND i.key LIKE 'race:%' AND mz_now() >= i.fire_at
  AND NOT EXISTS (SELECT FROM current_base c WHERE c.key = i.ref AND c.since < i.fire_at);

CREATE INDEX current_key ON current (key);

-- Runs whose reads no longer hold: a read whose value differs from `current`.
CREATE VIEW rollback AS
SELECT DISTINCT rd.run_id
FROM live_intents rd
LEFT JOIN current cur ON cur.key = rd.key
WHERE rd.kind = 'read' AND cur.val IS DISTINCT FROM rd.val;

CREATE DEFAULT INDEX ON rollback;

CREATE VIEW valid_intents AS
SELECT i.*
FROM live_intents i
WHERE NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = i.run_id);

CREATE VIEW waiting_on_ancestor AS
SELECT DISTINCT a.workflow, a.case_id
FROM ancestors a
JOIN latest l ON l.workflow = a.anc_workflow AND l.case_id = a.anc_case
JOIN rollback r ON r.run_id = l.run_id;
