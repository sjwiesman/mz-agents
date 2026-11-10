-- What a run sees and whether it still holds: the world as keys, effect claims,
-- every key's current value, and the runs whose reads no longer match it
-- (rollback).

-- User relations and case inputs as `row:` and `input:` keys. The generated
-- arms read one column of one relation each, and a SQL NULL column is present
-- as JSON null. Every live case has an `input:` key, JSON null when it was
-- given no input, so an absent key means the case does not exist yet.
CREATE VIEW world AS
/*@WORLD_ARMS@*/
          SELECT 'input:' || ESC(workflow) || '/' || ESC(case_id) AS key, coalesce(input, 'null'::jsonb) AS val
          FROM cases;

-- (action, key) pairs held by an effect whose reservation was not released and
-- that was not compensated. Only one effect can hold a key, and it keeps it until
-- an effect that compensates it confirms.
CREATE VIEW claims AS
SELECT DISTINCT action, key
FROM effect_state s
WHERE state NOT IN ('released', 'compensated');

-- Effects being compensated: a live run declares an effect that compensates
-- them, which has not failed, or one is in flight.
CREATE VIEW compensating AS
SELECT DISTINCT i.val ->> 'compensates' AS effect_id
FROM live_intents i
WHERE i.kind = 'effect' AND i.val ->> 'compensates' IS NOT NULL
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref AND s.state IN ('failed', 'unknown'))
UNION
SELECT compensates
FROM effect_state
WHERE compensates IS NOT NULL AND state IN ('admitted', 'attempting');

-- An emitted version that never got its key, because another version holds
-- it, is superseded, unless the holder is being compensated: then it waits for
-- the key. A released effect has no status: it never ran.
CREATE VIEW effect_status AS
SELECT effect_id, state
FROM effect_state
WHERE state <> 'released'
UNION ALL
SELECT DISTINCT i.ref, 'superseded'
FROM live_intents i
WHERE i.kind = 'effect'
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref AND s.state <> 'released')
  AND EXISTS (SELECT FROM claims c WHERE c.action = i.val ->> 'action' AND c.key = i.val ->> 'key')
  AND NOT EXISTS (SELECT FROM effect_state h
                  JOIN compensating x ON x.effect_id = h.effect_id
                  WHERE h.action = i.val ->> 'action' AND h.key = i.val ->> 'key'
                    AND h.state NOT IN ('released', 'compensated'));

-- Each approver's latest answer per request. The fingerprint covers the material
-- fields, so an answer binds to exactly what the reviewer approved, and a request
-- whose material changes is a new request with no answer.
CREATE VIEW valid_responses AS
SELECT DISTINCT ON (fingerprint, approver) *
FROM approval_responses
ORDER BY fingerprint, approver, at DESC;

-- The newest rollout row of each workflow.
CREATE VIEW rollouts AS
SELECT DISTINCT ON (workflow) *
FROM rollout
ORDER BY workflow, at DESC;

-- The code version each case runs, for cases whose workflow has a rollout row
-- or belongs to one that does. A root case (a case of a workflow that is not
-- derived) of a draining rollout keeps the version of its newest run.
-- Otherwise canary_percent of root cases, chosen by a hash of the case ID, run
-- the canary, and the rest run live. A step or iteration case runs the version
-- of the nearest root case it derives from, so a case and its steps never
-- split across versions. A `revisit:<wf>` case runs the live version of <wf>,
-- and an `undo:<action>` or `hold:<action>` case the live version of the
-- workflow whose case declared the effect (the first by name when several
-- did). Canary and drain do not apply to them.
CREATE VIEW assigned_version AS
WITH root_version AS (
    SELECT c.workflow, c.case_id,
           CASE WHEN r.drain AND l.code_version IS NOT NULL THEN l.code_version
                WHEN r.canary IS NOT NULL AND crc32(c.case_id) % 100 < r.canary_percent THEN r.canary
                ELSE r.live
           END AS version
    FROM cases c
    JOIN rollouts r ON r.workflow = c.workflow
    LEFT JOIN (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, code_version
               FROM latest
               ORDER BY workflow, case_id, at DESC) l ON l.workflow = c.workflow AND l.case_id = c.case_id
    WHERE NOT EXISTS (SELECT FROM derived_workflows d WHERE d.workflow = c.workflow)
)
SELECT workflow, case_id, version FROM root_version
UNION ALL
SELECT workflow, case_id, version
FROM (SELECT DISTINCT ON (a.workflow, a.case_id) a.workflow, a.case_id, rv.version
      FROM ancestors a
      JOIN derived_workflows d ON d.workflow = a.workflow AND d.parent = a.anc_workflow
      JOIN root_version rv ON rv.workflow = a.anc_workflow AND rv.case_id = a.anc_case
      WHERE substr(a.case_id, 1, length(a.anc_case) + 1) = a.anc_case || '/'
      ORDER BY a.workflow, a.case_id, a.depth) x
UNION ALL
SELECT c.workflow, c.case_id, r.live
FROM cases c
JOIN revisit_handlers h ON h.handler = c.workflow
JOIN rollouts r ON r.workflow = h.workflow
WHERE NOT EXISTS (SELECT FROM derived_workflows d WHERE d.workflow = h.workflow)
UNION ALL
SELECT workflow, case_id, version
FROM (SELECT DISTINCT ON (c.workflow, c.case_id) c.workflow, c.case_id, r.live AS version
      FROM cases c
      JOIN effect_declarers e ON e.effect_id = c.case_id
      JOIN rollouts r ON r.workflow = e.root
      WHERE c.workflow LIKE 'undo:%' OR c.workflow LIKE 'hold:%'
      ORDER BY c.workflow, c.case_id, e.root) y;

-- Every key's committed value, except race: keys. `since` is when the value
-- appeared, and is NULL for values with no such time. An `events:` key appeared
-- with its first event, so a race on it is won by the first event alone. Only a value with a `since`
-- before the deadline can win a race in `current`. The after: arm is a temporal
-- filter on the read's fire_at.
CREATE VIEW current_base AS
          SELECT w.key, w.val, NULL::mz_timestamp AS since
          FROM world w
UNION ALL SELECT 'events:' || ESC(workflow) || '/' || ESC(case_id) || '/' || ESC(name),
                 jsonb_agg(payload ORDER BY at), min(at)
          FROM events
          GROUP BY workflow, case_id, name
-- A keyed call's answer also carries its request's digest.
UNION ALL SELECT 'result:' || r.fingerprint,
                 jsonb_build_object('result', r.result, 'error', r.error)
                     || CASE WHEN q.digest IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('digest', q.digest) END,
                 r.at
          FROM latest_results r
          LEFT JOIN (SELECT DISTINCT fingerprint, request ->> 'digest' AS digest FROM requests
                     WHERE kind IN ('model', 'tool') AND request ? 'digest') q USING (fingerprint)
UNION ALL SELECT 'result:' || r.fingerprint,
                 jsonb_build_object('result', jsonb_build_object('outcome', r.outcome, 'note', r.note,
                                                                 'approver', r.approver, 'edited', r.edited),
                                    'error', NULL),
                 r.at
          FROM (SELECT DISTINCT ON (fingerprint) * FROM valid_responses ORDER BY fingerprint, at DESC) r
UNION ALL SELECT DISTINCT i.key, jsonb_build_object('fired_at', i.fire_at), i.fire_at
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'after:%' AND mz_now() >= i.fire_at
UNION ALL SELECT 'outcome:' || s.effect_id,
                 jsonb_build_object('state', s.state, 'result', es.result, 'error', es.error), es.at
          FROM effect_status s
          LEFT JOIN effect_state es USING (effect_id)
          WHERE s.state IN ('confirmed', 'failed', 'unknown', 'superseded', 'compensated')
-- A child's result: `done` with the output and input its seal holds,
-- `voided` for a step seal an automatic undo voided, or `failed` with the
-- error of a latest run that failed and the case's input.
UNION ALL SELECT 'result:case:' || ESC(f.workflow) || '/' || ESC(f.case_id),
                 jsonb_build_object('status', CASE WHEN v.case_id IS NULL THEN 'done' ELSE 'voided' END,
                                    'output', f.output, 'error', NULL, 'input', f.input), f.at
          FROM finished f
          LEFT JOIN voided v ON v.workflow = f.workflow AND v.case_id = f.case_id
UNION ALL SELECT 'result:case:' || ESC(x.workflow) || '/' || ESC(x.case_id),
                 jsonb_build_object('status', 'failed', 'output', NULL, 'error', x.error, 'input', c.input), x.at
          FROM (SELECT DISTINCT ON (workflow, case_id) * FROM latest WHERE status = 'failed'
                ORDER BY workflow, case_id, at DESC) x
          JOIN cases c ON c.workflow = x.workflow AND c.case_id = x.case_id
          WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = x.workflow AND f.case_id = x.case_id)
UNION ALL SELECT 'version:' || ESC(workflow) || '/' || ESC(case_id), to_jsonb(version), NULL::mz_timestamp
          FROM assigned_version
-- What `ctx.undo()` may undo for a case: the confirmed effects whose action
-- declares an undo, that the case or a step or iteration child it still reaches
-- owns, newest confirmed first. Compensating effects are never listed.
UNION ALL SELECT 'undoable:' || ESC(x.workflow) || '/' || ESC(x.case_id),
                 jsonb_agg(jsonb_build_object('effect_id', s.effect_id, 'action', s.action, 'args', s.args,
                                              'result', s.result) ORDER BY s.at DESC, s.effect_id),
                 NULL::mz_timestamp
          FROM (SELECT DISTINCT workflow, case_id, ref FROM owned WHERE kind = 'effect'
                UNION
                SELECT DISTINCT a.anc_workflow, a.anc_case, o.ref
                FROM ancestors a
                JOIN derived_workflows d ON d.workflow = a.workflow AND d.parent = a.anc_workflow
                JOIN owned o ON o.workflow = a.workflow AND o.case_id = a.case_id
                WHERE o.kind = 'effect'
                  AND substr(a.case_id, 1, length(a.anc_case) + 1) = a.anc_case || '/') x
          JOIN effect_state s ON s.effect_id = x.ref
          JOIN undo_actions u ON u.action = s.action
          WHERE s.state = 'confirmed' AND s.compensates IS NULL
          GROUP BY x.workflow, x.case_id;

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

-- Cells (case, step) downstream of a step of their case that is being
-- re-decided: its latest run is not done, or is rolled back. They wait for it
-- and are not due.
CREATE VIEW blocked_steps AS
SELECT DISTINCT l.workflow, l.case_id, sa.step
FROM latest l
JOIN step_ancestors sa ON sa.workflow = l.workflow AND sa.anc_step = l.step
WHERE l.status <> 'done' OR EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id);

-- Cells (case, step) whose producer is not settled. They may run, but may not
-- commit: their effects are not admitted, their approvals leave the queue and
-- their case does not seal. A cell is unsettled when it is in `blocked_steps`,
-- or when its case is a child no settled owner declares. A child is settled by
-- a declaration that is not held, of a run that is not rolled back, in a cell
-- of a settled case that is not blocked. Root cases and case-sealed cases are
-- settled. A step-sealed child is settled like any other child.
CREATE VIEW unsettled AS
WITH MUTUALLY RECURSIVE
    settled (workflow text, case_id text) AS (
        SELECT workflow, case_id FROM cases WHERE parent_case IS NULL
        UNION
        SELECT workflow, case_id FROM finished WHERE scope = ''
        UNION
        SELECT o.val ->> 'workflow', o.val ->> 'case_id'
        FROM owned o
        JOIN settled s ON s.workflow = o.workflow AND s.case_id = o.case_id
        WHERE o.kind = 'child' AND NOT o.held
          AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = o.run_id)
          AND NOT EXISTS (SELECT FROM blocked_steps b
                          WHERE b.workflow = o.workflow AND b.case_id = o.case_id AND b.step = o.step)
    )
SELECT workflow, case_id, step FROM blocked_steps
UNION
SELECT c.workflow, c.case_id, s.step
FROM cases c
JOIN steps s ON s.workflow = c.workflow
WHERE NOT EXISTS (SELECT FROM settled x WHERE x.workflow = c.workflow AND x.case_id = c.case_id);

CREATE DEFAULT INDEX ON unsettled;
