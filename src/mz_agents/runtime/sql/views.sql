-- mz-agents engine: decision logic.
--
-- A template. `mz_agents.runtime.schema` fills the generated-section markers from the
-- manifests and expands the ESC macro into the key-component escaping expression,
-- which percent-encodes `%`, `/` and `|`. The macro's argument must not contain
-- parentheses.
-- Deploy drops and recreates every view here, so this file holds no state.

-- (workflow, step, after): one row per declared step; after is NULL for the root.
CREATE VIEW steps AS
/*@STEPS@*/;

-- (workflow, step, anc_step, depth): every step with each of its upstream steps.
CREATE VIEW step_ancestors AS
/*@STEP_ANCESTORS@*/;

-- Actions with checks (generated): (action, kind), kind confirm or hold.
CREATE VIEW checked_actions AS
/*@CHECKED_ACTIONS@*/;

-- Steps with a revisit handler, and actions with an on_effect_failed handler, per
-- workflow (generated).
CREATE VIEW revisit_handlers AS
/*@REVISIT_HANDLERS@*/;

CREATE VIEW failure_handlers AS
/*@FAILURE_HANDLERS@*/;

-- Budgets per action (generated): (action, rate_count, rate_ms, value_limit, value_ms).
CREATE VIEW budgets AS
/*@BUDGETS@*/;

-- The newest outbox row per effect. Rows written in the same millisecond are
-- ordered by how far along the lifecycle their state is.
CREATE VIEW effect_state AS
SELECT DISTINCT ON (effect_id) *
FROM outbox
ORDER BY effect_id, at DESC,
         CASE state WHEN 'admitted' THEN 0 WHEN 'released' THEN 1 WHEN 'attempting' THEN 2 WHEN 'executed' THEN 3
                    ELSE 4 END DESC;

-- A case exists while some relation says it does: a row of a declared case
-- relation (generated arms), a row of `started`, or a `child` intent of a
-- latest done-or-pending run of some step of a live case. Check and handler
-- workflows get their cases from effects. `latest_run` is recursive with `found`
-- because a child exists only while its parent does. When several sources name one
-- case, the root (no parent) wins, then the smallest parent and input.
CREATE VIEW cases AS
WITH MUTUALLY RECURSIVE
    found (workflow text, case_id text, input jsonb, parent_workflow text, parent_case text) AS (
/*@CASE_ARMS@*/
/*@CHECK_ARMS@*/
        -- revisit:<wf>:<step>: a case whose step's latest done run stopped declaring
        -- effects that were already admitted (or whose case is gone). A pending run
        -- is still deciding, so it does not count as having stopped.
        SELECT 'revisit:' || o.workflow || ':' || o.step, o.case_id,
               jsonb_build_object('effects', jsonb_agg(
                   jsonb_build_object('effect_id', o.effect_id, 'action', o.action, 'args', o.args,
                                      'state', o.state) ORDER BY o.effect_id)),
               NULL::text, NULL::text
        FROM (SELECT DISTINCT r.workflow, r.case_id, r.step, s.effect_id, s.action, s.args, s.state
              FROM effect_state s
              JOIN intents i ON i.kind = 'effect' AND i.ref = s.effect_id
              JOIN runs r ON r.run_id = i.run_id
              JOIN revisit_handlers h ON h.workflow = r.workflow AND h.step = r.step
              WHERE s.state IN ('admitted', 'attempting', 'executed', 'confirmed')
                AND NOT EXISTS (SELECT FROM latest_run l
                                WHERE l.workflow = r.workflow AND l.case_id = r.case_id AND l.step = r.step
                                  AND (l.status <> 'done' OR EXISTS (
                                      SELECT FROM intents j
                                      WHERE j.run_id = l.run_id AND j.kind = 'effect' AND j.ref = s.effect_id)))) o
        GROUP BY o.workflow, o.case_id, o.step
        UNION
        -- failed:<wf>:<action>: one case per failed effect of an action with a handler.
        SELECT 'failed:' || s.workflow || ':' || s.action, s.effect_id,
               jsonb_build_object('effect_id', s.effect_id, 'action', s.action, 'args', s.args, 'error', s.error,
                                  'issue', coalesce(iss.issue, 0)),
               NULL::text, NULL::text
        FROM effect_state s
        JOIN failure_handlers h ON h.workflow = s.workflow AND h.action = s.action
        LEFT JOIN (SELECT ref, max((val ->> 'issue')::int) AS issue
                   FROM intents WHERE kind = 'effect' GROUP BY ref) iss ON iss.ref = s.effect_id
        WHERE s.state = 'failed'
        UNION
        SELECT workflow, case_id, input, NULL, NULL
        FROM started
        UNION
        SELECT DISTINCT i.val ->> 'workflow', i.val ->> 'case_id', i.val -> 'input', l.workflow, l.case_id
        FROM intents i
        JOIN latest_run l USING (run_id)
        WHERE i.kind = 'child'
    ),
    latest_run (run_id text, workflow text, case_id text, step text, status text) AS (
        SELECT DISTINCT ON (r.workflow, r.case_id, r.step) r.run_id, r.workflow, r.case_id, r.step, r.status
        FROM runs r
        JOIN found c USING (workflow, case_id)
        WHERE r.status IN ('done', 'pending')
        ORDER BY r.workflow, r.case_id, r.step, r.version DESC
    )
SELECT DISTINCT ON (workflow, case_id) workflow, case_id, input, parent_workflow, parent_case
FROM found
ORDER BY workflow, case_id, parent_workflow NULLS FIRST, parent_case, input;

CREATE DEFAULT INDEX ON cases;

CREATE VIEW ancestors AS
WITH MUTUALLY RECURSIVE
    anc (workflow text, case_id text, anc_workflow text, anc_case text, depth int) AS (
        SELECT workflow, case_id, parent_workflow, parent_case, 1
        FROM cases
        WHERE parent_case IS NOT NULL
        UNION
        SELECT a.workflow, a.case_id, c.parent_workflow, c.parent_case, a.depth + 1
        FROM anc a
        JOIN cases c ON c.workflow = a.anc_workflow AND c.case_id = a.anc_case
        WHERE c.parent_case IS NOT NULL
    )
SELECT * FROM anc;

-- The newest run of each (case, step) of a live case, whatever its status.
CREATE VIEW latest AS
SELECT r.*
FROM (
    SELECT DISTINCT ON (workflow, case_id, step) *
    FROM runs
    ORDER BY workflow, case_id, step, version DESC
) r
JOIN cases c USING (workflow, case_id);

-- A case is finished when any step's latest run called ctx.finish().
CREATE VIEW finished AS
SELECT DISTINCT workflow, case_id FROM latest WHERE finished;

-- Intents of latest runs. Reads count until the case finishes, failed runs
-- included. Writes, effects and children count for done and pending runs.
CREATE VIEW live_intents AS
SELECT i.*, l.workflow, l.case_id, l.step, l.version
FROM intents i
JOIN latest l USING (run_id)
WHERE (i.kind = 'read'
       AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id))
   OR (i.kind <> 'read' AND l.status IN ('done', 'pending'));

CREATE VIEW latest_results AS
SELECT DISTINCT ON (fingerprint) *
FROM results
ORDER BY fingerprint, at DESC;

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

-- Predictions standing in for the world while the effect has not failed, the
-- world still shows the snapshot, and the observe window is open. The window is a
-- temporal filter, so a prediction retracts on its own when it closes.
CREATE VIEW overlay AS
SELECT DISTINCT ON (aw.key) aw.key, aw.val, aw.admitted_at
FROM admitted_writes aw
JOIN effect_state s USING (effect_id)
LEFT JOIN world w ON w.key = aw.key
WHERE s.state IN ('admitted', 'attempting', 'executed', 'confirmed', 'unknown')
  AND w.val IS NOT DISTINCT FROM aw.snapshot
  AND mz_now() < aw.observe_until
ORDER BY aw.key, aw.admitted_at DESC;

-- Confirmed effects whose prediction the world still does not show once the
-- observe window has closed.
CREATE VIEW unobserved AS
SELECT aw.effect_id, aw.key, aw.val AS predicted, w.val AS actual
FROM admitted_writes aw
JOIN effect_state s USING (effect_id)
LEFT JOIN world w ON w.key = aw.key
WHERE s.state = 'confirmed'
  AND mz_now() >= aw.observe_until
  AND w.val IS DISTINCT FROM aw.val;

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
          WHERE NOT EXISTS (SELECT FROM overlay o WHERE o.key = w.key)
UNION ALL SELECT o.key, o.val, o.admitted_at
          FROM overlay o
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

-- Predicted writes of a run's own admitted effects. A read of such a key does not
-- roll the run back while `current` shows the prediction.
CREATE VIEW own_admitted AS
SELECT i.run_id, i.key, i.val
FROM live_intents i
JOIN effect_state s ON s.effect_id = i.ref
WHERE i.kind = 'write' AND s.state IN ('admitted', 'attempting', 'executed', 'confirmed', 'unknown');

-- Runs whose reads no longer hold. A read compares against the nearest ancestor's
-- uncommitted write of the key if there is one, else `current`. Rolling back a run
-- withdraws its writes, which can roll back its descendants, hence the recursion.
CREATE VIEW rollback AS
WITH MUTUALLY RECURSIVE
    uncommitted (run_id text, workflow text, case_id text, key text, val jsonb) AS (
        SELECT i.run_id, i.workflow, i.case_id, i.key, i.val
        FROM live_intents i
        WHERE i.kind = 'write'
          AND NOT EXISTS (SELECT FROM rolled_back r WHERE r.run_id = i.run_id)
          AND NOT EXISTS (SELECT FROM admitted_writes a WHERE a.effect_id = i.ref)
    ),
    prior (run_id text, key text, val jsonb) AS (
        SELECT DISTINCT ON (rd.run_id, rd.key) rd.run_id, rd.key, t.val
        FROM live_intents rd
        JOIN ancestors a ON a.workflow = rd.workflow AND a.case_id = rd.case_id
        JOIN uncommitted t ON t.key = rd.key AND t.workflow = a.anc_workflow AND t.case_id = a.anc_case
        WHERE rd.kind = 'read'
        OPTIONS (DISTINCT ON INPUT GROUP SIZE = 16)
        ORDER BY rd.run_id, rd.key, a.depth
    ),
    rolled_back (run_id text) AS (
        SELECT DISTINCT rd.run_id
        FROM live_intents rd
        LEFT JOIN prior p ON p.run_id = rd.run_id AND p.key = rd.key
        LEFT JOIN current cur ON cur.key = rd.key
        LEFT JOIN own_admitted own ON own.run_id = rd.run_id AND own.key = rd.key
        WHERE rd.kind = 'read'
          AND (CASE WHEN p.run_id IS NOT NULL THEN p.val ELSE cur.val END) IS DISTINCT FROM rd.val
          AND (own.key IS NULL OR cur.val IS DISTINCT FROM own.val)
    )
SELECT run_id FROM rolled_back;

CREATE DEFAULT INDEX ON rollback;

CREATE VIEW valid_intents AS
SELECT i.*
FROM live_intents i
WHERE NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = i.run_id);

-- Predicted writes of valid runs whose effects are not yet admitted.
CREATE VIEW tentative AS
SELECT i.run_id, i.workflow, i.case_id, i.key, i.val, i.ref AS effect
FROM valid_intents i
WHERE i.kind = 'write'
  AND NOT EXISTS (SELECT FROM admitted_writes a WHERE a.effect_id = i.ref);

-- What a case sees of its ancestors' tentative writes: the nearest ancestor wins.
CREATE VIEW visible AS
SELECT DISTINCT ON (a.workflow, a.case_id, t.key) a.workflow, a.case_id, t.key, t.val
FROM ancestors a
JOIN tentative t ON t.workflow = a.anc_workflow AND t.case_id = a.anc_case
ORDER BY a.workflow, a.case_id, t.key, a.depth;

CREATE INDEX visible_key ON visible (key);

-- Runs that read an ancestor's tentative write, with the effect behind it. Their
-- effects and approvals wait until that effect is admitted.
CREATE VIEW depends AS
SELECT DISTINCT rd.run_id, t.effect AS on_effect
FROM valid_intents rd
JOIN ancestors a ON a.workflow = rd.workflow AND a.case_id = rd.case_id
JOIN tentative t ON t.key = rd.key AND t.workflow = a.anc_workflow AND t.case_id = a.anc_case
WHERE rd.kind = 'read';

CREATE VIEW waiting_on_ancestor AS
SELECT DISTINCT a.workflow, a.case_id
FROM ancestors a
JOIN latest l ON l.workflow = a.anc_workflow AND l.case_id = a.anc_case
JOIN rollback r ON r.run_id = l.run_id;

-- Steps whose upstream step is being re-decided: its latest run is pending,
-- failed or rolled back. They are not due, their effects are held at the gate
-- and their approvals leave the queue, until the upstream step is done again.
CREATE VIEW step_blocked AS
SELECT DISTINCT l.workflow, l.case_id, sa.step
FROM latest l
JOIN step_ancestors sa ON sa.workflow = l.workflow AND sa.anc_step = l.step
WHERE l.status <> 'done' OR EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id);

-- Effects whose hold_while check returned false on current data. Fails closed:
-- an effect whose check has not run, failed, or is being re-evaluated is held.
CREATE VIEW hold_clear AS
SELECT l.case_id AS effect_id
FROM latest l
WHERE l.workflow LIKE 'hold:%' AND l.status = 'done' AND l.output = 'false'::jsonb
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id);

-- Executed effects whose confirmed check returned true on current data. The
-- runtime SUBSCRIBEs and records each as confirmed.
CREATE VIEW proven AS
SELECT s.effect_id, s.action, s.key, s.args::text AS args, s.workflow
FROM effect_state s
JOIN latest l ON l.workflow = 'confirm:' || s.action AND l.case_id = s.effect_id
WHERE s.state = 'executed' AND l.status = 'done' AND l.output = 'true'::jsonb
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id);

CREATE DEFAULT INDEX ON proven;

-- One row per (case, step) that needs a run, with one reason.
CREATE VIEW due AS
SELECT d.*
FROM (
    SELECT DISTINCT ON (workflow, case_id, step) workflow, case_id, step, reason
    FROM (
        -- A case's root step, when it has never run.
        SELECT c.workflow, c.case_id, s.step, 'new case' AS reason
        FROM cases c
        JOIN steps s ON s.workflow = c.workflow AND s.after IS NULL
        WHERE NOT EXISTS (SELECT FROM runs r
                          WHERE r.workflow = c.workflow AND r.case_id = c.case_id AND r.step = s.step)
        UNION ALL
        -- A later step, once its upstream step has an output and it has never run.
        SELECT o.workflow, o.case_id, s.step, 'after ' || s.after
        FROM (SELECT DISTINCT workflow, case_id, step FROM runs WHERE status = 'done') o
        JOIN cases USING (workflow, case_id)
        JOIN steps s ON s.workflow = o.workflow AND s.after = o.step
        WHERE NOT EXISTS (SELECT FROM runs r
                          WHERE r.workflow = o.workflow AND r.case_id = o.case_id AND r.step = s.step)
        UNION ALL
        -- A step whose latest run was rolled back, naming a read that changed.
        SELECT l.workflow, l.case_id, l.step, 'read ' || rd.key
        FROM rollback rb
        JOIN latest l USING (run_id)
        JOIN intents rd ON rd.run_id = rb.run_id AND rd.kind = 'read'
        LEFT JOIN current cur ON cur.key = rd.key
        LEFT JOIN visible v ON v.workflow = l.workflow AND v.case_id = l.case_id AND v.key = rd.key
        LEFT JOIN own_admitted own ON own.run_id = rd.run_id AND own.key = rd.key
        WHERE (CASE WHEN v.key IS NOT NULL THEN v.val ELSE cur.val END) IS DISTINCT FROM rd.val
          AND (own.key IS NULL OR cur.val IS DISTINCT FROM own.val)
    ) arms
    ORDER BY workflow, case_id, step, reason
) d
WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = d.workflow AND f.case_id = d.case_id)
  AND NOT EXISTS (SELECT FROM waiting_on_ancestor w WHERE w.workflow = d.workflow AND w.case_id = d.case_id)
  AND NOT EXISTS (SELECT FROM step_blocked b
                  WHERE b.workflow = d.workflow AND b.case_id = d.case_id AND b.step = d.step);

CREATE DEFAULT INDEX ON due;

-- due, minus (case, step)s held by a live lease. The runtime subscribes to `due`
-- directly and writes no leases.
CREATE VIEW claimable AS
SELECT d.*
FROM due d
WHERE NOT EXISTS (SELECT FROM leases l
                  WHERE l.workflow = d.workflow AND l.case_id = d.case_id AND l.step = d.step
                    AND mz_now() < l.until);

CREATE DEFAULT INDEX ON claimable;

-- The effect gate. Each distinct (effect_id, action, key, args) wanted by a valid
-- run is a version of its (action, key). Several emitters of one version share it.
CREATE VIEW versions AS
SELECT i.ref AS effect_id,
       i.val ->> 'action' AS action,
       i.val ->> 'key' AS key,
       i.val -> 'args' AS args,
       min(i.ready_at) AS ready_at,
       min(i.workflow) AS workflow,
       count(*) AS emitters,
       max((i.val ->> 'value')::numeric) AS value
FROM valid_intents i
WHERE i.kind = 'effect'
  -- A superseded version is no longer wanted, so it does not conflict with its replacement.
  AND NOT EXISTS (SELECT FROM valid_intents j WHERE j.kind = 'effect' AND j.val ->> 'supersedes' = i.ref)
GROUP BY i.ref, i.val ->> 'action', i.val ->> 'key', i.val -> 'args';

CREATE VIEW wanted AS
SELECT action, key, count(*) AS versions, sum(emitters) AS emitters
FROM versions
GROUP BY action, key;

-- The version that may take its key: the only one, or the one an operator chose.
CREATE VIEW candidates AS
SELECT v.*
FROM versions v
JOIN wanted w USING (action, key)
WHERE (w.versions = 1 AND NOT EXISTS (
          SELECT FROM conflict_resolutions r WHERE r.action = v.action AND r.key = v.key))
   OR EXISTS (SELECT FROM conflict_resolutions r WHERE r.effect_id = v.effect_id);

-- Budget spend: effects admitted and not released, with when they were first
-- admitted and what they spent. Usage windows are temporal filters, so held
-- effects drain on their own as old spend leaves the window.
CREATE VIEW budget_spend AS
SELECT a.effect_id, a.action, a.admitted_at, v.value
FROM (SELECT effect_id, action, min(at) AS admitted_at FROM outbox WHERE state = 'admitted'
      GROUP BY effect_id, action) a
JOIN effect_state s USING (effect_id)
LEFT JOIN (SELECT ref, max((val ->> 'value')::numeric) AS value FROM intents WHERE kind = 'effect'
           GROUP BY ref) v ON v.ref = a.effect_id
WHERE s.state <> 'released';

CREATE VIEW budget_rate_use AS
SELECT u.action, u.effect_id
FROM budget_spend u
JOIN budgets b USING (action)
WHERE b.rate_count IS NOT NULL
  AND mz_now() < u.admitted_at::timestamptz + b.rate_ms * INTERVAL '1 millisecond';

CREATE VIEW budget_value_use AS
SELECT u.action, u.effect_id, coalesce(u.value, 0) AS value
FROM budget_spend u
JOIN budgets b USING (action)
WHERE b.value_limit IS NOT NULL
  AND mz_now() < u.admitted_at::timestamptz + b.value_ms * INTERVAL '1 millisecond';

-- Candidates whose admission would exceed a budget. Usage excludes the effect
-- itself, so the admission recheck (which sees its own reservation) agrees.
CREATE VIEW over_budget AS
SELECT c.effect_id
FROM candidates c
JOIN budgets b ON b.action = c.action
WHERE (b.rate_count IS NOT NULL
       AND (SELECT count(*) FROM budget_rate_use u
            WHERE u.action = c.action AND u.effect_id <> c.effect_id) >= b.rate_count)
   OR (b.value_limit IS NOT NULL
       AND coalesce((SELECT sum(u.value) FROM budget_value_use u
                     WHERE u.action = c.action AND u.effect_id <> c.effect_id), 0)
           + coalesce(c.value, 0) > b.value_limit);

-- May this effect run now, ignoring whether its key is already claimed? The
-- runtime's admission recheck reads this after writing its reservation, so it must
-- not exclude an effect for its own reservation.
CREATE VIEW admissible AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow
FROM candidates c
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (
      SELECT FROM valid_intents i
      JOIN pauses p
        ON (p.action = c.action OR p.action = '*')
       AND (p.workflow IS NULL OR p.workflow = i.workflow)
      WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (
      SELECT FROM valid_intents i
      JOIN depends d USING (run_id)
      WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (
      SELECT FROM valid_intents i
      JOIN step_blocked b ON b.workflow = i.workflow AND b.case_id = i.case_id AND b.step = i.step
      WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (
      SELECT FROM checked_actions k
      WHERE k.action = c.action AND k.kind = 'hold'
        AND NOT EXISTS (SELECT FROM hold_clear h WHERE h.effect_id = c.effect_id))
  AND NOT EXISTS (SELECT FROM over_budget o WHERE o.effect_id = c.effect_id);

CREATE INDEX admissible_effect_id ON admissible (effect_id);

-- What the runtime may try to admit: admissible, and its key unclaimed.
CREATE VIEW eligible AS
SELECT a.*
FROM admissible a
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = a.action AND k.key = a.key);

CREATE DEFAULT INDEX ON eligible;

-- Unclaimed keys wanted by more than one version, awaiting an operator's choice.
CREATE VIEW conflicts AS
SELECT v.workflow, v.action, v.key, v.effect_id, v.args
FROM versions v
JOIN wanted w USING (action, key)
WHERE w.versions > 1
  AND NOT EXISTS (SELECT FROM conflict_resolutions r WHERE r.action = v.action AND r.key = v.key)
  AND NOT EXISTS (SELECT FROM claims k WHERE k.action = v.action AND k.key = v.key);

-- Every unclaimed wanted key with the first reason it is not admitted.
CREATE VIEW held AS
SELECT w.action, w.key, w.versions, w.emitters,
       CASE WHEN w.versions > 1 AND NOT EXISTS (
                SELECT FROM conflict_resolutions r WHERE r.action = w.action AND r.key = w.key)
                THEN 'conflict'
            WHEN NOT EXISTS (SELECT FROM candidates c WHERE c.action = w.action AND c.key = w.key)
                THEN 'chosen version no longer wanted'
            WHEN EXISTS (SELECT FROM candidates c
                         JOIN valid_intents i ON i.ref = c.effect_id
                         JOIN depends d USING (run_id)
                         WHERE c.action = w.action AND c.key = w.key)
                THEN 'waiting on an ancestor''s write'
            WHEN EXISTS (SELECT FROM candidates c
                         JOIN valid_intents i ON i.ref = c.effect_id AND i.kind = 'effect'
                         JOIN step_blocked b ON b.workflow = i.workflow AND b.case_id = i.case_id AND b.step = i.step
                         WHERE c.action = w.action AND c.key = w.key)
                THEN 'waiting on an upstream step'
            WHEN EXISTS (SELECT FROM candidates c
                         JOIN checked_actions k ON k.action = c.action AND k.kind = 'hold'
                         WHERE c.action = w.action AND c.key = w.key
                           AND NOT EXISTS (SELECT FROM hold_clear h WHERE h.effect_id = c.effect_id))
                THEN 'held by hold_while'
            WHEN EXISTS (SELECT FROM candidates c JOIN over_budget o USING (effect_id)
                         WHERE c.action = w.action AND c.key = w.key)
                THEN 'over budget'
            ELSE 'settling or paused'
       END AS why
FROM wanted w
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = w.action AND k.key = w.key);

-- Effects past the gate that no live run declares anymore.
CREATE VIEW orphans AS
SELECT s.*
FROM effect_state s
WHERE s.state IN ('admitted', 'attempting', 'executed', 'confirmed')
  AND NOT EXISTS (SELECT FROM live_intents i WHERE i.kind = 'effect' AND i.ref = s.effect_id);

-- Effects whose latest outbox row has been admitted or attempting for five minutes.
CREATE VIEW stuck_effects AS
SELECT effect_id, workflow, action, key, state, at
FROM effect_state
WHERE state IN ('admitted', 'attempting')
  AND mz_now() >= at::timestamptz + INTERVAL '5 minutes';

-- Model and tool calls a live run awaits that have no result, or whose result
-- has expired.
CREATE VIEW open_calls AS
SELECT DISTINCT c.workflow, c.fingerprint, c.kind, c.request::text AS request, c.code_version
FROM calls c
WHERE c.kind IN ('model', 'tool')
  AND NOT EXISTS (SELECT FROM results r WHERE r.fingerprint = c.fingerprint)
  AND EXISTS (SELECT FROM live_intents i
              WHERE i.kind = 'read' AND i.key = 'result:' || c.fingerprint)
UNION
SELECT DISTINCT c.workflow, c.fingerprint, c.kind, c.request::text, c.code_version
FROM calls c
JOIN latest_results r USING (fingerprint)
WHERE r.expires_at IS NOT NULL
  AND mz_now() >= r.expires_at
  AND EXISTS (SELECT FROM live_intents i
              WHERE i.kind = 'read' AND i.key = 'result:' || c.fingerprint);

-- The reviewers' queue. A request leaves it the moment its run is rolled back
-- or an upstream step is being re-decided, not when the re-run lands.
CREATE VIEW approvals AS
SELECT l.workflow, l.case_id, l.step,
       a.elem ->> 'name' AS name,
       a.elem ->> 'queue' AS queue,
       a.elem ->> 'fingerprint' AS fingerprint,
       a.elem -> 'show' AS show,
       a.elem -> 'material' AS material
FROM latest l
CROSS JOIN jsonb_array_elements(coalesce(l.approvals, '[]')) AS a(elem)
WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
  AND NOT EXISTS (SELECT FROM step_blocked b
                  WHERE b.workflow = l.workflow AND b.case_id = l.case_id AND b.step = l.step)
  AND NOT EXISTS (SELECT FROM current c WHERE c.key = 'result:' || (a.elem ->> 'fingerprint'))
  AND NOT EXISTS (SELECT FROM depends d WHERE d.run_id = l.run_id);

-- Superseded runs, which maintenance.sql deletes. It keeps the latest run per
-- (case, step), and the latest done run, which supplies the step's output.
CREATE VIEW stale_runs AS
SELECT r.run_id
FROM runs r
WHERE EXISTS (SELECT FROM runs n
              WHERE n.workflow = r.workflow AND n.case_id = r.case_id AND n.step = r.step
                AND n.version > r.version)
  AND (r.status <> 'done' OR EXISTS (
          SELECT FROM runs n
          WHERE n.workflow = r.workflow AND n.case_id = r.case_id AND n.step = r.step
            AND n.version > r.version AND n.status = 'done'));

CREATE DEFAULT INDEX ON stale_runs;

-- Results with a newer result for the same fingerprint.
CREATE VIEW stale_results AS
SELECT r.fingerprint, r.at
FROM results r
WHERE EXISTS (SELECT FROM results n WHERE n.fingerprint = r.fingerprint AND n.at > r.at);

CREATE DEFAULT INDEX ON stale_results;

-- Latest runs of finished cases with nothing left to admit.
CREATE VIEW retired_runs AS
SELECT l.run_id
FROM latest l
JOIN finished f USING (workflow, case_id)
WHERE NOT EXISTS (
    SELECT FROM intents e
    WHERE e.run_id = l.run_id AND e.kind = 'effect'
      AND NOT EXISTS (SELECT FROM claims k WHERE k.action = e.val ->> 'action' AND k.key = e.val ->> 'key'));

CREATE DEFAULT INDEX ON retired_runs;

-- Each case's final outcome: the output of the run that finished it, or the
-- error of its latest failed run while it is unfinished.
CREATE VIEW case_results AS
SELECT workflow, case_id, 'done' AS status, output, NULL::text AS error
FROM (SELECT DISTINCT ON (workflow, case_id) * FROM latest WHERE finished ORDER BY workflow, case_id, at DESC) f
UNION ALL
SELECT workflow, case_id, 'failed', NULL::jsonb, error
FROM (SELECT DISTINCT ON (workflow, case_id) * FROM latest WHERE status = 'failed'
      ORDER BY workflow, case_id, at DESC) x
WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = x.workflow AND f.case_id = x.case_id);
