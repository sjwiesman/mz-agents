-- Which cases exist, their ancestry, and each (case, step)'s latest run and the
-- intents it declared.

-- The newest outbox row per effect. Rows written in the same millisecond are
-- ordered by how far along the lifecycle their state is.
CREATE VIEW effect_state AS
SELECT DISTINCT ON (effect_id) *
FROM outbox
ORDER BY effect_id, at DESC,
         CASE state WHEN 'admitted' THEN 0 WHEN 'released' THEN 1 WHEN 'attempting' THEN 2 ELSE 3 END DESC;

-- The newest seal row per (case, scope). Rows written in the same millisecond
-- are ordered by how far along their state is.
CREATE VIEW seal_state AS
SELECT DISTINCT ON (workflow, case_id, scope) *
FROM seals
ORDER BY workflow, case_id, scope, at DESC, CASE state WHEN 'reserved' THEN 0 ELSE 1 END DESC;

CREATE INDEX seal_state_case ON seal_state (workflow, case_id);

-- A case is finished once its case seal is sealed. The seal holds the case's
-- result: the output of the run that finished it.
CREATE VIEW finished AS
SELECT workflow, case_id, run_id, output, at
FROM seal_state
WHERE scope = '' AND state = 'sealed';

-- A case exists while some relation says it does: a row of a declared case
-- relation (generated arms), a row of `started`, or a `child` intent of a
-- latest done-or-pending run of some step of a live case. Check and handler
-- workflows get their cases from effects. A finished case exists whatever its
-- sources say, so its effects stay owned. `latest_run` is recursive with `found`
-- because a child exists only while its parent does. When several sources name
-- one case, a source other than the seal wins, then the root (no parent), then
-- the smallest parent and input.
CREATE VIEW cases AS
WITH MUTUALLY RECURSIVE
    found (workflow text, case_id text, input jsonb, parent_workflow text, parent_case text,
           by_seal bool) AS (
/*@CASE_ARMS@*/
/*@CHECK_ARMS@*/
        -- revisit:<wf>:<step>: a case whose step's latest done run stopped declaring
        -- effects that were already admitted (or whose case is gone). A pending run
        -- is still deciding, so it does not count as having stopped.
        SELECT 'revisit:' || o.workflow || ':' || o.step, o.case_id,
               jsonb_build_object('effects', jsonb_agg(
                   jsonb_build_object('effect_id', o.effect_id, 'action', o.action, 'args', o.args,
                                      'state', o.state) ORDER BY o.effect_id)),
               NULL::text, NULL::text, false
        FROM (SELECT DISTINCT r.workflow, r.case_id, r.step, s.effect_id, s.action, s.args, s.state
              FROM effect_state s
              JOIN intents i ON i.kind = 'effect' AND i.ref = s.effect_id
              JOIN runs r ON r.run_id = i.run_id
              JOIN revisit_handlers h ON h.workflow = r.workflow AND h.step = r.step
              WHERE s.state IN ('admitted', 'attempting', 'confirmed')
                AND NOT EXISTS (SELECT FROM latest_run l
                                WHERE l.workflow = r.workflow AND l.case_id = r.case_id AND l.step = r.step
                                  AND (l.status <> 'done' OR EXISTS (
                                      SELECT FROM intents j
                                      WHERE j.run_id = l.run_id AND j.kind = 'effect' AND j.ref = s.effect_id)))) o
        GROUP BY o.workflow, o.case_id, o.step
        UNION
        SELECT workflow, case_id, input, NULL, NULL, false
        FROM started
        UNION
        SELECT DISTINCT i.val ->> 'workflow', i.val ->> 'case_id', i.val -> 'input', l.workflow, l.case_id, false
        FROM intents i
        JOIN latest_run l USING (run_id)
        WHERE i.kind = 'child'
        UNION
        SELECT workflow, case_id, NULL::jsonb, NULL::text, NULL::text, true
        FROM finished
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
ORDER BY workflow, case_id, by_seal, parent_workflow NULLS FIRST, parent_case, input;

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

-- Intents of latest runs. Reads count until the case finishes, failed runs
-- included. Effects and children count for done and pending runs.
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
