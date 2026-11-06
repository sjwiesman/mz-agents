-- What needs a run next: steps blocked on an upstream re-decision, check
-- verdicts, and `due`, the runtime's work queue.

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
