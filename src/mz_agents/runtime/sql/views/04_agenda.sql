-- What needs a run next: check verdicts, cases ready to seal, and `due`, the
-- runtime's work queue.

-- Effects whose hold_while check returned false on current data. Fails closed:
-- an effect whose check has not run, failed, or is being re-evaluated is held.
CREATE VIEW hold_clear AS
SELECT l.case_id AS effect_id
FROM latest l
WHERE l.workflow LIKE 'hold:%' AND l.status = 'done' AND l.output = 'false'::jsonb
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id);

-- Finishing runs that may seal their case: the latest run of their step, done,
-- valid, and not in an unsettled cell.
-- Nothing else of the case is due while one exists. The Sealer's recheck reads
-- this view after writing its reservation.
CREATE VIEW sealable AS
SELECT l.workflow, l.case_id, l.run_id, l.output, c.input, l.at
FROM latest l
JOIN cases c ON c.workflow = l.workflow AND c.case_id = l.case_id
WHERE l.status = 'done' AND l.finished
  AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
  AND NOT EXISTS (SELECT FROM unsettled u
                  WHERE u.workflow = l.workflow AND u.case_id = l.case_id AND u.step = l.step);

CREATE INDEX sealable_run_id ON sealable (run_id);

-- What the runtime's Sealer may try to seal: one sealable run per case, the
-- newest, while the case has no reservation.
CREATE VIEW sealing AS
SELECT DISTINCT ON (s.workflow, s.case_id) s.workflow, s.case_id, s.run_id, s.output::text AS output,
       s.input::text AS input
FROM sealable s
WHERE NOT EXISTS (SELECT FROM seal_state x
                  WHERE x.workflow = s.workflow AND x.case_id = s.case_id AND x.scope = '' AND x.state = 'reserved')
ORDER BY s.workflow, s.case_id, s.at DESC, s.run_id;

-- One row per (case, step) that needs a run, with one reason. A cell of an
-- unsettled child case may run: it commits nothing until its owner settles, and
-- its owner may be waiting on its result.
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
        WHERE cur.val IS DISTINCT FROM rd.val
    ) arms
    ORDER BY workflow, case_id, step, reason
) d
WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = d.workflow AND f.case_id = d.case_id)
  AND NOT EXISTS (SELECT FROM sealable s WHERE s.workflow = d.workflow AND s.case_id = d.case_id)
  AND NOT EXISTS (SELECT FROM blocked_steps b
                  WHERE b.workflow = d.workflow AND b.case_id = d.case_id AND b.step = d.step);

CREATE DEFAULT INDEX ON due;
