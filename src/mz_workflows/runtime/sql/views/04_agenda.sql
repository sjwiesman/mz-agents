-- What needs a run next: cases ready to seal, and `due`, the runtime's work
-- queue.

-- Seals the Sealer may write, by scope. Scope '': a finishing run that may
-- seal its case, the latest run of a settled case, done and valid. Nothing
-- else of the case is due while one exists. A step or iteration: one that
-- ended in the latest run, done or pending, of a settled case not finished,
-- not sealed yet, whose reads made in it, and in the scopes under it not
-- sealed, are still current. The Sealer's recheck reads this view after
-- writing its reservation, and seals an iteration only with or after the
-- iteration before it (`input ->> 'prev'`). Scope `wait`: a timed wait to
-- accept as its case's decision, the latest run of a settled unfinished case,
-- pending with `sleeps_until`, current, and not accepted yet. The Sealer
-- rechecks it and inserts its `accepted` row. `prev` is an iteration's
-- `input ->> 'prev'`, null for any other scope.
CREATE VIEW sealable AS
SELECT l.workflow, l.case_id, l.run_id, l.output, c.input, l.at, '' AS scope, NULL::text AS prev
FROM latest l
JOIN cases c ON c.workflow = l.workflow AND c.case_id = l.case_id
WHERE l.status = 'done' AND l.finished
  AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
  AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = l.workflow AND u.case_id = l.case_id)
UNION ALL
SELECT l.workflow, l.case_id, l.run_id, d.val -> 'output', d.val -> 'input', l.at, d.scope, d.val -> 'input' ->> 'prev'
FROM latest l
JOIN intents d ON d.run_id = l.run_id AND d.kind = 'scope'
WHERE l.status IN ('done', 'pending')
  AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
  AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = l.workflow AND u.case_id = l.case_id)
  AND NOT EXISTS (SELECT FROM seal_state x
                  WHERE x.workflow = l.workflow AND x.case_id = l.case_id AND x.scope = d.scope
                    AND x.state = 'sealed')
  AND NOT EXISTS (SELECT FROM intents rd
                  LEFT JOIN current cur ON cur.key = rd.key
                  WHERE rd.run_id = l.run_id AND rd.kind = 'read' AND rd.scope IS NOT NULL
                    AND (rd.scope = d.scope OR substr(rd.scope, 1, length(d.scope) + 1) = d.scope || '/')
                    AND cur.val IS DISTINCT FROM rd.val
                    AND NOT EXISTS (SELECT FROM seal_state s
                                    WHERE s.workflow = l.workflow AND s.case_id = l.case_id AND s.state = 'sealed'
                                      AND (rd.scope = s.scope
                                           OR substr(rd.scope, 1, length(s.scope) + 1) = s.scope || '/')))
UNION ALL
SELECT l.workflow, l.case_id, l.run_id, NULL::jsonb, NULL::jsonb, l.at, 'wait', NULL::text
FROM latest l
WHERE l.status = 'pending' AND l.sleeps_until IS NOT NULL
  AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id)
  AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
  AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = l.workflow AND u.case_id = l.case_id)
  AND NOT EXISTS (SELECT FROM accepted a WHERE a.run_id = l.run_id AND a.scope = '');

CREATE INDEX sealable_run_id ON sealable (run_id);
CREATE INDEX sealable_scope ON sealable (workflow, case_id, scope);
CREATE INDEX sealable_prev ON sealable (workflow, case_id, prev);

-- What the runtime's Sealer may try to seal: one sealable run per case and
-- scope, the newest, while that seal has no reservation, and for an
-- iteration once the iteration before it is sealed. The Sealer seals the
-- sealable iterations after it in the same write.
CREATE VIEW sealing AS
SELECT DISTINCT ON (s.workflow, s.case_id, s.scope) s.workflow, s.case_id, s.run_id, s.output::text AS output,
       s.input::text AS input, s.scope
FROM sealable s
WHERE NOT EXISTS (SELECT FROM seal_state x
                  WHERE x.workflow = s.workflow AND x.case_id = s.case_id AND x.scope = s.scope
                    AND x.state = 'reserved')
  AND (s.scope = '' OR s.input ->> 'prev' IS NULL
       OR EXISTS (SELECT FROM seal_state p
                  WHERE p.workflow = s.workflow AND p.case_id = s.case_id
                    AND p.scope = s.prev AND p.state = 'sealed'))
ORDER BY s.workflow, s.case_id, s.scope, s.at DESC, s.run_id;

-- One row per case that needs a run, with one reason. An unsettled child case
-- may run: none of its effects is admitted until its owner settles, and its owner may be
-- waiting on its result.
CREATE VIEW due AS
SELECT d.*
FROM (
    SELECT DISTINCT ON (workflow, case_id) workflow, case_id, reason
    FROM (
        -- A case of a declared workflow that has never run.
        SELECT c.workflow, c.case_id, 'new case' AS reason
        FROM cases c
        JOIN workflows w ON w.workflow = c.workflow
        WHERE NOT EXISTS (SELECT FROM runs r WHERE r.workflow = c.workflow AND r.case_id = c.case_id)
        UNION ALL
        -- A case whose latest run was rolled back, naming a live read that
        -- changed. A read made in a sealed scope is never named, so a seal
        -- never changes the reason of a case already due.
        SELECT l.workflow, l.case_id, 'read ' || rd.key
        FROM rollback rb
        JOIN latest l USING (run_id)
        JOIN live_intents rd ON rd.run_id = rb.run_id AND rd.kind = 'read'
        LEFT JOIN current cur ON cur.key = rd.key
        WHERE cur.val IS DISTINCT FROM rd.val
    ) arms
    ORDER BY workflow, case_id, reason
) d
WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = d.workflow AND f.case_id = d.case_id)
  AND NOT EXISTS (SELECT FROM sealable s WHERE s.workflow = d.workflow AND s.case_id = d.case_id AND s.scope = '');

CREATE DEFAULT INDEX ON due;
