-- The effect gate: which version of an (action, key) may run, budgets, and what
-- is admissible now. `held` explains why anything wanted is not admitted.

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
