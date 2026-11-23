-- The effect gate: which version of an (action, key) may run, the predicates
-- that block an admission (`blocked_admissions`), and what is admissible now. `held`
-- explains why anything wanted is not admitted.

-- The effect gate. Each distinct (effect_id, action, key, args) wanted by a valid
-- run is a version of its (action, key). Several emitters of one version share it.
-- A compensated or ended effect is no version: it never runs again under its ID.
CREATE VIEW versions AS
SELECT i.ref AS effect_id,
       i.val ->> 'action' AS action,
       i.val ->> 'key' AS key,
       i.val -> 'args' AS args,
       min(i.ready_at) AS ready_at,
       min(i.workflow) AS workflow,
       count(*) AS emitters,
       max((i.val ->> 'value')::numeric) AS value,
       min(i.val ->> 'compensates') AS compensates
FROM valid_intents i
WHERE i.kind = 'effect'
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref AND s.state = 'compensated')
  AND NOT EXISTS (SELECT FROM ended_effects x WHERE x.effect_id = i.ref)
GROUP BY i.ref, i.val ->> 'action', i.val ->> 'key', i.val -> 'args';

-- The versions that may take their key, before any gate predicate: the version
-- an operator chose most recently, when the key has a resolution. Otherwise,
-- for an action with on_conflict "first", the version whose settle window ends
-- first. Otherwise every version, and more than one is a conflict.
CREATE VIEW candidates AS
SELECT v.*
FROM versions v
WHERE CASE
    WHEN EXISTS (SELECT FROM conflict_resolutions r WHERE r.action = v.action AND r.key = v.key)
        THEN v.effect_id = (SELECT DISTINCT ON (r.action, r.key) r.effect_id FROM conflict_resolutions r
                            WHERE r.action = v.action AND r.key = v.key
                            ORDER BY r.action, r.key, r.at DESC, r.effect_id)
    WHEN EXISTS (SELECT FROM first_actions f WHERE f.action = v.action)
        THEN NOT EXISTS (SELECT FROM versions o
                         WHERE o.action = v.action AND o.key = v.key
                           AND (o.ready_at < v.ready_at OR (o.ready_at = v.ready_at AND o.effect_id < v.effect_id)))
    ELSE true
END;

-- Candidates whose admission would exceed a budget. `spend` is the effects
-- admitted and not released, with when they were first admitted and what they
-- spent. Usage windows (`rate_use`, `value_use`) are temporal filters, so held
-- effects drain on their own as old spend leaves the window. Usage excludes the
-- effect itself, so the admission recheck (which sees its own reservation)
-- agrees.
CREATE VIEW over_budget AS
WITH spend AS (
    SELECT a.effect_id, a.action, a.admitted_at, v.value
    FROM (SELECT effect_id, action, min(at) AS admitted_at FROM outbox WHERE state = 'admitted'
          GROUP BY effect_id, action) a
    JOIN effect_state s USING (effect_id)
    LEFT JOIN (SELECT ref, max((val ->> 'value')::numeric) AS value FROM intents WHERE kind = 'effect'
               GROUP BY ref) v ON v.ref = a.effect_id
    WHERE s.state <> 'released'
), rate_use AS (
    SELECT u.action, u.effect_id
    FROM spend u
    JOIN budgets b USING (action)
    WHERE b.rate_count IS NOT NULL
      AND mz_now() < u.admitted_at::timestamptz + b.rate_ms * INTERVAL '1 millisecond'
), value_use AS (
    SELECT u.action, u.effect_id, coalesce(u.value, 0) AS value
    FROM spend u
    JOIN budgets b USING (action)
    WHERE b.value_limit IS NOT NULL
      AND mz_now() < u.admitted_at::timestamptz + b.value_ms * INTERVAL '1 millisecond'
)
SELECT c.effect_id
FROM candidates c
JOIN budgets b ON b.action = c.action
WHERE (b.rate_count IS NOT NULL
       AND (SELECT count(*) FROM rate_use u
            WHERE u.action = c.action AND u.effect_id <> c.effect_id) >= b.rate_count)
   OR (b.value_limit IS NOT NULL
       AND coalesce((SELECT sum(u.value) FROM value_use u
                     WHERE u.action = c.action AND u.effect_id <> c.effect_id), 0)
           + coalesce(c.value, 0) > b.value_limit);

-- Effects every owner of which holds them: each declaration of the effect is
-- held, or is of an unsettled case.
CREATE VIEW held_effects AS
SELECT DISTINCT o.ref AS effect_id
FROM owned o
WHERE o.kind = 'effect'
  AND NOT EXISTS (
      SELECT FROM owned p
      WHERE p.kind = 'effect' AND p.ref = o.ref AND NOT p.held
        AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = p.workflow AND u.case_id = p.case_id));

-- Candidates a gate predicate stops from being admitted, each with why: a conflict
-- with another candidate of its key, a pause, a hold_while check that has not
-- cleared it, or a budget it would exceed. An effect may appear once per reason.
-- `hold_clear` is the effects whose check returned false on current data. It
-- fails closed: an effect whose check has not run, failed, or is being
-- re-evaluated is held.
CREATE VIEW blocked_admissions AS
WITH hold_clear AS (
    SELECT l.case_id AS effect_id
    FROM latest l
    WHERE l.workflow LIKE 'hold:%' AND l.status = 'done' AND l.output = 'false'::jsonb
      AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
)
SELECT c.effect_id, 'conflict' AS why
FROM candidates c
WHERE EXISTS (SELECT FROM candidates o WHERE o.action = c.action AND o.key = c.key AND o.effect_id <> c.effect_id)
UNION ALL
SELECT DISTINCT c.effect_id, 'paused'
FROM candidates c
JOIN valid_intents i ON i.kind = 'effect' AND i.ref = c.effect_id
JOIN pauses p ON (p.action = c.action OR p.action = '*') AND (p.workflow IS NULL OR p.workflow = i.workflow)
UNION ALL
SELECT c.effect_id, 'held by hold_while'
FROM candidates c
JOIN checked_actions k ON k.action = c.action AND k.kind = 'hold'
WHERE NOT EXISTS (SELECT FROM hold_clear h WHERE h.effect_id = c.effect_id)
UNION ALL
SELECT effect_id, 'over budget'
FROM over_budget;

-- May this effect run now, ignoring whether its key is already claimed? A
-- candidate past its settle window, not held by a re-deciding owner, not an
-- undo of an effect an admitted update replaces, and blocked by no gate
-- predicate. The runtime's admission recheck reads this
-- after writing its reservation, so it must not exclude an effect for its own
-- reservation.
CREATE VIEW admissible AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow, c.compensates
FROM candidates c
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (SELECT FROM update_admitted x WHERE x.replaces = c.compensates)
  AND NOT EXISTS (SELECT FROM held_effects h WHERE h.effect_id = c.effect_id)
  AND NOT EXISTS (SELECT FROM blocked_admissions b WHERE b.effect_id = c.effect_id);

CREATE INDEX admissible_effect_id ON admissible (effect_id);

-- What the runtime may try to admit: admissible, past the gate never before
-- (or only released), and its key unclaimed. An ended case's effect frees its
-- key but is never admitted again.
CREATE VIEW eligible AS
SELECT a.*
FROM admissible a
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = a.action AND k.key = a.key)
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = a.effect_id AND s.state <> 'released');

CREATE DEFAULT INDEX ON eligible;

-- Unclaimed keys whose candidates conflict, awaiting an operator's choice.
CREATE VIEW conflicts AS
SELECT c.workflow, c.action, c.key, c.effect_id, c.args
FROM candidates c
JOIN blocked_admissions b ON b.effect_id = c.effect_id AND b.why = 'conflict'
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = c.action AND k.key = c.key);

-- Every unclaimed wanted key (a key some version wants) with the first reason
-- it is not admitted: no candidate left, a re-deciding owner, then the reasons
-- in `blocked_admissions`, else its settle window.
CREATE VIEW held AS
SELECT w.action, w.key, w.versions, w.emitters,
       CASE WHEN NOT EXISTS (SELECT FROM candidates c WHERE c.action = w.action AND c.key = w.key)
                THEN 'chosen version no longer wanted'
            WHEN EXISTS (SELECT FROM candidates c JOIN held_effects h USING (effect_id)
                         WHERE c.action = w.action AND c.key = w.key)
                THEN 'held by a re-deciding owner'
            ELSE coalesce(
                (SELECT min(b.why) FROM candidates c JOIN blocked_admissions b USING (effect_id)
                 WHERE c.action = w.action AND c.key = w.key),
                'settling')
       END AS why
FROM (SELECT action, key, count(*) AS versions, sum(emitters) AS emitters
      FROM versions
      GROUP BY action, key) w
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = w.action AND k.key = w.key);
