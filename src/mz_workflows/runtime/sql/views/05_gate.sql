-- The effect gate: which version of an (action, key) may run, the predicates
-- that block an admission (`blocked_admissions`), and what is admissible now. `held`
-- explains why anything wanted is not admitted.

-- The effect gate. Each distinct effect wanted by a valid run is a version of
-- its (action, key). Several emitters of one version share it. An effect's ID
-- leaves its action's detail fields out, so emitters of one version may carry
-- different detail: the version takes the args of the emitter whose settle
-- window ends first, the least by text among equals. `code_version` is that of
-- the newest valid run that declares it: the version whose action body runs it.
-- A compensated or ended effect is no version: it never runs again under its ID.
CREATE VIEW versions AS
SELECT i.ref AS effect_id,
       i.val ->> 'action' AS action,
       i.val ->> 'key' AS key,
       jsonb_agg(i.val -> 'args' ORDER BY i.ready_at, (i.val -> 'args')::text) -> 0 AS args,
       min(i.ready_at) AS ready_at,
       min(i.workflow) AS workflow,
       count(*) AS emitters,
       min(i.val ->> 'compensates') AS compensates,
       jsonb_agg(r.code_version ORDER BY r.at DESC, r.code_version) ->> 0 AS code_version
FROM valid_intents i
LEFT JOIN runs r ON r.run_id = i.run_id
WHERE i.kind = 'effect'
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref AND s.state = 'compensated')
  AND NOT EXISTS (SELECT FROM ended_effects x WHERE x.effect_id = i.ref)
GROUP BY i.ref, i.val ->> 'action', i.val ->> 'key';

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

-- Gate predicates other than budgets that stop a candidate being admitted, each
-- with why: a conflict with another candidate of its key, a pause, or a
-- hold_while check that has not cleared it, or a commit whose obligation another
-- effect recorded for it holds: `admitted`, `attempting`, `confirmed`, or
-- `unknown` unless the commit is the reissue an operator chose of it (DD37). A
-- `failed` one did not write and holds nothing. A pause matches an effect by the
-- workflow that declares it, and an undo also by the workflow whose cases
-- declared the effect it undoes, so pausing a workflow holds the undos its
-- departing cases leave. `hold_clear` is the effects whose
-- check returned false on current data. It fails closed: an effect whose check
-- has not run, failed, or is being re-evaluated is held.
CREATE VIEW gate_blocks AS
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
SELECT DISTINCT c.effect_id, 'paused'
FROM candidates c
JOIN effect_declarers d ON d.effect_id = c.compensates
JOIN effect_state t ON t.effect_id = c.compensates
JOIN pauses p ON (p.action = c.action OR p.action = t.action OR p.action = '*') AND p.workflow = d.workflow
UNION ALL
SELECT DISTINCT c.effect_id, 'obligation'
FROM candidates c
JOIN valid_intents i ON i.kind = 'effect' AND i.ref = c.effect_id AND i.val ->> 'mode' = 'commit'
JOIN commitments k ON k.obligation = i.val ->> 'obligation' AND k.effect_id <> c.effect_id
JOIN effect_state s ON s.effect_id = k.effect_id
WHERE s.state IN ('admitted', 'attempting', 'confirmed')
   OR (s.state = 'unknown'
       AND NOT (i.val ->> 'reissue_of' = k.effect_id
                AND EXISTS (SELECT FROM decisions d WHERE d.effect_id = k.effect_id AND d.choice = 'reissue')))
UNION ALL
SELECT c.effect_id, 'held by hold_while'
FROM candidates c
JOIN checked_actions k ON k.action = c.action AND k.kind = 'hold'
WHERE NOT EXISTS (SELECT FROM hold_clear h WHERE h.effect_id = c.effect_id);

-- Budgets. Each effect spends, against each budget of its action, in one
-- partition (the values of the budget's `per` args fields) and, for a value
-- budget, some value. The declaring run records both, so they come from the
-- effect's intents.
CREATE VIEW effect_spend AS
SELECT i.ref AS effect_id,
       i.val ->> 'action' AS action,
       e.elem ->> 'budget' AS budget,
       e.elem ->> 'part' AS part,
       max((e.elem ->> 'value')::numeric) AS value
FROM intents i, jsonb_array_elements(i.val -> 'spend') AS e(elem)
WHERE i.kind = 'effect'
GROUP BY i.ref, i.val ->> 'action', e.elem ->> 'budget', e.elem ->> 'part';

-- Spend: every effect admitted and not released, from its first admission.
-- An effect that ended failed wrote nothing and does not count, nor does a
-- compensated one, unless its budget counts undone effects.
CREATE VIEW budget_spend AS
SELECT a.effect_id, a.action, x.budget, x.part, coalesce(x.value, 0) AS value, a.admitted_at
FROM (SELECT effect_id, action, min(at) AS admitted_at FROM outbox WHERE state = 'admitted'
      GROUP BY effect_id, action) a
JOIN effect_state s ON s.effect_id = a.effect_id
JOIN effect_spend x ON x.effect_id = a.effect_id
JOIN budgets b ON b.action = x.action AND b.budget = x.budget
WHERE s.state NOT IN ('released', 'failed') AND (s.state <> 'compensated' OR b.count_undone);

-- Spend inside each budget's windows. The windows are temporal filters, so
-- waiting effects drain on their own as old spend leaves them.
CREATE VIEW budget_rate_use AS
SELECT u.action, u.budget, u.part, u.effect_id
FROM budget_spend u
JOIN budgets b ON b.action = u.action AND b.budget = u.budget
WHERE b.rate_count IS NOT NULL
  AND mz_now() < u.admitted_at::timestamptz + b.rate_ms * INTERVAL '1 millisecond';

CREATE VIEW budget_value_use AS
SELECT u.action, u.budget, u.part, u.effect_id, u.value
FROM budget_spend u
JOIN budgets b ON b.action = u.action AND b.budget = u.budget
WHERE b.value_limit IS NOT NULL
  AND mz_now() < u.admitted_at::timestamptz + b.value_ms * INTERVAL '1 millisecond';

-- What each candidate still to be decided would spend, one row per budget of
-- its action. A candidate the gate has admitted (its own reservation counts)
-- or decided (attempted, confirmed, failed, refused) claims nothing more.
CREATE VIEW budget_claims AS
SELECT c.effect_id, c.action, c.key, c.ready_at, x.budget, x.part, coalesce(x.value, 0) AS value,
       b.rate_count, b.value_limit, b.on_exceed
FROM candidates c
JOIN effect_spend x ON x.effect_id = c.effect_id
JOIN budgets b ON b.action = c.action AND b.budget = x.budget
WHERE NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = c.effect_id
                  AND s.state NOT IN ('released', 'admitted'));

-- Claims that exceed their budget on their own, whatever else waits: the
-- spend of other effects in the window, plus this one, is over the limit.
-- Usage excludes the effect itself, so the admission recheck, which sees its
-- own reservation, agrees.
CREATE VIEW budget_alone AS
SELECT q.*
FROM budget_claims q
WHERE (q.rate_count IS NOT NULL
       AND (SELECT count(*) FROM budget_rate_use u
            WHERE u.action = q.action AND u.budget = q.budget AND u.part = q.part
              AND u.effect_id <> q.effect_id) >= q.rate_count)
   OR (q.value_limit IS NOT NULL
       AND coalesce((SELECT sum(u.value) FROM budget_value_use u
                     WHERE u.action = q.action AND u.budget = q.budget AND u.part = q.part
                       AND u.effect_id <> q.effect_id), 0) + q.value > q.value_limit);

-- Contenders: candidates that would be admitted now but for budgets, and that
-- fit every budget of theirs on their own. They queue for the room left in
-- each partition in the order their settle windows ended, then by effect ID,
-- the order on_conflict "first" uses. An effect being admitted is not a
-- contender: its reservation already counts as spend.
CREATE VIEW budget_contenders AS
SELECT q.*
FROM budget_claims q
WHERE mz_now() >= q.ready_at
  AND NOT EXISTS (SELECT FROM held_effects h WHERE h.effect_id = q.effect_id)
  AND NOT EXISTS (SELECT FROM gate_blocks g WHERE g.effect_id = q.effect_id)
  AND NOT EXISTS (SELECT FROM claimed_against k WHERE k.effect_id = q.effect_id)
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = q.effect_id AND s.state <> 'released')
  AND NOT EXISTS (SELECT FROM budget_alone a WHERE a.effect_id = q.effect_id);

-- Candidates whose admission would exceed a budget: alone, or after the
-- contenders ahead of them in the same partition. `on_exceed` says whether
-- the effect waits or is refused.
CREATE VIEW over_budget AS
SELECT effect_id, action, budget, part, on_exceed FROM budget_alone
UNION
SELECT q.effect_id, q.action, q.budget, q.part, q.on_exceed
FROM budget_claims q
WHERE (q.rate_count IS NOT NULL
       AND (SELECT count(*) FROM budget_rate_use u
            WHERE u.action = q.action AND u.budget = q.budget AND u.part = q.part
              AND u.effect_id <> q.effect_id)
         + (SELECT count(*) FROM budget_contenders o
            WHERE o.action = q.action AND o.budget = q.budget AND o.part = q.part
              AND (o.ready_at < q.ready_at OR (o.ready_at = q.ready_at AND o.effect_id < q.effect_id)))
         >= q.rate_count)
   OR (q.value_limit IS NOT NULL
       AND coalesce((SELECT sum(u.value) FROM budget_value_use u
                     WHERE u.action = q.action AND u.budget = q.budget AND u.part = q.part
                       AND u.effect_id <> q.effect_id), 0)
         + coalesce((SELECT sum(o.value) FROM budget_contenders o
                     WHERE o.action = q.action AND o.budget = q.budget AND o.part = q.part
                       AND (o.ready_at < q.ready_at OR (o.ready_at = q.ready_at AND o.effect_id < q.effect_id))), 0)
         + q.value > q.value_limit);

-- Live cases that are decided: settled, with a latest run that is their base
-- run (done, or a timed wait the Sealer accepted) and still holds. A finished
-- case is decided.
CREATE VIEW decided AS
SELECT l.workflow, l.case_id
FROM latest l
JOIN base_runs b ON b.run_id = l.run_id
WHERE NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = l.run_id)
  AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = l.workflow AND u.case_id = l.case_id);

-- The undo wait: the effects with an `undo:` case one of whose askers is a
-- live case that is not decided. The askers of an effect are the cases that
-- declared it (`effect_declarers`), and the cases that declared an asker as a
-- child, transitively. A case deciding again may declare the effect again,
-- and then owns it and never undoes it.
CREATE VIEW undo_waits AS
WITH MUTUALLY RECURSIVE
    askers (effect_id text, workflow text, case_id text) AS (
        SELECT e.effect_id, e.workflow, e.case_id
        FROM effect_declarers e
        JOIN cases u ON u.workflow LIKE 'undo:%' AND u.case_id = e.effect_id
        UNION
        SELECT a.effect_id, d.workflow, d.case_id
        FROM askers a
        JOIN declared d ON d.kind = 'child' AND d.ref = a.workflow || '/' || a.case_id
    )
SELECT DISTINCT a.effect_id
FROM askers a
JOIN cases c ON c.workflow = a.workflow AND c.case_id = a.case_id
WHERE NOT EXISTS (SELECT FROM decided d WHERE d.workflow = a.workflow AND d.case_id = a.case_id);

-- The compensating effects of `undo:` cases whose target waits for an asker.
CREATE VIEW undo_held AS
SELECT DISTINCT c.effect_id
FROM candidates c
JOIN undo_waits w ON w.effect_id = c.compensates
WHERE c.workflow LIKE 'undo:%';

-- Candidates a gate predicate stops from being admitted, each with why. An
-- effect may appear once per reason.
CREATE VIEW blocked_admissions AS
SELECT effect_id, why FROM gate_blocks
UNION ALL
SELECT DISTINCT effect_id, 'over budget'
FROM over_budget
UNION ALL
SELECT effect_id, 'asker re-deciding'
FROM undo_held;

-- May this effect run now, ignoring whether its key is already claimed? A
-- candidate past its settle window, not held by a re-deciding owner, not an
-- undo of an effect an admitted update replaces, and blocked by no gate
-- predicate. The runtime's admission recheck reads this
-- after writing its reservation, so it must not exclude an effect for its own
-- reservation.
CREATE VIEW admissible AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow, c.compensates, c.code_version
FROM candidates c
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (SELECT FROM update_admitted x WHERE x.replaces = c.compensates)
  AND NOT EXISTS (SELECT FROM held_effects h WHERE h.effect_id = c.effect_id)
  AND NOT EXISTS (SELECT FROM blocked_admissions b WHERE b.effect_id = c.effect_id);

CREATE INDEX admissible_effect_id ON admissible (effect_id);

-- Candidates the gate refuses: past their settle window, not held by a
-- re-deciding owner or asker, blocked by nothing but budgets, and over a budget
-- declared with on_exceed "fail". `budget` names the first such budget. The
-- runtime records the refusal as `failed`, with nothing written. Its recheck
-- reads this view after writing its reservation, so the view must not
-- exclude an effect for its own reservation.
CREATE VIEW refusable AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow, c.compensates, min(o.budget) AS budget, c.code_version
FROM candidates c
JOIN over_budget o ON o.effect_id = c.effect_id AND o.on_exceed = 'fail'
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (SELECT FROM held_effects h WHERE h.effect_id = c.effect_id)
  AND NOT EXISTS (SELECT FROM gate_blocks b WHERE b.effect_id = c.effect_id)
  AND NOT EXISTS (SELECT FROM undo_held b WHERE b.effect_id = c.effect_id)
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = c.effect_id AND s.state NOT IN ('released', 'admitted'))
GROUP BY c.effect_id, c.action, c.key, c.args, c.workflow, c.compensates, c.code_version;

CREATE INDEX refusable_effect_id ON refusable (effect_id);

-- What the runtime may try to admit: admissible, past the gate never before
-- (or only released), and its key unclaimed, or claimed only by an `unknown`
-- effect that yields it to this reissue. An ended case's effect frees its key
-- but is never admitted again.
-- A row whose `refuse` names a budget is one to refuse instead. `code_version`
-- is the version whose workers the act is sent to.
CREATE VIEW eligible AS
SELECT a.effect_id, a.action, a.key, a.args, a.workflow, a.compensates, NULL::text AS refuse, a.code_version
FROM admissible a
WHERE NOT EXISTS (SELECT FROM claimed_against k WHERE k.effect_id = a.effect_id)
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = a.effect_id AND s.state <> 'released')
UNION ALL
SELECT r.effect_id, r.action, r.key, r.args, r.workflow, r.compensates, r.budget, r.code_version
FROM refusable r
WHERE NOT EXISTS (SELECT FROM claimed_against k WHERE k.effect_id = r.effect_id);

CREATE DEFAULT INDEX ON eligible;

-- Unclaimed keys whose candidates conflict, awaiting an operator's choice.
CREATE VIEW conflicts AS
SELECT c.workflow, c.action, c.key, c.effect_id, c.args
FROM candidates c
JOIN blocked_admissions b ON b.effect_id = c.effect_id AND b.why = 'conflict'
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = c.action AND k.key = c.key);

-- The confirmed effects a case owns only through runs before its latest, while
-- its latest run is pending: a waiting run holds what earlier runs declared,
-- so none of these is undone or updated until it completes. `waits_on` is what
-- the latest run waits on (`runs.suspended_on`).
CREATE VIEW held_by_wait AS
SELECT o.workflow, o.case_id, o.ref AS effect_id, s.action, s.key, l.suspended_on AS waits_on
FROM owned o
JOIN latest l ON l.workflow = o.workflow AND l.case_id = o.case_id AND l.status = 'pending'
JOIN effect_state s ON s.effect_id = o.ref AND s.state = 'confirmed'
WHERE o.kind = 'effect' AND o.held;

-- Every unclaimed wanted key (a key some version wants) with the first reason
-- it is not admitted: no candidate left, a re-deciding owner, then the reasons
-- in `blocked_admissions`, else its settle window. And every claimed key one of
-- whose versions a case declares while its own waiting run holds the key's
-- confirmed holder (`held_by_wait`): the holder is not undone while the run
-- waits, so the version is never admitted if the run waits for it.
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
WHERE NOT EXISTS (SELECT FROM claims k WHERE k.action = w.action AND k.key = w.key)
UNION ALL
SELECT w.action, w.key, w.versions, w.emitters, 'replaces a version its own waiting case holds'
FROM (SELECT action, key, count(*) AS versions, sum(emitters) AS emitters
      FROM versions
      GROUP BY action, key) w
WHERE EXISTS (SELECT FROM held_by_wait h
              JOIN owned o ON o.workflow = h.workflow AND o.case_id = h.case_id AND o.kind = 'effect'
                          AND NOT o.held AND o.ref <> h.effect_id
              JOIN versions v ON v.effect_id = o.ref
              WHERE h.action = w.action AND h.key = w.key AND v.action = w.action AND v.key = w.key);

-- Each budget partition with spend in its window or effects over it: what is
-- used against each limit, and how many effects it holds back or refuses.
CREATE VIEW budget_usage AS
SELECT p.action, p.budget, p.part, b.on_exceed,
       (SELECT count(*) FROM budget_rate_use u
        WHERE u.action = p.action AND u.budget = p.budget AND u.part = p.part) AS rate_used,
       b.rate_count,
       (SELECT coalesce(sum(u.value), 0) FROM budget_value_use u
        WHERE u.action = p.action AND u.budget = p.budget AND u.part = p.part) AS value_used,
       b.value_limit,
       (SELECT count(*) FROM over_budget o
        WHERE o.action = p.action AND o.budget = p.budget AND o.part = p.part) AS over
FROM (SELECT action, budget, part FROM budget_rate_use
      UNION SELECT action, budget, part FROM budget_value_use
      UNION SELECT action, budget, part FROM over_budget) p
JOIN budgets b ON b.action = p.action AND b.budget = p.budget;
