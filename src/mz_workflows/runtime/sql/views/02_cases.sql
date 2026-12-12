-- Which cases exist (the stays of rows of case relations among them), their
-- ancestry, which effects are committed, and each case's latest run and the
-- intents it declared.

-- The newest outbox row per (effect, owner): what each runtime last wrote about
-- an effect. Rows written at the same time are ordered by how far along the
-- lifecycle their state is, `compensated` last.
CREATE VIEW outbox_heads AS
SELECT DISTINCT ON (effect_id, owner) *
FROM outbox
ORDER BY effect_id, owner, at DESC,
         CASE state WHEN 'admitted' THEN 0 WHEN 'released' THEN 1 WHEN 'attempting' THEN 2
                    WHEN 'compensated' THEN 4 ELSE 3 END DESC;

-- Each effect's state: the newest head that is not `released`, else the newest
-- head. One runtime releasing its reservation leaves another runtime's
-- reservation or attempt in force.
CREATE VIEW effect_state AS
SELECT DISTINCT ON (effect_id) *
FROM outbox_heads
ORDER BY effect_id, state = 'released', at DESC,
         CASE state WHEN 'admitted' THEN 0 WHEN 'attempting' THEN 2 WHEN 'compensated' THEN 4 ELSE 3 END DESC;

-- Committed effects: what `commitments` records. No later run, departure or
-- stop undoes a committed effect.
CREATE VIEW committed AS
SELECT DISTINCT effect_id FROM commitments;

CREATE DEFAULT INDEX ON committed;

-- Updates in flight: an effect whose first `attempting` row replaces another
-- (`replaces`), while it is `attempting` or `unknown`. The replacement was
-- fixed when the update was admitted.
CREATE VIEW update_admitted AS
SELECT DISTINCT o.replaces, o.effect_id
FROM outbox o
JOIN effect_state s ON s.effect_id = o.effect_id
WHERE o.replaces IS NOT NULL AND o.state = 'attempting' AND s.state IN ('attempting', 'unknown');

-- Stays of the rows of case relations. Each row's stays are numbered from 0,
-- and `stays` records each one's events: `arrive`, `leave` when the row left
-- the relation, `back` when it returned within its workflow's grace, and
-- `depart` once it stayed away for the grace. Every stay not departed is a
-- case: stay 0 under the row key, stay n under `<row key>~<n>`.
CREATE VIEW stay_heads AS
SELECT DISTINCT ON (workflow, row_key, n) workflow, row_key, n, event, at
FROM stays
ORDER BY workflow, row_key, n, at DESC;

CREATE VIEW departed AS
SELECT workflow, row_key, n, at
FROM stay_heads
WHERE event = 'depart';

CREATE VIEW open_stays AS
SELECT h.workflow, h.row_key, h.n,
       CASE WHEN h.n = 0 THEN h.row_key ELSE h.row_key || '~' || h.n::text END AS case_id
FROM stay_heads h
WHERE NOT EXISTS (SELECT FROM departed d WHERE d.workflow = h.workflow AND d.row_key = h.row_key AND d.n = h.n);

-- Each row's newest stay, departed or not, and its case ID: the case the
-- client means by the row key.
CREATE VIEW latest_stays AS
SELECT DISTINCT ON (workflow, row_key) workflow, row_key, n,
       CASE WHEN n = 0 THEN row_key ELSE row_key || '~' || n::text END AS case_id
FROM stay_heads
ORDER BY workflow, row_key, n DESC;

-- The events the runtime writes next: a row with no open stay arrives as its
-- next stay, an open stay whose row is gone leaves, a stay that left departs
-- once its grace has passed, and one whose row is back before that comes
-- back. Only the runtime's subscription reads this view, so no write
-- statement reads its temporal filter.
CREATE VIEW stay_changes AS
WITH last AS (
    SELECT DISTINCT ON (s.workflow, s.row_key) s.workflow, s.row_key, s.n, s.event,
           s.at::timestamptz + g.grace_ms * INTERVAL '1 millisecond' AS over_at
    FROM stay_heads s
    JOIN graces g ON g.workflow = s.workflow
    ORDER BY s.workflow, s.row_key, s.n DESC
)
SELECT r.workflow, r.row_key, coalesce(l.n + 1, 0) AS n, 'arrive' AS event
FROM case_rows r
LEFT JOIN last l ON l.workflow = r.workflow AND l.row_key = r.row_key
WHERE l.n IS NULL OR l.event = 'depart'
UNION ALL
SELECT l.workflow, l.row_key, l.n, 'leave'
FROM last l
WHERE l.event IN ('arrive', 'back')
  AND NOT EXISTS (SELECT FROM case_rows r WHERE r.workflow = l.workflow AND r.row_key = l.row_key)
UNION ALL
SELECT l.workflow, l.row_key, l.n, 'depart'
FROM last l
WHERE l.event = 'leave' AND mz_now() >= l.over_at
UNION ALL
SELECT l.workflow, l.row_key, l.n, 'back'
FROM last l
WHERE l.event = 'leave' AND mz_now() < l.over_at
  AND EXISTS (SELECT FROM case_rows r WHERE r.workflow = l.workflow AND r.row_key = l.row_key);

-- The newest seal row per (case, scope). A `sealed` row is final: no later
-- row of any runtime replaces it. Other rows written at the same time are
-- ordered by how far along their state is, then by run. Scope '' is a case
-- seal, `step:...` and `each:...` the seal of a step or iteration (nested
-- ones joined by `/`), `timer:<key>` a deadline.
CREATE VIEW seal_state AS
SELECT DISTINCT ON (workflow, case_id, scope) *
FROM seals
ORDER BY workflow, case_id, scope, state = 'sealed' DESC, at DESC, CASE state WHEN 'reserved' THEN 0 ELSE 1 END DESC,
         run_id DESC;

CREATE INDEX seal_state_case ON seal_state (workflow, case_id);
CREATE INDEX seal_state_scope ON seal_state (workflow, case_id, scope);

-- The deadline of each timer and race a case reached, by its seal scope
-- `timer:<key>`: the invoker looks each one up by its exact scope, apart
-- from the case's step and iteration seals.
CREATE VIEW timer_seals AS
SELECT workflow, case_id, scope, fire_at
FROM seal_state
WHERE scope LIKE 'timer:%';

CREATE INDEX timer_seals_case ON timer_seals (workflow, case_id, scope);

-- The newest run of each case, alive or not: the run the invoker continues.
CREATE VIEW newest_runs AS
SELECT DISTINCT ON (workflow, case_id) workflow, case_id, run_id, version, status, suspended_on
FROM runs
ORDER BY workflow, case_id, version DESC, run_id DESC;

CREATE INDEX newest_runs_case ON newest_runs (workflow, case_id);

-- A case is finished once its case seal is sealed: it never runs again, its
-- reads stop counting, and it exists whatever its sources say. The seal holds
-- the case's result, the output of the run that finished it, and the input it
-- ran on. A retained child's result expires at `expires_at`, and the case
-- stays finished until maintenance archives it.
CREATE VIEW finished AS
SELECT workflow, case_id, run_id, output, input, at, expires_at
FROM seal_state
WHERE scope = '' AND state = 'sealed';

-- The newest done run of each case, alive or not. Two runtimes can record one
-- version twice. The larger run_id is the newer, here and everywhere a newest
-- run is chosen. Its output is the case's outcome.
CREATE VIEW latest_done AS
SELECT DISTINCT ON (workflow, case_id) *
FROM runs
WHERE status = 'done'
ORDER BY workflow, case_id, version DESC, run_id DESC;

-- The run each case is decided on, alive or not: the newer of its newest done
-- run and its newest run accepted as a timed wait (`accepted`, scope '').
CREATE VIEW base_runs AS
SELECT DISTINCT ON (r.workflow, r.case_id) r.*
FROM runs r
WHERE r.status = 'done'
   OR EXISTS (SELECT FROM accepted a WHERE a.run_id = r.run_id AND a.scope = '')
ORDER BY r.workflow, r.case_id, r.version DESC, r.run_id DESC;

-- The runs whose declarations and reaches a case owns: its newest run, and
-- while that one is not done, every run since its base run, that one
-- included. A done newest run, and a timed wait once accepted, withdraws what
-- it omits. `held` marks every run but a newest run that did not fail: what
-- only held runs declare or reach is held, owned but not to be admitted.
-- The older runs join `open_windows`, the version each case not done owns
-- runs from, so a new pending run on the same base changes only the rows of
-- the runs it replaces as newest. A run ID names one run: the invoker mints
-- each as a UUID.
CREATE VIEW open_windows AS
SELECT n.workflow, n.case_id, coalesce(b.version, 0) AS since
FROM newest_runs n
LEFT JOIN base_runs b ON b.workflow = n.workflow AND b.case_id = n.case_id
WHERE n.status <> 'done';

CREATE VIEW owning_runs AS
SELECT workflow, case_id, run_id, version, status = 'failed' AS held
FROM newest_runs
UNION ALL
SELECT r.workflow, r.case_id, r.run_id, r.version, true
FROM runs r
JOIN open_windows w ON w.workflow = r.workflow AND w.case_id = r.case_id
WHERE r.version >= w.since
  AND NOT EXISTS (SELECT FROM newest_runs n WHERE n.run_id = r.run_id);

-- Indexed so the views that read it share one dataflow of it.
CREATE INDEX owning_runs_case ON owning_runs (workflow, case_id);

-- Each step and iteration scope a run or seal names, with itself and every
-- scope it is nested in (`a/b/c` is under `a/b` and `a`), by scope name. The
-- views below find what lies in a scope by joining it here rather than by
-- matching prefixes across a case's rows. A scope name recurs in every run
-- that reaches it, so a new run adds rows only for a scope never named.
CREATE VIEW scope_prefixes AS
WITH MUTUALLY RECURSIVE
    p (scope text, ancestor text) AS (
        SELECT scope, scope
        FROM (SELECT scope FROM intents WHERE scope IS NOT NULL
              UNION
              SELECT scope FROM seal_state WHERE scope <> '' AND scope NOT LIKE 'timer:%') n
        UNION
        SELECT scope, regexp_replace(ancestor, '/[^/]*$', '')
        FROM p
        WHERE ancestor LIKE '%/%'
    )
SELECT scope, ancestor FROM p;

CREATE INDEX scope_prefixes_scope ON scope_prefixes (scope);

-- Step and iteration seals an automatic undo voided: the scope, or a sealed
-- scope under it, declared in the run that sealed it an effect that an
-- `undo:` case compensated. A voided seal stays, so the scope
-- never runs again under its name, and its `sealed:` key says `voided`: a run
-- that reaches it again runs it afresh under its next generation. An effect
-- undone by `ctx.undo()` voids nothing.
CREATE VIEW voided AS
SELECT DISTINCT s.workflow, s.case_id, s.scope
FROM seal_state s
JOIN seal_state t ON t.workflow = s.workflow AND t.case_id = s.case_id AND t.state = 'sealed'
JOIN scope_prefixes ts ON ts.scope = t.scope AND ts.ancestor = s.scope
JOIN intents i ON i.run_id = t.run_id AND i.kind = 'effect'
JOIN scope_prefixes it ON it.scope = i.scope AND it.ancestor = t.scope
JOIN effect_state c ON c.effect_id = i.ref AND c.state = 'compensated'
JOIN effect_state u ON u.compensates = c.effect_id AND u.state = 'confirmed'
WHERE s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
  AND u.workflow LIKE 'undo:%';

-- The sealed iterations of the loops of `ctx.loop` and `ctx.each`, with their
-- loop (the scope without its index, generation suffix included), their index
-- and their loop's `checkpoint:` key. `loop_voided` marks every iteration of
-- a loop one of whose iterations an automatic undo voided.
CREATE VIEW loop_seals AS
WITH iterations AS (
    SELECT workflow, case_id, scope, run_id, output, input, at, m[1] AS loop, m[2]::int AS idx
    FROM (SELECT workflow, case_id, scope, run_id, output, input, at,
                 regexp_match(scope, '^((?:loop|each):[^/]*):([0-9]+)$') AS m
          FROM seal_state
          WHERE state = 'sealed' AND (scope LIKE 'loop:%' OR scope LIKE 'each:%')) s
    WHERE m IS NOT NULL
)
SELECT i.workflow, i.case_id, i.scope, i.run_id, i.output, i.input, i.at, i.loop, i.idx,
       'checkpoint:' || ESC(i.workflow) || '/' || ESC(i.case_id) || '/' || ESC(i.loop) AS key,
       v.loop IS NOT NULL AS loop_voided
FROM iterations i
LEFT JOIN (SELECT DISTINCT t.workflow, t.case_id, t.loop
           FROM iterations t
           JOIN voided x ON x.workflow = t.workflow AND x.case_id = t.case_id AND x.scope = t.scope) v
       ON v.workflow = i.workflow AND v.case_id = i.case_id AND v.loop = i.loop;

-- Indexed so `reached` and `current` share one dataflow of it.
CREATE INDEX loop_seals_key ON loop_seals (key);

-- The `sealed:` and `checkpoint:` keys each case's owning runs read: the
-- roots of what the case reaches. `held` when only held runs read the key.
-- `reach_roots` drops `held`, so a run's held flag changing leaves the reach
-- computed from the roots as it was.
CREATE VIEW owner_keys AS
SELECT o.workflow, o.case_id, i.key, bool_and(o.held) AS held
FROM owning_runs o
JOIN intents i ON i.run_id = o.run_id AND i.kind = 'read'
              AND (i.key LIKE 'sealed:%' OR i.key LIKE 'checkpoint:%')
GROUP BY o.workflow, o.case_id, i.key;

CREATE INDEX owner_keys_key ON owner_keys (workflow, case_id, key);

CREATE VIEW reach_roots AS
SELECT DISTINCT workflow, case_id, key FROM owner_keys;

-- The sealed steps and iterations each case reaches from each root, each with
-- the run that sealed it. A scope is reached when its root is its `sealed:`
-- key, when it is an iteration of a loop whose root is its `checkpoint:` key
-- and none of whose iterations was voided, when the run that sealed a reached
-- scope read the key of a scope under it, or when it is the iteration before a
-- reached iteration (the `prev` its seal names). A voided seal is never
-- reached. `via` is the scope whose key the owning run read, or the iteration
-- itself for a checkpoint. An iteration reached through its checkpoint is not
-- `chained`: its loop's iterations are all reached directly, so following
-- `prev` from each would only add a row per pair of iterations. The explicit
-- `LIKE` keeps every other read out of its arrangements.
CREATE VIEW reach_paths AS
WITH MUTUALLY RECURSIVE
    seal (workflow text, case_id text, scope text, run_id text, prev text, key text) AS (
        SELECT s.workflow, s.case_id, s.scope, s.run_id, s.input ->> 'prev',
               'sealed:' || ESC(s.workflow) || '/' || ESC(s.case_id) || '/' || ESC(s.scope)
        FROM seal_state s
        WHERE s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
          AND NOT EXISTS (SELECT FROM voided v
                          WHERE v.workflow = s.workflow AND v.case_id = s.case_id AND v.scope = s.scope)
    ),
    reach (workflow text, case_id text, scope text, run_id text, root text, via text, chained bool) AS (
        SELECT s.workflow, s.case_id, s.scope, s.run_id, s.key, s.scope, true
        FROM seal s
        JOIN reach_roots k ON k.workflow = s.workflow AND k.case_id = s.case_id AND k.key = s.key
        UNION
        SELECT l.workflow, l.case_id, l.scope, l.run_id, l.key, l.scope, false
        FROM loop_seals l
        JOIN reach_roots k ON k.workflow = l.workflow AND k.case_id = l.case_id AND k.key = l.key
        WHERE NOT l.loop_voided
        UNION
        SELECT t.workflow, t.case_id, t.scope, t.run_id, r.root, r.via, true
        FROM reach r
        JOIN intents i ON i.run_id = r.run_id AND i.kind = 'read' AND i.key LIKE 'sealed:%'
        JOIN scope_prefixes u ON u.scope = i.scope AND u.ancestor = r.scope AND u.scope <> u.ancestor
        JOIN seal t ON t.workflow = r.workflow AND t.case_id = r.case_id AND t.key = i.key
        UNION
        SELECT t.workflow, t.case_id, t.scope, t.run_id, r.root, r.via, true
        FROM reach r
        JOIN seal p ON p.workflow = r.workflow AND p.case_id = r.case_id AND p.scope = r.scope
        JOIN seal t ON t.workflow = r.workflow AND t.case_id = r.case_id AND t.scope = p.prev
        WHERE r.chained
    )
SELECT workflow, case_id, scope, run_id, root, via FROM reach;

-- Indexed so `reached` and `reached_membership` share one dataflow of it.
CREATE INDEX reach_paths_root ON reach_paths (workflow, case_id, root);

-- The sealed steps and iterations each case reaches, each with the run that
-- sealed it, whatever owning run reaches it.
CREATE VIEW reached_membership AS
SELECT DISTINCT workflow, case_id, scope, run_id FROM reach_paths;

CREATE INDEX reached_membership_run ON reached_membership (run_id);

-- The sealed steps and iterations each case reaches, with the run that sealed
-- each. A scope only held runs reach is `held`; `via` is the first of the
-- scopes it is reached through.
CREATE VIEW reached AS
SELECT DISTINCT ON (p.workflow, p.case_id, p.scope) p.workflow, p.case_id, p.scope, p.run_id, k.held, p.via
FROM reach_paths p
JOIN owner_keys k ON k.workflow = p.workflow AND k.case_id = p.case_id AND k.key = p.root
ORDER BY p.workflow, p.case_id, p.scope, k.held, p.via;

-- Indexed so the views that read it share one dataflow of it.
CREATE INDEX reached_case ON reached (workflow, case_id);

-- What each case declares, effects and children, alive or not: what its
-- owning runs declare outside sealed steps and iterations, held when only held
-- runs declare it, and what the sealed steps and iterations it reaches
-- declared in the runs that sealed them (`via` names the scope the reach
-- starts from). A held declaration keeps its effect owned and its child
-- alive, but its effect may not be admitted.
CREATE VIEW declarations AS
SELECT DISTINCT ON (workflow, case_id, kind, key) workflow, case_id, run_id, kind, key, ref, val, held, via
FROM (
    SELECT o.workflow, o.case_id, i.run_id, i.kind, i.key, i.ref, i.val, o.held, NULL::text AS via, o.version
    FROM owning_runs o
    JOIN intents i ON i.run_id = o.run_id AND i.kind IN ('effect', 'child')
    WHERE NOT EXISTS (SELECT FROM scope_prefixes p
                      JOIN seal_state s ON s.scope = p.ancestor
                      WHERE p.scope = i.scope AND s.workflow = o.workflow AND s.case_id = o.case_id
                        AND s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%')
    UNION ALL
    SELECT r.workflow, r.case_id, i.run_id, i.kind, i.key, i.ref, i.val, r.held, r.via, 0
    FROM reached r
    JOIN intents i ON i.run_id = r.run_id AND i.kind IN ('effect', 'child')
    JOIN scope_prefixes p ON p.scope = i.scope AND p.ancestor = r.scope
) x
ORDER BY workflow, case_id, kind, key, held, version DESC, run_id DESC;

-- The cases whose runs declared each effect, from `declared`, which keeps
-- them after maintenance deletes the runs. Undo order and the undo wait read it.
CREATE VIEW effect_declarers AS
SELECT DISTINCT ref AS effect_id, workflow, case_id
FROM declared
WHERE kind = 'effect';

-- The effects a finished parent keeps: what the base run of each child its
-- sealed run declares still declares. An effect the child withdraws by a
-- later accepted run is no longer kept. A child stopped or departed after the
-- parent ended keeps what its base run declares.
CREATE VIEW kept_by_parent AS
SELECT DISTINCT i.ref AS effect_id
FROM declarations p
JOIN finished f ON f.workflow = p.workflow AND f.case_id = p.case_id
JOIN base_runs l ON l.workflow = p.val ->> 'workflow' AND l.case_id = p.val ->> 'case_id'
JOIN intents i ON i.run_id = l.run_id AND i.kind = 'effect'
WHERE p.kind = 'child';

-- A case exists while some relation says it does: an open stay of a row of a
-- case relation, a `start` fact, or a child declaration, held or not, of a
-- live case. Check and undo workflows get their cases from effects. A case
-- that ended with `ctx.end` (finished) exists whatever its sources say, so
-- its effects stay owned and are never undone. A stopped case (a `stop`
-- fact) that did not finish never exists, so neither do the children only it
-- declares. `found` is recursive because a child exists only while its
-- parent does. When several sources name one case, a source other than the
-- seal wins, then the root (no parent), then the smallest parent and input.
--
-- `orphaned` holds the effects past the gate that no live case declares or
-- holds. An effect that compensates another, that is committed, that
-- maintenance retired, or that a finished parent keeps (`kept_by_parent`), is
-- never orphaned. An orphan whose action declares an
-- undo gets a case of `undo:<action>`, keyed by its effect ID, once it is
-- confirmed: the case declares the undo. Orphans one case declared are undone
-- newest confirmed first: an orphan waits while a related orphan with an undo
-- is in flight, or confirmed later and not yet compensated. An orphan that a
-- live case replaces with other args under its key, of an action that
-- declares an update, is updated by its replacement instead (`updates`), and
-- one an admitted update replaces gets no undo case.
CREATE VIEW cases AS
WITH MUTUALLY RECURSIVE
    sourced (workflow text, case_id text, input jsonb, parent_workflow text, parent_case text,
             by_seal bool) AS (
        SELECT workflow, case_id, NULL::jsonb, NULL::text, NULL::text, false
        FROM open_stays
        UNION
/*@CHECK_ARMS@*/
        SELECT 'undo:' || o.action, o.effect_id,
               jsonb_build_object('effect_id', o.effect_id, 'args', o.args, 'result', o.result),
               NULL::text, NULL::text, false
        FROM orphaned o
        WHERE o.state = 'confirmed'
          AND EXISTS (SELECT FROM undo_actions u WHERE u.action = o.action)
          AND NOT EXISTS (SELECT FROM update_admitted x WHERE x.replaces = o.effect_id)
          AND NOT EXISTS (SELECT FROM declarations d
                          JOIN found c ON c.workflow = d.workflow AND c.case_id = d.case_id
                          JOIN update_actions ua ON ua.action = o.action
                          WHERE d.kind = 'effect' AND d.ref <> o.effect_id
                            AND d.val ->> 'action' = o.action AND d.val ->> 'key' = o.key)
          AND NOT EXISTS (
              SELECT FROM orphaned n
              JOIN effect_declarers dn ON dn.effect_id = n.effect_id
              JOIN effect_declarers de ON de.effect_id = o.effect_id AND de.workflow = dn.workflow
                                      AND de.case_id = dn.case_id
              WHERE n.effect_id <> o.effect_id
                AND EXISTS (SELECT FROM undo_actions u WHERE u.action = n.action)
                AND (n.state <> 'confirmed' OR n.at > o.at OR (n.at = o.at AND n.effect_id > o.effect_id)))
        UNION
        SELECT workflow, case_id, payload, NULL, NULL, false
        FROM facts
        WHERE kind = 'start'
        UNION
        SELECT DISTINCT d.val ->> 'workflow', d.val ->> 'case_id', d.val -> 'input', d.workflow, d.case_id, false
        FROM declarations d
        JOIN found c ON c.workflow = d.workflow AND c.case_id = d.case_id
        WHERE d.kind = 'child'
        UNION
        SELECT workflow, case_id, NULL::jsonb, NULL::text, NULL::text, true
        FROM finished
    ),
    found (workflow text, case_id text, input jsonb, parent_workflow text, parent_case text, by_seal bool) AS (
        SELECT *
        FROM sourced s
        WHERE NOT EXISTS (SELECT FROM facts x
                          WHERE x.kind = 'stop' AND x.workflow = s.workflow AND x.case_id = s.case_id)
           OR EXISTS (SELECT FROM finished f WHERE f.workflow = s.workflow AND f.case_id = s.case_id)
    ),
    orphaned (effect_id text, action text, key text, args jsonb, state text, result jsonb, at mz_timestamp) AS (
        SELECT s.effect_id, s.action, s.key, s.args, s.state, s.result, s.at
        FROM effect_state s
        WHERE s.state IN ('admitted', 'attempting', 'confirmed') AND s.compensates IS NULL
          AND s.retired IS NOT TRUE
          AND NOT EXISTS (SELECT FROM committed m WHERE m.effect_id = s.effect_id)
          AND NOT EXISTS (SELECT FROM kept_by_parent k WHERE k.effect_id = s.effect_id)
          AND NOT EXISTS (SELECT FROM declarations d
                          JOIN found c ON c.workflow = d.workflow AND c.case_id = d.case_id
                          WHERE d.kind = 'effect' AND d.ref = s.effect_id)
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
        WHERE c.parent_case IS NOT NULL AND a.depth < 64
    )
SELECT * FROM anc;

-- The newest run of each live case, whatever its status.
CREATE VIEW latest AS
SELECT r.workflow, r.case_id, r.run_id, r.version, r.status, r.finished, r.output, r.error, r.reason, r.suspended_on,
       r.read_at, r.at, r.code_version, r.sleeps_until
FROM newest_runs n
JOIN runs r ON r.run_id = n.run_id
JOIN cases c ON c.workflow = n.workflow AND c.case_id = n.case_id;

-- The declarations of live cases: what each live case owns.
CREATE VIEW owned AS
SELECT d.*
FROM declarations d
JOIN cases c ON c.workflow = d.workflow AND c.case_id = d.case_id;

-- What the latest run of each live case wants, and the effects of the sealed
-- steps and iterations the case reaches (`fixed`, as the runs that sealed
-- them declared them). Reads count until the case finishes, failed runs
-- included, except reads made in a sealed step or iteration. Effects and
-- children count for done and pending runs, those made in a sealed scope
-- through the scope.
CREATE VIEW live_intents AS
SELECT i.*, l.workflow, l.case_id, l.version, false AS fixed
FROM intents i
JOIN latest l USING (run_id)
WHERE ((i.kind = 'read'
        AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = l.workflow AND f.case_id = l.case_id))
       OR (i.kind <> 'read' AND l.status IN ('done', 'pending')))
  AND NOT EXISTS (SELECT FROM scope_prefixes p
                  JOIN seal_state s ON s.scope = p.ancestor
                  WHERE p.scope = i.scope AND s.workflow = l.workflow AND s.case_id = l.case_id
                    AND s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%')
UNION ALL
SELECT i.*, r.workflow, r.case_id, 0, true
FROM reached_membership r
JOIN cases c ON c.workflow = r.workflow AND c.case_id = r.case_id
JOIN intents i ON i.run_id = r.run_id AND i.kind = 'effect'
JOIN scope_prefixes p ON p.scope = i.scope AND p.ancestor = r.scope;

CREATE VIEW latest_results AS
SELECT DISTINCT ON (fingerprint) *
FROM results
ORDER BY fingerprint, at DESC;
