-- Which cases exist, their ancestry, and each case's latest run and the intents
-- it declared.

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

-- Every runtime that reserves or holds each (action, key): its head for an
-- effect, unless that head is `released` or the effect was compensated. The
-- admission recheck reads it: a reservation stands only when no other effect,
-- and no other runtime, appears here for its key.
CREATE VIEW key_holders AS
SELECT h.action, h.key, h.effect_id, h.owner, h.state, h.at
FROM outbox_heads h
WHERE h.state NOT IN ('released', 'compensated')
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = h.effect_id AND s.state = 'compensated');

CREATE INDEX key_holders_action_key ON key_holders (action, key);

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
-- run is chosen.
CREATE VIEW latest_done AS
SELECT DISTINCT ON (workflow, case_id) *
FROM runs
WHERE status = 'done'
ORDER BY workflow, case_id, version DESC, run_id DESC;

-- The runs whose declarations and reaches a case owns: its newest run, and
-- while that one is not done, every run since its newest done run, that one
-- included. A done newest run withdraws what it omits. `held` marks every run
-- but a newest run that did not fail: what only held runs declare or reach is
-- held, owned but not to be admitted.
CREATE VIEW owning_runs AS
SELECT n.workflow, n.case_id, r.run_id, r.version, NOT (r.run_id = n.run_id AND n.status <> 'failed') AS held
FROM (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, run_id, status, version
      FROM runs
      ORDER BY workflow, case_id, version DESC, run_id DESC) n
JOIN runs r ON r.workflow = n.workflow AND r.case_id = n.case_id
LEFT JOIN latest_done d ON d.workflow = n.workflow AND d.case_id = n.case_id
WHERE r.run_id = n.run_id
   OR (n.status <> 'done' AND r.version >= coalesce(d.version, 0));

-- Indexed so the views that read it share one dataflow of it.
CREATE INDEX owning_runs_case ON owning_runs (workflow, case_id);

-- Step and iteration seals an automatic undo voided: the scope, or a sealed
-- scope under it, declared in the run that sealed it an effect that an
-- `undo:` or `revisit:` case compensated. A voided seal stays, so the scope
-- never runs again under its name, and its `sealed:` key says `voided`: a run
-- that reaches it again runs it afresh under its next generation. An effect
-- undone by `ctx.undo()` voids nothing.
CREATE VIEW voided AS
SELECT DISTINCT s.workflow, s.case_id, s.scope
FROM seal_state s
JOIN seal_state t ON t.workflow = s.workflow AND t.case_id = s.case_id AND t.state = 'sealed'
                 AND (t.scope = s.scope OR substr(t.scope, 1, length(s.scope) + 1) = s.scope || '/')
JOIN intents i ON i.run_id = t.run_id AND i.kind = 'effect'
              AND (i.scope = t.scope OR substr(i.scope, 1, length(t.scope) + 1) = t.scope || '/')
JOIN effect_state c ON c.effect_id = i.ref AND c.state = 'compensated'
JOIN effect_state u ON u.compensates = c.effect_id AND u.state = 'confirmed'
WHERE s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
  AND (u.workflow LIKE 'undo:%' OR u.workflow LIKE 'revisit:%');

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

-- The sealed steps and iterations each case reaches, each with the run that
-- sealed it. A scope is reached when an owning run read its `sealed:` key,
-- when it is an iteration of a loop whose `checkpoint:` key an owning run read
-- and none of whose iterations was voided, when the run that sealed a reached
-- scope read the key of a scope under it, or when it is the iteration before a
-- reached iteration (the `prev` its seal names). A voided seal is never
-- reached. A scope only held runs reach is `held`. `via` is the scope whose
-- key the owning run read, or the iteration itself for a checkpoint. An
-- iteration reached through its checkpoint is not `chained`: its loop's
-- iterations are all reached directly, so following `prev` from each would
-- only add a row per pair of iterations. The explicit `LIKE` keeps every other
-- read out of its arrangements.
CREATE VIEW reached AS
WITH MUTUALLY RECURSIVE
    seal (workflow text, case_id text, scope text, run_id text, prev text, key text) AS (
        SELECT s.workflow, s.case_id, s.scope, s.run_id, s.input ->> 'prev',
               'sealed:' || ESC(s.workflow) || '/' || ESC(s.case_id) || '/' || ESC(s.scope)
        FROM seal_state s
        WHERE s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
          AND NOT EXISTS (SELECT FROM voided v
                          WHERE v.workflow = s.workflow AND v.case_id = s.case_id AND v.scope = s.scope)
    ),
    reach (workflow text, case_id text, scope text, run_id text, held bool, via text, chained bool) AS (
        SELECT s.workflow, s.case_id, s.scope, s.run_id, o.held, s.scope, true
        FROM seal s
        JOIN owning_runs o ON o.workflow = s.workflow AND o.case_id = s.case_id
        JOIN intents i ON i.run_id = o.run_id AND i.kind = 'read' AND i.key LIKE 'sealed:%' AND i.key = s.key
        UNION
        SELECT l.workflow, l.case_id, l.scope, l.run_id, c.held, l.scope, false
        FROM loop_seals l
        JOIN (SELECT DISTINCT o.workflow, o.case_id, o.held, i.key
              FROM owning_runs o
              JOIN intents i ON i.run_id = o.run_id AND i.kind = 'read' AND i.key LIKE 'checkpoint:%') c
          ON c.workflow = l.workflow AND c.case_id = l.case_id AND c.key = l.key
        WHERE NOT l.loop_voided
        UNION
        SELECT t.workflow, t.case_id, t.scope, t.run_id, r.held, r.via, true
        FROM reach r
        JOIN intents i ON i.run_id = r.run_id AND i.kind = 'read' AND i.key LIKE 'sealed:%'
                      AND substr(i.scope, 1, length(r.scope) + 1) = r.scope || '/'
        JOIN seal t ON t.workflow = r.workflow AND t.case_id = r.case_id AND t.key = i.key
        UNION
        SELECT t.workflow, t.case_id, t.scope, t.run_id, r.held, r.via, true
        FROM reach r
        JOIN seal p ON p.workflow = r.workflow AND p.case_id = r.case_id AND p.scope = r.scope
        JOIN seal t ON t.workflow = r.workflow AND t.case_id = r.case_id AND t.scope = p.prev
        WHERE r.chained
    )
SELECT DISTINCT ON (workflow, case_id, scope) workflow, case_id, scope, run_id, held, via
FROM reach
ORDER BY workflow, case_id, scope, held, via;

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
    WHERE NOT EXISTS (SELECT FROM seal_state s
                      WHERE s.workflow = o.workflow AND s.case_id = o.case_id AND s.state = 'sealed'
                        AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
                        AND (i.scope = s.scope OR substr(i.scope, 1, length(s.scope) + 1) = s.scope || '/'))
    UNION ALL
    SELECT r.workflow, r.case_id, i.run_id, i.kind, i.key, i.ref, i.val, r.held, r.via, 0
    FROM reached r
    JOIN intents i ON i.run_id = r.run_id AND i.kind IN ('effect', 'child')
                  AND (i.scope = r.scope OR substr(i.scope, 1, length(r.scope) + 1) = r.scope || '/')
) x
ORDER BY workflow, case_id, kind, key, held, version DESC, run_id DESC;

-- The cases whose runs declared each effect. Undo order reads it.
CREATE VIEW effect_declarers AS
SELECT DISTINCT i.ref AS effect_id, r.workflow, r.case_id
FROM intents i
JOIN runs r ON r.run_id = i.run_id
WHERE i.kind = 'effect';

-- A case exists while some relation says it does: a row of a declared case
-- relation (generated arms), a `start` fact, or a child declaration, held
-- or not, of a live case. Check, handler and undo workflows get their cases
-- from effects. A finished case exists whatever its sources say, so its
-- effects stay owned. A cancelled case (a `cancel` fact) never exists, sealed
-- or not, so neither do the children only it declares. `found` is recursive
-- because a child exists only while its parent does. When several sources
-- name one case, a source other than the seal wins, then the root (no
-- parent), then the smallest parent and input.
--
-- `orphaned` holds the effects past the gate that no live case declares or
-- holds. An effect that compensates another, or that maintenance retired, is
-- never orphaned. An orphan
-- whose action declares an undo gets a case of `undo:<action>`, keyed by its
-- effect ID, once it is confirmed: the case declares the undo. Orphans one
-- case declared are undone newest confirmed first: an orphan waits while a
-- related orphan with an undo is in flight, or confirmed later and not yet
-- compensated. Every other orphan goes to its workflow's revisit handler,
-- when it has one.
CREATE VIEW cases AS
WITH MUTUALLY RECURSIVE
    sourced (workflow text, case_id text, input jsonb, parent_workflow text, parent_case text,
             by_seal bool) AS (
/*@CASE_ARMS@*/
/*@CHECK_ARMS@*/
        -- The handler of <wf>: a case of <wf> that once declared an orphan
        -- whose action has no undo.
        SELECT o.handler, o.case_id,
               jsonb_build_object('effects', jsonb_agg(
                   jsonb_build_object('effect_id', o.effect_id, 'action', o.action, 'args', o.args,
                                      'state', o.state) ORDER BY o.effect_id)),
               NULL::text, NULL::text, false
        FROM (SELECT DISTINCT h.handler, x.case_id, s.effect_id, s.action, s.args, s.state
              FROM orphaned s
              JOIN effect_declarers x ON x.effect_id = s.effect_id
              JOIN revisit_handlers h ON h.workflow = x.workflow
              WHERE NOT EXISTS (SELECT FROM undo_actions u WHERE u.action = s.action)) o
        GROUP BY o.handler, o.case_id
        UNION
        SELECT 'undo:' || o.action, o.effect_id,
               jsonb_build_object('effect_id', o.effect_id, 'args', o.args, 'result', o.result),
               NULL::text, NULL::text, false
        FROM orphaned o
        WHERE o.state = 'confirmed'
          AND EXISTS (SELECT FROM undo_actions u WHERE u.action = o.action)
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
                          WHERE x.kind = 'cancel' AND x.workflow = s.workflow AND x.case_id = s.case_id)
    ),
    orphaned (effect_id text, action text, args jsonb, state text, result jsonb, at mz_timestamp) AS (
        SELECT s.effect_id, s.action, s.args, s.state, s.result, s.at
        FROM effect_state s
        WHERE s.state IN ('admitted', 'attempting', 'confirmed') AND s.compensates IS NULL
          AND s.retired IS NOT TRUE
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
SELECT r.*
FROM (
    SELECT DISTINCT ON (workflow, case_id) *
    FROM runs
    ORDER BY workflow, case_id, version DESC, run_id DESC
) r
JOIN cases c USING (workflow, case_id);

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
  AND NOT EXISTS (SELECT FROM seal_state s
                  WHERE s.workflow = l.workflow AND s.case_id = l.case_id AND s.state = 'sealed'
                    AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
                    AND (i.scope = s.scope OR substr(i.scope, 1, length(s.scope) + 1) = s.scope || '/'))
UNION ALL
SELECT i.*, r.workflow, r.case_id, 0, true
FROM reached r
JOIN cases c ON c.workflow = r.workflow AND c.case_id = r.case_id
JOIN intents i ON i.run_id = r.run_id AND i.kind = 'effect'
              AND (i.scope = r.scope OR substr(i.scope, 1, length(r.scope) + 1) = r.scope || '/');

CREATE VIEW latest_results AS
SELECT DISTINCT ON (fingerprint) *
FROM results
ORDER BY fingerprint, at DESC;
