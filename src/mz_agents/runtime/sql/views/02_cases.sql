-- Which cases exist, their ancestry, and each (case, step)'s latest run and the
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
-- ordered by how far along their state is. Scope '' is a case seal, `step`
-- the seal of a case of a derived workflow, `timer:<key>` a deadline.
CREATE VIEW seal_state AS
SELECT DISTINCT ON (workflow, case_id, scope) *
FROM seals
ORDER BY workflow, case_id, scope, state = 'sealed' DESC, at DESC, CASE state WHEN 'reserved' THEN 0 ELSE 1 END DESC;

CREATE INDEX seal_state_case ON seal_state (workflow, case_id);

-- A case is finished once its case or step seal is sealed: it never runs
-- again, and its reads stop counting. The seal holds the case's result, the
-- output of the run that finished it, and the input it ran on. A case seal
-- (scope '') is permanent: the case exists whatever its sources say. A step
-- seal (scope `step`) holds only while some live case declares the child,
-- held declarations included. Once none does, the child leaves `cases`, and
-- its effects are orphans.
CREATE VIEW finished AS
SELECT workflow, case_id, scope, run_id, output, input, at
FROM seal_state
WHERE scope IN ('', 'step') AND state = 'sealed';

-- The newest done run of each (case, step), cases alive or not. Two runtimes
-- can record one version twice. The larger run_id is the newer, here and
-- everywhere a newest run is chosen.
CREATE VIEW latest_done AS
SELECT DISTINCT ON (workflow, case_id, step) *
FROM runs
WHERE status = 'done'
ORDER BY workflow, case_id, step, version DESC, run_id DESC;

-- What each (case, step) declares, effects and children, cases alive or not.
-- A done newest run declares exactly its own intents: it withdraws what it
-- omits. A pending newest run declares its own intents, and holds (`held`) the
-- intents of every run since the newest done run, that one included, that it
-- omits. A failed newest run holds all of them, its own included. A held
-- declaration keeps its effect owned and its child alive, but may not commit.
CREATE VIEW declarations AS
SELECT DISTINCT ON (workflow, case_id, step, kind, key) workflow, case_id, step, run_id, kind, key, ref, val, held
FROM (
    SELECT n.workflow, n.case_id, n.step, i.run_id, i.kind, i.key, i.ref, i.val,
           NOT (r.run_id = n.run_id AND n.status <> 'failed') AS held, r.version
    FROM (SELECT DISTINCT ON (workflow, case_id, step) workflow, case_id, step, run_id, status, version
          FROM runs
          ORDER BY workflow, case_id, step, version DESC, run_id DESC) n
    JOIN runs r ON r.workflow = n.workflow AND r.case_id = n.case_id AND r.step = n.step
    JOIN intents i ON i.run_id = r.run_id AND i.kind IN ('effect', 'child')
    LEFT JOIN latest_done d ON d.workflow = n.workflow AND d.case_id = n.case_id AND d.step = n.step
    WHERE r.run_id = n.run_id
       OR (n.status <> 'done' AND r.version >= coalesce(d.version, 0))
) x
ORDER BY workflow, case_id, step, kind, key, held, version DESC, run_id DESC;

-- Step seals an automatic undo voided: the step or iteration, or a step or
-- iteration under it, declared an effect that an `undo:` or `revisit:` case
-- compensated. A voided case stays finished, so it never runs again, and its
-- `result:case:` key says `voided`: a parent that reaches the step again runs
-- a fresh case of it. An effect undone by `ctx.undo()` voids nothing.
CREATE VIEW voided AS
WITH MUTUALLY RECURSIVE
    void (workflow text, case_id text) AS (
        SELECT f.workflow, f.case_id
        FROM finished f
        JOIN declarations d ON d.workflow = f.workflow AND d.case_id = f.case_id AND d.kind = 'effect'
        JOIN effect_state s ON s.effect_id = d.ref AND s.state = 'compensated'
        JOIN effect_state u ON u.compensates = s.effect_id AND u.state = 'confirmed'
        WHERE f.scope = 'step' AND (u.workflow LIKE 'undo:%' OR u.workflow LIKE 'revisit:%')
        UNION
        SELECT f.workflow, f.case_id
        FROM finished f
        JOIN declarations d ON d.workflow = f.workflow AND d.case_id = f.case_id AND d.kind = 'child'
        JOIN void v ON v.workflow = d.val ->> 'workflow' AND v.case_id = d.val ->> 'case_id'
        WHERE f.scope = 'step'
    )
SELECT * FROM void;

-- The cases that declared each effect, with the user workflow each belongs to:
-- a step or iteration case belongs to the workflow it is derived from. Undo
-- order reads it.
CREATE VIEW effect_declarers AS
SELECT DISTINCT i.ref AS effect_id, coalesce(d.parent, r.workflow) AS root, r.workflow, r.case_id
FROM intents i
JOIN runs r ON r.run_id = i.run_id
LEFT JOIN derived_workflows d ON d.workflow = r.workflow
WHERE i.kind = 'effect';

-- A case exists while some relation says it does: a row of a declared case
-- relation (generated arms), a row of `started`, or a child declaration, held
-- or not, of a live case. Check, handler and undo workflows get their cases
-- from effects. A finished case exists whatever its sources say, so its
-- effects stay owned. A cancelled case (a `cancels` row) never exists, sealed
-- or not, so neither do the children only it declares. `found` is recursive
-- because a child exists only while its parent does. When several sources
-- name one case, a source other than the seal wins, then the root (no
-- parent), then the smallest parent and input. Only a case seal makes a case
-- exist: a step-sealed child exists while it is declared.
--
-- `orphaned` holds the effects past the gate that no live case declares or
-- holds. An effect that compensates another is never orphaned. An orphan
-- whose action declares an undo gets a case of `undo:<action>`, keyed by its
-- effect ID, once it is confirmed: the case declares the undo. Orphans of one
-- case, or of a case and the steps and iterations under it, are undone newest
-- confirmed first: an orphan waits while a related orphan with an undo is in
-- flight, or confirmed later and not yet compensated. Every other orphan goes
-- to its workflow's revisit handler, when it has one.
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
              JOIN effect_declarers de ON de.effect_id = o.effect_id AND de.root = dn.root
              WHERE n.effect_id <> o.effect_id
                AND EXISTS (SELECT FROM undo_actions u WHERE u.action = n.action)
                AND (n.state <> 'confirmed' OR n.at > o.at OR (n.at = o.at AND n.effect_id > o.effect_id))
                AND (dn.case_id = de.case_id
                     OR substr(dn.case_id, 1, length(de.case_id) + 1) = de.case_id || '/'
                     OR substr(de.case_id, 1, length(dn.case_id) + 1) = dn.case_id || '/'))
        UNION
        SELECT workflow, case_id, input, NULL, NULL, false
        FROM started
        UNION
        SELECT DISTINCT d.val ->> 'workflow', d.val ->> 'case_id', d.val -> 'input', d.workflow, d.case_id, false
        FROM declarations d
        JOIN found c ON c.workflow = d.workflow AND c.case_id = d.case_id
        WHERE d.kind = 'child'
        UNION
        SELECT workflow, case_id, NULL::jsonb, NULL::text, NULL::text, true
        FROM finished
        WHERE scope = ''
    ),
    found (workflow text, case_id text, input jsonb, parent_workflow text, parent_case text, by_seal bool) AS (
        SELECT *
        FROM sourced s
        WHERE NOT EXISTS (SELECT FROM cancels x WHERE x.workflow = s.workflow AND x.case_id = s.case_id)
    ),
    orphaned (effect_id text, action text, args jsonb, state text, result jsonb, at mz_timestamp) AS (
        SELECT s.effect_id, s.action, s.args, s.state, s.result, s.at
        FROM effect_state s
        WHERE s.state IN ('admitted', 'attempting', 'confirmed') AND s.compensates IS NULL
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

-- The newest run of each (case, step) of a live case, whatever its status.
CREATE VIEW latest AS
SELECT r.*
FROM (
    SELECT DISTINCT ON (workflow, case_id, step) *
    FROM runs
    ORDER BY workflow, case_id, step, version DESC, run_id DESC
) r
JOIN cases c USING (workflow, case_id);

-- The declarations of live cases: what each live (case, step) owns.
CREATE VIEW owned AS
SELECT d.*
FROM declarations d
JOIN cases c ON c.workflow = d.workflow AND c.case_id = d.case_id;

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
