-- Vendored verbatim from the Notion doc "Durable Workflows as SQL", appendix
-- (identical to ~/materialize/tmp/durable-workflows.sql modulo comments, checked 2026-11-05).
-- Phase 1 baseline: do not edit. Engine changes go in sql/engine/ and docs/sql-deltas.md.

-- Durable workflows in SQL.
--
-- A workflow run records what it read, what it wants written, and what it
-- wants done to the outside world, as rows. Views over those rows decide
-- which runs still hold, which cases must run again, which model and tool
-- calls are outstanding, and which effects may be carried out. A small
-- runtime moves rows between these views and the workflow code. It decides
-- nothing.
--
-- The running example is a support desk. Each row of `tickets` is a case of
-- the `order_exception` workflow, which reads the order and its payment
-- state, asks a model what to do, asks a person when a refund is large,
-- carries out the remedy, and replies to the customer.
--
-- Load into an empty database:
--
--     psql -h localhost -p 6875 -U materialize -d wfsql -v ON_ERROR_STOP=1 -f durable-workflows.sql
--
-- Conventions used throughout:
--
-- Keys. Everything a run can read is a text key with a jsonb value.
--   row:<relation>/<id>/<field>     one field of one row of the world
--   result:<fingerprint>            the answer to a model, tool or person
--   result:case:<workflow>/<case>   a child case's output
--   after:<workflow>/<case>/<name>  a timer, present once it fires
--   before:<workflow>/<case>/<name> a deadline, true until it passes
--   race:<workflow>/<case>/<name>   a key raced against a deadline
--   outcome:<effect_id>             an effect's final state
-- A read of a key that has no value records SQL NULL in intents.val.
--
-- Time. Every instant is an mz_timestamp, milliseconds on Materialize's own
-- timeline, so it compares directly with mz_now() in temporal filters.
--   * The runtime records a run's read_at with SELECT mz_now() inside the
--     run's read transaction. The transaction's first statement must read a
--     user relation. A transaction that starts with a bare SELECT mz_now() is
--     routed to the mz_catalog_server cluster and cannot read these views.
--   * Inserting a timestamptz into an mz_timestamp column casts it.
--   * mz_timestamp has no interval arithmetic. The runtime computes instants
--     such as fire_at = read_at + 2 days in client code, or in SQL as
--     (read_at::timestamptz + INTERVAL '2 days')::mz_timestamp.
--
-- Write discipline. Rows are only ever inserted, never updated. Every view
-- reads only the newest row per identity: the latest run per case, the
-- latest result per fingerprint, the latest outbox row per effect. The
-- maintenance deletes at the end of this file depend on that invariant.


-- ## The world
--
-- The example's own tables. A workflow reads them through the `world` view
-- further down, which names each field a workflow reads.

CREATE TABLE tickets (case_id text, order_id text, channel text, body text);

CREATE TABLE orders (order_id text, total_cents int, tracking_no text);

CREATE TABLE payment_state (order_id text, refunded_cents int, open_chargeback bool);

CREATE TABLE refund_policy (id int, auto_limit_cents int);


-- ## Runs and the ledger
--
-- The runtime writes one `runs` row and its `intents` rows in a single
-- transaction, when the workflow function returns or stops to wait. A crash
-- mid-invocation writes nothing, so there are no partial runs.

CREATE TABLE runs (
    run_id       text,          -- unique per run
    workflow     text,
    case_id      text,
    version      int,           -- 1, 2, 3, ... per case, assigned serially
    status       text,          -- done | pending | failed
    finished     bool,          -- the function called ctx.finish() and returned
    output       jsonb,
    error        text,
    reason       text,          -- why this run happened, from due.reason
    approvals    jsonb,         -- [{fp, name, queue, show}] requests the run makes of people
    read_at      mz_timestamp,  -- the logical time of every read in the run
    at           mz_timestamp,
    code_version text
);

CREATE TABLE intents (
    run_id   text,
    kind     text,              -- read | write | effect | child
    key      text,              -- what was read or written
    val      jsonb,             -- read:   the value seen, NULL if absent
                                -- write:  the predicted value
                                -- effect: {action, key, args}
                                -- child:  {workflow, case_id, input}
    ref      text,              -- write, effect: the effect_id the row belongs to
                                -- race read:     the key raced against a deadline
    fire_at  mz_timestamp,      -- timer, deadline and race reads: the instant
    ready_at mz_timestamp       -- effect: when its settle window ends
);

-- Model calls, tool calls and requests to people, by fingerprint: a hash of
-- the request's content and the case it was made for. A re-run that makes
-- the same request computes the same fingerprint and replays the answer.
CREATE TABLE calls (
    workflow     text,
    fingerprint  text,
    kind         text,          -- model | tool | request
    request      jsonb,         -- includes {case, name}, and k for k-of-n approvals
    at           mz_timestamp,
    code_version text
);

-- Answers. A tool result with fresh_for gets a new row each time it is
-- refetched, so a fingerprint can have several rows. Only the newest counts.
CREATE TABLE results (
    fingerprint text,
    result      jsonb,
    error       text,
    at          mz_timestamp,
    expires_at  mz_timestamp    -- fresh_for: refetch after this instant
);

-- Cases started from application code rather than from a row of the world.
CREATE TABLE started (workflow text, case_id text, input jsonb, at mz_timestamp);

-- Events sent to a case, read as one key per (case, name).
CREATE TABLE events (workflow text, case_id text, name text, payload jsonb, at mz_timestamp);


-- ## Effects
--
-- The outbox is the one record no view may change its mind about. The first
-- `admitted` row for an action and key claims that key permanently. Later
-- rows for the same effect record attempts and outcomes. The effect_id is
-- the idempotency key passed to the target.

CREATE TABLE outbox (
    workflow     text,
    effect_id    text,
    action       text,
    key          text,
    args         jsonb,
    state        text,          -- admitted | attempting | confirmed | failed | unknown
    error        text,
    at           mz_timestamp,
    code_version text
);

-- Operator switch. action '*' pauses every action, NULL workflow pauses
-- every workflow.
CREATE TABLE pauses (workflow text, action text);

-- An operator settles a conflict between versions of an effect by choosing one.
CREATE TABLE conflict_resolutions (
    action    text,
    key       text,
    effect_id text,
    resolver  text,
    at        mz_timestamp
);

-- Predicted world writes, recorded at admission in the same transaction as
-- the effect's `admitted` outbox row. Until the world catches up, the
-- prediction stands in for the world in `current`. snapshot is what the
-- world showed at admission, SQL NULL when the field was absent.
CREATE TABLE admitted_writes (
    effect_id     text,
    key           text,
    snapshot      jsonb,
    val           jsonb,
    admitted_at   mz_timestamp,
    observe_until mz_timestamp  -- the prediction stops standing in after this
);


-- ## People and rollouts

CREATE TABLE approval_responses (
    fingerprint text,
    outcome     text,           -- approved | rejected
    note        text,
    approver    text,
    shown       jsonb,          -- what the reviewer saw, copied by the UI, for the audit trail
    at          mz_timestamp
);

-- Which code version each workflow's cases run. The newest row per workflow
-- counts. drain keeps running cases on the version they started with.
CREATE TABLE rollout (
    workflow       text,
    live           text,
    canary         text,
    canary_percent int,
    drain          bool,
    at             mz_timestamp
);


-- ## Cases and their latest runs

-- A case exists while some relation says it does: a row of `tickets`, a row
-- of `started`, or a `child` intent of a parent's latest valid run. Deleting
-- the row is how a case is cancelled. The recursion is needed because
-- children are declared by runs of cases that are themselves found here.
CREATE VIEW cases AS
WITH MUTUALLY RECURSIVE
    found (workflow text, case_id text, input jsonb, parent_workflow text, parent_case text) AS (
        -- The cases of order_exception are the rows of tickets.
        SELECT 'order_exception', case_id::text, NULL::jsonb, NULL::text, NULL::text
        FROM tickets
        UNION
        SELECT workflow, case_id, input, NULL, NULL
        FROM started
        UNION
        SELECT DISTINCT i.val ->> 'workflow', i.val ->> 'case_id', i.val -> 'input', l.workflow, l.case_id
        FROM intents i
        JOIN latest_run l USING (run_id)
        WHERE i.kind = 'child'
    ),
    latest_run (run_id text, workflow text, case_id text) AS (
        SELECT DISTINCT ON (r.workflow, r.case_id) r.run_id, r.workflow, r.case_id
        FROM runs r
        JOIN found c USING (workflow, case_id)
        WHERE r.status IN ('done', 'pending')
        ORDER BY r.workflow, r.case_id, r.version DESC
    )
-- A key that is both a root and a declared child is a root.
SELECT DISTINCT ON (workflow, case_id) workflow, case_id, input, parent_workflow, parent_case
FROM found
ORDER BY workflow, case_id, parent_workflow NULLS FIRST, parent_case, input;

CREATE DEFAULT INDEX ON cases;

-- Every (case, ancestor) pair with its distance. A family is a root case and
-- its children, recursively.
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

-- The newest run of each live case. Older runs are invisible to every view
-- below, which is what makes them safe to delete.
CREATE VIEW latest AS
SELECT r.*
FROM (
    SELECT DISTINCT ON (workflow, case_id) *
    FROM runs
    ORDER BY workflow, case_id, version DESC
) r
JOIN cases c USING (workflow, case_id);

CREATE VIEW finished AS
SELECT workflow, case_id FROM latest WHERE finished;

-- Intents of latest runs. A failed run's reads count, because they decide
-- when it runs again. Its writes, effects and children do not. A finished
-- case's reads do not count, because it never runs again, but its effects
-- do until each one is admitted or superseded.
CREATE VIEW live_intents AS
SELECT i.*, l.workflow, l.case_id, l.version
FROM intents i
JOIN latest l USING (run_id)
WHERE (i.kind = 'read' AND NOT l.finished)
   OR (i.kind <> 'read' AND l.status IN ('done', 'pending'));

CREATE VIEW latest_results AS
SELECT DISTINCT ON (fingerprint) *
FROM results
ORDER BY fingerprint, at DESC;


-- ## The world as keys

-- One arm per (relation, field) a workflow reads. Splitting rows by field
-- means a run that read refunded_cents is not woken when tracking_no
-- changes. to_jsonb(NULL) is SQL NULL, which is also how a read records
-- "absent", so a present field holding NULL is coalesced to jsonb null.
-- A library would generate this view from the workflow's declarations.
CREATE VIEW world AS
          SELECT 'row:tickets/' || case_id || '/order_id' AS key,
                 coalesce(to_jsonb(order_id), 'null') AS val
          FROM tickets
UNION ALL SELECT 'row:tickets/' || case_id || '/body',
                 coalesce(to_jsonb(body), 'null')
          FROM tickets
UNION ALL SELECT 'row:orders/' || order_id || '/total_cents',
                 coalesce(to_jsonb(total_cents), 'null')
          FROM orders
UNION ALL SELECT 'row:orders/' || order_id || '/tracking_no',
                 coalesce(to_jsonb(tracking_no), 'null')
          FROM orders
UNION ALL SELECT 'row:payment_state/' || order_id || '/refunded_cents',
                 coalesce(to_jsonb(refunded_cents), 'null')
          FROM payment_state
UNION ALL SELECT 'row:payment_state/' || order_id || '/open_chargeback',
                 coalesce(to_jsonb(open_chargeback), 'null')
          FROM payment_state
UNION ALL SELECT 'row:refund_policy/' || id::text || '/auto_limit_cents',
                 coalesce(to_jsonb(auto_limit_cents), 'null')
          FROM refund_policy
-- Fixed arms: the input of cases started from code, and events sent to cases.
UNION ALL SELECT 'row:case/' || workflow || '|' || case_id || '/input', input
          FROM cases
          WHERE input IS NOT NULL
UNION ALL SELECT 'row:event_log/' || workflow || '|' || case_id || '|' || name || '/events',
                 jsonb_agg(payload ORDER BY at)
          FROM events
          GROUP BY workflow, case_id, name;


-- ## Effect status

CREATE VIEW effect_state AS
SELECT DISTINCT ON (effect_id) *
FROM outbox
ORDER BY effect_id, at DESC;

-- A version that never got the key, because another version took it, is
-- superseded, and its emitter hears about it through outcome:<effect_id>.
CREATE VIEW effect_status AS
SELECT effect_id, state
FROM effect_state
UNION ALL
SELECT DISTINCT i.ref, 'superseded'
FROM live_intents i
WHERE i.kind = 'effect'
  AND NOT EXISTS (SELECT FROM outbox o WHERE o.effect_id = i.ref)
  AND EXISTS (SELECT FROM outbox o
              WHERE o.action = i.val ->> 'action' AND o.key = i.val ->> 'key');

-- Predictions standing in for the world. A prediction applies while the
-- effect has not failed, the world still shows what it showed at admission,
-- and the observe window is open. Once the world moves, by the target's CDC
-- arriving, the world wins.
CREATE VIEW overlay AS
SELECT DISTINCT ON (aw.key) aw.key, aw.val
FROM admitted_writes aw
JOIN effect_state s USING (effect_id)
LEFT JOIN world w ON w.key = aw.key
WHERE s.state IN ('admitted', 'attempting', 'confirmed', 'unknown')
  AND w.val IS NOT DISTINCT FROM aw.snapshot
  AND mz_now() < aw.observe_until
ORDER BY aw.key, aw.admitted_at DESC;

-- Confirmed effects whose predicted writes the world never showed. For alerts.
CREATE VIEW unobserved AS
SELECT aw.effect_id, aw.key, aw.val AS predicted, w.val AS actual
FROM admitted_writes aw
JOIN effect_state s USING (effect_id)
LEFT JOIN world w ON w.key = aw.key
WHERE s.state = 'confirmed'
  AND mz_now() >= aw.observe_until
  AND w.val IS DISTINCT FROM aw.val;


-- ## Answers from people, and code versions

-- Each approver's latest answer. An answer given before a newer request of
-- the same name for the same case no longer counts, because the reviewer saw
-- something that has since changed.
CREATE VIEW valid_responses AS
SELECT DISTINCT ON (r.fingerprint, r.approver) r.*
FROM approval_responses r
JOIN calls c USING (fingerprint)
WHERE NOT EXISTS (
    SELECT FROM calls later
    WHERE later.request ->> 'case' = c.request ->> 'case'
      AND later.request ->> 'name' = c.request ->> 'name'
      AND later.fingerprint <> c.fingerprint
      AND later.at > r.at)
ORDER BY r.fingerprint, r.approver, r.at DESC;

-- The code version each case should run. Read by runs as version:<wf>/<case>,
-- so a rollout change re-runs exactly the cases it moves.
CREATE VIEW assigned_version AS
SELECT c.workflow, c.case_id,
       CASE WHEN r.drain AND l.code_version IS NOT NULL THEN l.code_version
            WHEN r.canary IS NOT NULL AND crc32(c.case_id) % 100 < r.canary_percent THEN r.canary
            ELSE r.live
       END AS version
FROM cases c
JOIN (SELECT DISTINCT ON (workflow) * FROM rollout ORDER BY workflow, at DESC) r USING (workflow)
LEFT JOIN latest l USING (workflow, case_id);


-- ## Committed state

-- The committed value of every key a run can read, one arm per kind of key.
-- It holds only what has happened, never what a run is still deciding on.
-- since is when the value appeared, where that is known. The race arms in
-- `current` need it.
CREATE VIEW current_base AS
-- World rows, unless an admitted effect's prediction stands in for them.
          SELECT w.key, w.val, NULL::mz_timestamp AS since
          FROM world w
          WHERE NOT EXISTS (SELECT FROM overlay o WHERE o.key = w.key)
UNION ALL SELECT o.key, o.val, aw.admitted_at
          FROM overlay o
          JOIN admitted_writes aw ON aw.key = o.key AND aw.val = o.val
-- Recorded answers from models, tools and other systems.
UNION ALL SELECT 'result:' || fingerprint, jsonb_build_object('result', result, 'error', error), at
          FROM latest_results
-- Answers from people: the latest answer to a request for one approver.
UNION ALL SELECT 'result:' || fingerprint,
                 jsonb_build_object('result', jsonb_build_object('outcome', outcome, 'note', note, 'approver', approver),
                                    'error', NULL),
                 at
          FROM (SELECT DISTINCT ON (r.fingerprint) r.*
                FROM valid_responses r
                JOIN calls c USING (fingerprint)
                WHERE c.request ->> 'k' IS NULL
                ORDER BY r.fingerprint, r.at DESC) r
-- Timers and deadlines: temporal filters over the run's own read. A timer
-- exists exactly as long as a live run waits on it, so there is nothing to
-- schedule, cancel or clean up. fired_at renders as epoch milliseconds.
UNION ALL SELECT DISTINCT i.key, jsonb_build_object('fired_at', i.fire_at), i.fire_at
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'after:%' AND mz_now() >= i.fire_at
UNION ALL SELECT DISTINCT i.key, to_jsonb(true), NULL::mz_timestamp
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'before:%' AND mz_now() < i.fire_at
-- Final states of effects only, so a run waiting on an effect is not woken
-- by its intermediate states.
UNION ALL SELECT 'outcome:' || s.effect_id, to_jsonb(s.state), es.at
          FROM effect_status s
          LEFT JOIN effect_state es USING (effect_id)
          WHERE s.state IN ('confirmed', 'failed', 'unknown', 'superseded')
-- A child's output: its latest done run, so a child that runs again and
-- suspends does not make its parent flicker.
UNION ALL SELECT 'result:case:' || d.workflow || '/' || d.case_id, d.output, d.at
          FROM (SELECT DISTINCT ON (workflow, case_id) *
                FROM runs
                WHERE status = 'done'
                ORDER BY workflow, case_id, version DESC) d
          JOIN cases USING (workflow, case_id)
-- Admitted effects the case no longer wants, so it can compensate.
UNION ALL SELECT 'orphans:' || o.workflow || '/' || i.case_id,
                 jsonb_agg(jsonb_build_object('effect_id', o.effect_id, 'action', o.action,
                                              'args', o.args, 'state', o.state)),
                 NULL::mz_timestamp
          FROM effect_state o
          JOIN (SELECT DISTINCT ref, case_id, workflow
                FROM intents
                JOIN runs USING (run_id)
                WHERE kind = 'effect') i
            ON i.ref = o.effect_id AND i.workflow = o.workflow
          WHERE o.state IN ('admitted', 'attempting', 'confirmed')
            AND NOT EXISTS (SELECT FROM live_intents l WHERE l.kind = 'effect' AND l.ref = o.effect_id)
          GROUP BY o.workflow, i.case_id
-- The code version each case should run.
UNION ALL SELECT 'version:' || workflow || '/' || case_id, to_jsonb(version), NULL::mz_timestamp
          FROM assigned_version;

-- current_base plus races. A race's value is the raced key's value if that
-- appeared before the deadline, else {"timed_out": true} once the deadline
-- passes. The two arms exclude each other, and once the deadline has passed
-- nothing that happens to the raced key can change which one won. That is
-- what stops a late approval from reversing a decision already made.
CREATE VIEW current AS
SELECT key, val
FROM current_base
UNION ALL
SELECT DISTINCT i.key, c.val
FROM live_intents i
JOIN current_base c ON c.key = i.ref
WHERE i.kind = 'read' AND i.key LIKE 'race:%' AND c.since < i.fire_at
UNION ALL
SELECT DISTINCT i.key, '{"timed_out": true}'::jsonb
FROM live_intents i
WHERE i.kind = 'read' AND i.key LIKE 'race:%' AND mz_now() >= i.fire_at
  AND NOT EXISTS (SELECT FROM current_base c WHERE c.key = i.ref AND c.since < i.fire_at);

-- Indexed so that every join against current is a lookup.
CREATE INDEX ON current (key);


-- ## Resolving runs

-- A run's own admitted world writes. A run that admitted a refund should not
-- be rolled back because the refund happened.
CREATE VIEW own_admitted AS
SELECT i.run_id, i.key, i.val
FROM live_intents i
JOIN effect_state s ON s.effect_id = i.ref
WHERE i.kind = 'write' AND s.state IN ('admitted', 'attempting', 'confirmed', 'unknown');

-- A read holds while the committed value of its key equals the value the run
-- saw. IS DISTINCT FROM treats two NULLs as equal, so a read of an absent key
-- holds while the key stays absent. That is how waiting works: when the key
-- gets a value, the read stops holding and the run is rolled back.
--
-- Without families this is one join. With families, a child also sees its
-- nearest ancestor's uncommitted writes, and whether those count depends on
-- whether the ancestor's run is itself rolled back, hence the recursion. It
-- converges because a family is finite and the ancestor relation is acyclic.
CREATE VIEW rollback AS
WITH MUTUALLY RECURSIVE
    -- Uncommitted world writes of live runs that are not rolled back.
    -- Admitted writes are committed and reach readers through current.
    uncommitted (run_id text, workflow text, case_id text, key text, val jsonb) AS (
        SELECT i.run_id, i.workflow, i.case_id, i.key, i.val
        FROM live_intents i
        WHERE i.kind = 'write'
          AND NOT EXISTS (SELECT FROM rolled_back r WHERE r.run_id = i.run_id)
          AND NOT EXISTS (SELECT FROM admitted_writes a WHERE a.effect_id = i.ref)
    ),
    -- For each read, the nearest ancestor's uncommitted write to the same key.
    prior (run_id text, key text, val jsonb) AS (
        SELECT DISTINCT ON (rd.run_id, rd.key) rd.run_id, rd.key, t.val
        FROM live_intents rd
        JOIN ancestors a ON a.workflow = rd.workflow AND a.case_id = rd.case_id
        JOIN uncommitted t ON t.key = rd.key AND t.workflow = a.anc_workflow AND t.case_id = a.anc_case
        WHERE rd.kind = 'read'
        OPTIONS (DISTINCT ON INPUT GROUP SIZE = 16)
        ORDER BY rd.run_id, rd.key, a.depth
    ),
    -- A read holds if it matches the nearest ancestor's write, else the
    -- committed value, unless the run's own admitted write explains the change.
    rolled_back (run_id text) AS (
        SELECT DISTINCT rd.run_id
        FROM live_intents rd
        LEFT JOIN prior p ON p.run_id = rd.run_id AND p.key = rd.key
        LEFT JOIN current cur ON cur.key = rd.key
        LEFT JOIN own_admitted own ON own.run_id = rd.run_id AND own.key = rd.key
        WHERE rd.kind = 'read'
          AND (CASE WHEN p.run_id IS NOT NULL THEN p.val ELSE cur.val END) IS DISTINCT FROM rd.val
          AND (own.key IS NULL OR cur.val IS DISTINCT FROM own.val)
    )
SELECT run_id FROM rolled_back;

CREATE DEFAULT INDEX ON rollback;

-- Intents of runs that hold. Effects, writes and children of a rolled-back
-- run are void until it runs again.
CREATE VIEW valid_intents AS
SELECT i.*
FROM live_intents i
WHERE NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = i.run_id);

-- Uncommitted world writes of runs that hold.
CREATE VIEW tentative AS
SELECT i.run_id, i.workflow, i.case_id, i.key, i.val, i.ref AS effect
FROM valid_intents i
WHERE i.kind = 'write'
  AND NOT EXISTS (SELECT FROM admitted_writes a WHERE a.effect_id = i.ref);

-- What a run of each case sees beyond committed state: its nearest
-- ancestor's uncommitted write per key. A root has no rows here.
CREATE VIEW visible AS
SELECT DISTINCT ON (a.workflow, a.case_id, t.key) a.workflow, a.case_id, t.key, t.val
FROM ancestors a
JOIN tentative t ON t.workflow = a.anc_workflow AND t.case_id = a.anc_case
ORDER BY a.workflow, a.case_id, t.key, a.depth;

CREATE INDEX ON visible (key);

-- Runs that rest on an ancestor's uncommitted write.
CREATE VIEW depends AS
SELECT DISTINCT rd.run_id, t.effect AS on_effect
FROM valid_intents rd
JOIN ancestors a ON a.workflow = rd.workflow AND a.case_id = rd.case_id
JOIN tentative t ON t.key = rd.key AND t.workflow = a.anc_workflow AND t.case_id = a.anc_case
WHERE rd.kind = 'read';

-- Cases with an ancestor that is being re-decided.
CREATE VIEW waiting_on_ancestor AS
SELECT DISTINCT a.workflow, a.case_id
FROM ancestors a
JOIN latest l ON l.workflow = a.anc_workflow AND l.case_id = a.anc_case
JOIN rollback r ON r.run_id = l.run_id;

-- The agenda. A case needs a run when it has never had one, or when its
-- latest run was rolled back. The second arm repeats the rollback test only
-- to name the read that changed, which the next run records as its reason.
-- The runtime SUBSCRIBEs to this view and invokes the workflow function for
-- each row.
CREATE VIEW due AS
SELECT d.*
FROM (
    SELECT c.workflow, c.case_id, 'new case' AS reason
    FROM cases c
    WHERE NOT EXISTS (SELECT FROM runs r WHERE r.workflow = c.workflow AND r.case_id = c.case_id)
    UNION ALL
    SELECT DISTINCT l.workflow, l.case_id, 'read ' || rd.key
    FROM rollback rb
    JOIN latest l USING (run_id)
    JOIN intents rd ON rd.run_id = rb.run_id AND rd.kind = 'read'
    LEFT JOIN current cur ON cur.key = rd.key
    -- A child's read is checked against its nearest ancestor's uncommitted
    -- write first.
    LEFT JOIN visible v ON v.workflow = l.workflow AND v.case_id = l.case_id AND v.key = rd.key
    LEFT JOIN own_admitted own ON own.run_id = rd.run_id AND own.key = rd.key
    WHERE NOT l.finished
      AND (CASE WHEN v.key IS NOT NULL THEN v.val ELSE cur.val END) IS DISTINCT FROM rd.val
      AND (own.key IS NULL OR cur.val IS DISTINCT FROM own.val)
) d
-- A child waits while its parent is being re-decided.
WHERE NOT EXISTS (SELECT FROM waiting_on_ancestor w
                  WHERE w.workflow = d.workflow AND w.case_id = d.case_id);

CREATE DEFAULT INDEX ON due;


-- ## The effect gate
--
-- A case can be re-decided several times while an effect waits, and each
-- version of the decision may want something different. The gate groups
-- what valid runs want by (action, key) and lets one settled version through.

-- One row per version wanted by a valid run. Several runs can emit the same
-- version, for example two tickets about the same refund.
CREATE VIEW versions AS
SELECT i.ref AS effect_id,
       i.val ->> 'action' AS action,
       i.val ->> 'key' AS key,
       i.val -> 'args' AS args,
       min(i.ready_at) AS ready_at,
       min(i.workflow) AS workflow,
       count(*) AS emitters
FROM valid_intents i
WHERE i.kind = 'effect'
GROUP BY i.ref, i.val ->> 'action', i.val ->> 'key', i.val -> 'args';

CREATE VIEW wanted AS
SELECT action, key, count(*) AS versions, sum(emitters) AS emitters
FROM versions
GROUP BY action, key;

-- The one version per key allowed to proceed: the only one, or the chosen one.
CREATE VIEW candidates AS
SELECT v.*
FROM versions v
JOIN wanted w USING (action, key)
WHERE (w.versions = 1 AND NOT EXISTS (
          SELECT FROM conflict_resolutions r WHERE r.action = v.action AND r.key = v.key))
   OR EXISTS (SELECT FROM conflict_resolutions r WHERE r.effect_id = v.effect_id);

-- What the runtime may admit now. Each condition is a reason to wait: the
-- settle window (a temporal filter), the key already taken, an operator
-- pause, or a parent case's write the effect rests on. The runtime
-- SUBSCRIBEs to this view, and writing the admitted row is the one place it
-- serializes, because the first admitted row per key must be unique.
CREATE VIEW eligible AS
SELECT c.effect_id, c.action, c.key, c.args, c.workflow
FROM candidates c
WHERE mz_now() >= c.ready_at
  AND NOT EXISTS (SELECT FROM outbox o WHERE o.action = c.action AND o.key = c.key)
  AND NOT EXISTS (
      SELECT FROM valid_intents i
      JOIN pauses p
        ON (p.action = c.action OR p.action = '*')
       AND (p.workflow IS NULL OR p.workflow = i.workflow)
      WHERE i.kind = 'effect' AND i.ref = c.effect_id)
  AND NOT EXISTS (
      SELECT FROM valid_intents i
      JOIN depends d USING (run_id)
      WHERE i.kind = 'effect' AND i.ref = c.effect_id);

CREATE DEFAULT INDEX ON eligible;

-- Versions that disagree and need an operator.
CREATE VIEW conflicts AS
SELECT v.workflow, v.action, v.key, v.effect_id, v.args
FROM versions v
JOIN wanted w USING (action, key)
WHERE w.versions > 1
  AND NOT EXISTS (SELECT FROM conflict_resolutions r WHERE r.action = v.action AND r.key = v.key)
  AND NOT EXISTS (SELECT FROM outbox o WHERE o.action = v.action AND o.key = v.key);

-- Every wanted effect not yet admitted, with the reason it is waiting.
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
            ELSE 'settling or paused'
       END AS why
FROM wanted w
WHERE NOT EXISTS (SELECT FROM outbox o WHERE o.action = w.action AND o.key = w.key);

-- Admitted effects no live run declares any more.
CREATE VIEW orphans AS
SELECT s.*
FROM effect_state s
WHERE s.state IN ('admitted', 'attempting', 'confirmed')
  AND NOT EXISTS (SELECT FROM live_intents i WHERE i.kind = 'effect' AND i.ref = s.effect_id);


-- ## Work lists for the runtime

-- Calls with no result that a live run still reads. The runtime SUBSCRIBEs,
-- makes each call, and inserts the answer into results. A call nobody waits
-- for drops out, so cancelling a case cancels its calls. A crash between the
-- call and the insert leaves the call here, so it is made again. Tool calls
-- must therefore be safe to repeat. Anything with side effects is an effect.
CREATE VIEW open_calls AS
SELECT DISTINCT c.workflow, c.fingerprint, c.kind, c.request::text AS request, c.code_version
FROM calls c
WHERE c.kind IN ('model', 'tool')
  AND NOT EXISTS (SELECT FROM results r WHERE r.fingerprint = c.fingerprint)
  AND EXISTS (SELECT FROM live_intents i
              WHERE i.kind = 'read' AND i.key = 'result:' || c.fingerprint)
UNION
-- Expired fresh_for results that a live run still reads are fetched again.
-- An identical answer changes nothing. A different one rolls the run back.
SELECT DISTINCT c.workflow, c.fingerprint, c.kind, c.request::text, c.code_version
FROM calls c
JOIN latest_results r USING (fingerprint)
WHERE r.expires_at IS NOT NULL
  AND mz_now() >= r.expires_at
  AND EXISTS (SELECT FROM live_intents i
              WHERE i.kind = 'read' AND i.key = 'result:' || c.fingerprint);

-- The reviewers' queue: requests of latest runs that nobody has answered.
CREATE VIEW approvals AS
SELECT l.workflow, l.case_id,
       a.elem ->> 'name' AS name,
       a.elem ->> 'queue' AS queue,
       a.elem ->> 'fp' AS fingerprint,
       a.elem -> 'show' AS show
FROM latest l
CROSS JOIN jsonb_array_elements(coalesce(l.approvals, '[]')) AS a(elem)
WHERE NOT l.finished
  AND NOT EXISTS (SELECT FROM current c WHERE c.key = 'result:' || (a.elem ->> 'fp'))
  -- A person is not asked to approve something that rests on a decision
  -- not yet carried out.
  AND NOT EXISTS (SELECT FROM depends d WHERE d.run_id = l.run_id);


-- ## Maintenance views
--
-- Each lists rows no view can see. By the write discipline above, a row that
-- is not the newest for its identity can never become the newest again, so
-- deleting it changes no view's answer. The deletes at the end of the file
-- are joins against these indexed views, because a DELETE holds the table's
-- write lock while its read runs, and reading an index keeps that short.

-- Superseded runs. Keep the latest run, and the latest done run, which
-- supplies a child's result.
CREATE VIEW stale_runs AS
SELECT r.run_id
FROM runs r
WHERE EXISTS (SELECT FROM runs n
              WHERE n.workflow = r.workflow AND n.case_id = r.case_id AND n.version > r.version)
  AND (r.status <> 'done' OR EXISTS (
          SELECT FROM runs n
          WHERE n.workflow = r.workflow AND n.case_id = r.case_id
            AND n.version > r.version AND n.status = 'done'));

CREATE DEFAULT INDEX ON stale_runs;

-- Superseded refreshes of a result.
CREATE VIEW stale_results AS
SELECT r.fingerprint, r.at
FROM results r
WHERE EXISTS (SELECT FROM results n WHERE n.fingerprint = r.fingerprint AND n.at > r.at);

CREATE DEFAULT INDEX ON stale_results;

-- Intents of finished cases with nothing left to admit. The runs row stays,
-- because it records that the case finished and holds its output.
CREATE VIEW retired_runs AS
SELECT l.run_id
FROM latest l
WHERE l.finished
  AND NOT EXISTS (
      SELECT FROM intents e
      WHERE e.run_id = l.run_id AND e.kind = 'effect'
        AND NOT EXISTS (SELECT FROM outbox o
                        WHERE o.action = e.val ->> 'action' AND o.key = e.val ->> 'key'));

CREATE DEFAULT INDEX ON retired_runs;


-- ## Outputs

CREATE VIEW case_results AS
SELECT workflow, case_id, 'done' AS status, output, NULL::text AS error
FROM latest
WHERE finished
UNION ALL
SELECT workflow, case_id, 'failed', NULL::jsonb, error
FROM latest
WHERE status = 'failed';


-- ## Indexes on base tables

CREATE INDEX ON runs (run_id);
CREATE INDEX ON runs (workflow, case_id);
CREATE INDEX ON intents (run_id);
CREATE INDEX ON intents (key);
CREATE INDEX ON outbox (effect_id);
CREATE INDEX ON outbox (action, key);
CREATE INDEX ON admitted_writes (effect_id);
CREATE INDEX ON admitted_writes (key);


-- ## Proposed: leases and stuck effects
--
-- Not yet covered by the scenario tests. Checked by hand: claimable hides a
-- leased case and shows it again once mz_now() passes the lease, and
-- stuck_effects lists an attempting effect once its age passes the limit.

-- A claim on in-flight work. The runtime writes a lease when it sends a case
-- to a worker. Until a run's rows land, the views otherwise have no record
-- that the case is taken.
CREATE TABLE leases (workflow text, case_id text, holder text, until mz_timestamp);

-- due, minus cases someone holds. If the worker dies, the lease expires, the
-- temporal filter drops it, and the case reappears with no process having
-- to notice. The runtime subscribes to this instead of due.
CREATE VIEW claimable AS
SELECT d.*
FROM due d
WHERE NOT EXISTS (SELECT FROM leases l
                  WHERE l.workflow = d.workflow AND l.case_id = d.case_id
                    AND mz_now() < l.until);

CREATE DEFAULT INDEX ON claimable;

-- Admitted effects with no outcome after five minutes. A restarted runtime
-- retries these with the same effect_id. mz_timestamp has no interval
-- arithmetic, so the deadline is computed in timestamptz.
CREATE VIEW stuck_effects AS
SELECT effect_id, workflow, action, key, state, at
FROM effect_state
WHERE state IN ('admitted', 'attempting')
  AND mz_now() >= at::timestamptz + INTERVAL '5 minutes';


-- ## Maintenance deletes
--
-- Run on a timer, at any moment. On an empty database they delete nothing.

-- Superseded runs. Intents first: stale_runs is computed from runs, so
-- deleting the runs rows first would leave their intents unmatched forever.
DELETE FROM intents WHERE run_id IN (SELECT run_id FROM stale_runs);
DELETE FROM runs    WHERE run_id IN (SELECT run_id FROM stale_runs);

DELETE FROM results WHERE (fingerprint, at) IN (SELECT fingerprint, at FROM stale_results);

DELETE FROM intents WHERE run_id IN (SELECT run_id FROM retired_runs);

-- Retention: the ledger and events of finished cases. These remove rows a
-- view could see but nobody needs, so the period is policy. calls before
-- results, because results are deleted once their call is gone.
DELETE FROM calls WHERE fingerprint IN (
    SELECT c.fingerprint
    FROM calls c
    JOIN latest l ON l.workflow = c.workflow AND l.case_id = c.request ->> 'case'
    WHERE l.finished AND l.at < now() - INTERVAL '7 days');

DELETE FROM results r
WHERE NOT EXISTS (SELECT FROM calls c WHERE c.fingerprint = r.fingerprint);

DELETE FROM events WHERE (workflow, case_id) IN (
    SELECT workflow, case_id FROM latest WHERE finished AND at < now() - INTERVAL '7 days');

-- Predicted writes whose overlay can never apply again.
DELETE FROM admitted_writes WHERE observe_until < now() - INTERVAL '1 day';
