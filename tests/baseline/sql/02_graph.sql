-- input_rows is the application-specific projection installed between the
-- stored facts and graph. Everything below is shared across applications.
--
-- Read the graph in two directions. Invalid evidence propagates from a child
-- to every caller. Demand starts at a live driver and follows only the first
-- affected call on each path. The work view combines the resulting actions.

-- A null key signals an unready projection or a malformed application row.
-- Both block the whole source. The adapter emits a readiness marker even
-- when the underlying projection is empty, so a backfill cannot look like
-- the authoritative removal of every driver.
CREATE VIEW blocked_sources AS
SELECT DISTINCT source
FROM input_rows
WHERE k IS NULL
  AND payload IS NOT NULL;

CREATE INDEX blocked_idx ON blocked_sources (source);

-- Keep a row for duplicate keys so withdrawal can distinguish them from
-- absent keys. min(payload) supplies the sole value when count(*) = 1.
-- Even identical duplicates make the key invalid.
CREATE VIEW grouped_inputs AS
SELECT
    source,
    k,
    min(payload) AS payload,
    count(*) <> 1 AS invalid
FROM input_rows
WHERE k IS NOT NULL
GROUP BY source, k;

-- driver_keys includes invalid rows so a workflow reading a producer can
-- distinguish a blocked producer from one with no driver.
CREATE VIEW driver_keys AS
SELECT
    w.workflow,
    i.k,
    i.payload,
    i.invalid OR b.source IS NOT NULL AS invalid
FROM workflows w
JOIN grouped_inputs i USING (source)
LEFT JOIN blocked_sources b USING (source);

-- Only an unambiguous, ready input can start or resume a root. Workflow
-- names are identifiers, so the first colon separates them from any text key.
CREATE VIEW driving_keys AS
SELECT
    workflow || ':' || k AS owner,
    workflow,
    k AS row_key,
    payload
FROM driver_keys
WHERE NOT invalid;

CREATE INDEX drivers_idx ON driving_keys (owner);

-- Application reads and workflow output reads share one lookup shape.
-- A workflow output carries its accepted evaluation ID so that a consumer
-- can lose validity even while the published bytes remain unchanged.
CREATE VIEW inputs AS
SELECT
    source,
    k,
    payload,
    invalid,
    NULL::text AS producer
FROM grouped_inputs

UNION ALL

-- Keep both sides of the join. A new driver can be waiting for its first
-- return. A published value can also outlive its driver until withdrawal.
-- In either case the consumer waits. With neither side present, the key is
-- absent, subject to the source-wide readiness check below.
SELECT
    '@' || coalesce(d.workflow, s.workflow),
    coalesce(d.k, s.row_key),
    s.encoded,
    d.invalid IS NOT FALSE OR s.eid IS NULL,
    s.eid
FROM driver_keys d
FULL OUTER JOIN (
    SELECT workflow, row_key, encoded, eid
    FROM workflow_outputs
    JOIN standing USING (workflow, row_key)
    WHERE result IS NOT NULL
) s ON d.workflow = s.workflow AND d.k = s.row_key;

-- A source-wide block covers missing keys too. Propagate it to every
-- workflow driven by that source, including keys with no output row.
CREATE VIEW unavailable_sources AS
SELECT source
FROM blocked_sources

UNION ALL

SELECT '@' || w.workflow
FROM workflows w
JOIN blocked_sources b USING (source);

CREATE INDEX unavailable_idx ON unavailable_sources (source);

-- Compare each recorded read with the current key, including absence.
-- A blocked read consumed no value. Once the source is ready the function
-- must run again, even if the now-authoritative answer is also missing.
CREATE VIEW observed AS
SELECT
    w.eid,
    w.pos,
    i.producer,
    coalesce(i.invalid, false) OR b.source IS NOT NULL AS unavailable,
    w.blocked OR i.payload IS DISTINCT FROM w.expected AS changed
FROM witnesses w
LEFT JOIN inputs i ON w.source = i.source AND w.k = i.k
LEFT JOIN unavailable_sources b ON b.source = w.source;

-- Both kinds of mismatch invalidate an answer. Only a changed, available
-- input lets the function immediately compute a replacement.
CREATE VIEW direct_mismatches AS
SELECT eid, pos
FROM observed
WHERE unavailable OR changed

UNION ALL

SELECT eid, pos
FROM effect_issues

UNION ALL

SELECT eid, pos
FROM observation_issues;

CREATE INDEX direct_idx ON direct_mismatches (eid);

-- Helper calls refer to immutable child IDs. Output reads follow the
-- producer's current accepted proof, which can change on an equal return.
CREATE VIEW dependencies AS
SELECT eid, child
FROM children

UNION ALL

SELECT eid, producer
FROM observed
WHERE producer IS NOT NULL;

-- Propagate invalidity upwards through both edge kinds. UNION keeps one
-- row per affected evaluation even when several paths reach the same caller.
-- A restored witness removes its contribution to this set automatically.
CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (eid text) AS (
        SELECT eid
        FROM direct_mismatches

        UNION

        SELECT d.eid
        FROM dependencies d
        JOIN bad b ON d.child = b.eid
    )
SELECT *
FROM bad;

CREATE INDEX bad_idx ON invalid_evaluations (eid);

-- Fetch checks unavailable_sources as well as this keyed view at the same
-- timestamp. The separate source check protects reads of absent keys.
CREATE VIEW current_inputs AS
SELECT
    i.source,
    i.k,
    i.payload,
    i.invalid OR b.eid IS NOT NULL AS invalid
FROM inputs i
LEFT JOIN invalid_evaluations b ON i.producer = b.eid;

CREATE INDEX current_idx ON current_inputs (source, k);

-- Reporting retains the accepted value during repair. This flag tells SQL
-- readers whether its entire dependency graph is current at their timestamp.
CREATE VIEW decision_status AS
SELECT
    s.workflow,
    s.row_key,
    s.result IS NOT NULL AND b.eid IS NULL AS valid
FROM standing s
LEFT JOIN invalid_evaluations b USING (eid);

CREATE INDEX status_idx ON decision_status (workflow, row_key);

-- Removing a proof spans several bounded DELETE statements. A marker
-- excludes the proof from reuse before its first witness can disappear.
CREATE TABLE pruning (eid text);

-- Keep a single set of evaluation IDs across suspension. The old
-- decision remains a passive candidate until publication switches trees.
-- A standalone repair is reusable before a parent has recorded its edge.
-- Sequence numbers are confined to the seed of this recursion.
CREATE VIEW candidates AS
WITH MUTUALLY RECURSIVE
    reachable (eid text) AS (
        SELECT eid FROM latest

        UNION

        SELECT eid FROM standing

        UNION

        SELECT s.eid
        FROM spans s
        JOIN latest l ON s.owner = l.owner AND s.recorded_at_seq = l.seq

        UNION

        SELECT c.child
        FROM reachable r
        JOIN children c ON c.eid = r.eid
    )
SELECT * FROM reachable;

CREATE INDEX candidates_idx ON candidates (eid);

-- A completed proof can answer the same scoped function call whenever all
-- its evidence holds. eid breaks ties deterministically among valid answers.
CREATE VIEW reusable AS
SELECT DISTINCT ON (node_key)
    node_key,
    eid,
    result
FROM evaluations
LEFT JOIN invalid_evaluations b USING (eid)
LEFT JOIN pruning p USING (eid)
LEFT JOIN candidates c USING (eid)
WHERE b.eid IS NULL AND p.eid IS NULL
  AND (fn <> '$span' OR c.eid IS NOT NULL)
  AND result IS NOT NULL
ORDER BY node_key, eid;

CREATE INDEX reuse_idx ON reusable (node_key);

-- Only valid completed ranges can supply a boundary. Index the full
-- question so a converged state can reuse a suffix without visiting it.
CREATE VIEW reusable_spans AS
SELECT s.*, r.result
FROM reusable r
JOIN spans s USING (eid);

CREATE INDEX span_lookup_idx ON reusable_spans (seed, lo, width, incoming);

-- Recover the position of each affected read or call. A stale producer
-- repairs under its own driver, so its consumer waits. A stale helper
-- belongs to the caller and can be repaired along the current call path.
CREATE VIEW issues AS
SELECT eid, pos, blocked
FROM observation_issues

UNION ALL

SELECT eid, pos, false AS blocked
FROM effect_issues

UNION ALL

SELECT
    o.eid,
    o.pos,
    o.unavailable OR b.eid IS NOT NULL AS blocked
FROM observed o
LEFT JOIN invalid_evaluations b ON o.producer = b.eid
WHERE o.unavailable OR o.changed OR b.eid IS NOT NULL

UNION ALL

SELECT c.eid, c.pos, false
FROM children c
JOIN invalid_evaluations b ON c.child = b.eid;

-- A changed guard can remove every later call. Only the first affected
-- slot is justified by the unchanged prefix of the recorded execution.
CREATE VIEW first_issue AS
SELECT DISTINCT ON (eid) *
FROM issues
ORDER BY eid, pos;

-- A child with a valid replacement lets us compare the exact return the
-- caller consumed. Equality preserves the caller's computation, but its
-- edge must still move to the replacement proof to track future changes.
CREATE VIEW next_action AS
SELECT
    f.eid,
    f.pos,
    c.child,
    r.eid AS replacement,
    CASE
        WHEN f.blocked THEN 'wait'
        WHEN c.child IS NOT NULL AND r.eid IS NULL THEN 'descend'
        WHEN c.child IS NOT NULL AND e.result = r.result THEN 'repair'
        -- Structural parents have no executable body. A different left
        -- answer determines a new right question, including an early stop.
        WHEN s.width > 1 THEN 'compose'
        -- A changed local value, different child result or previously
        -- unfinished child requires re-entry into this function.
        ELSE 'invoke'
    END AS action
FROM first_issue f
LEFT JOIN spans s USING (eid)
LEFT JOIN children c USING (eid, pos)
LEFT JOIN evaluations e ON c.child = e.eid
LEFT JOIN reusable r ON e.node_key = r.node_key

UNION ALL

-- A cold observation in a helper can be waiting with no changed evidence.
-- Reach that open child only while the prefix still has no earlier issue.
SELECT c.eid, c.pos, c.child, NULL::text, 'descend'
FROM children c
JOIN evaluations e ON e.eid = c.child
LEFT JOIN first_issue f ON f.eid = c.eid
WHERE e.result IS NULL AND f.eid IS NULL;

CREATE INDEX next_idx ON next_action (eid);

-- Follow the selected calls down from each active root. The first wait,
-- repair or invocation ends the path. A stale, unused evaluation can lose
-- reusability without causing any work.
CREATE VIEW demanded AS
WITH MUTUALLY RECURSIVE
    path (owner text, eid text) AS (
        SELECT owner, eid
        FROM latest
        JOIN driving_keys USING (owner)

        UNION

        SELECT p.owner, a.child
        FROM path p
        JOIN next_action a USING (eid)
        WHERE a.action = 'descend'
    )
SELECT *
FROM path;

CREATE INDEX path_idx ON demanded (owner);

-- Expand a demanded structural question by exactly one level. A valid
-- left stop closes the parent at its actual end. Only a full continuation
-- permits a right edge, and its incoming state must match byte for byte.
-- Missing halves become ordered gaps, so demand keeps descending under
-- the same prefix checks as for an ordinary child call.
CREATE VIEW span_plan AS
SELECT
    d.owner,
    p.eid,
    l.eid AS left_id,
    r.eid AS right_id,
    CASE WHEN l.stopped THEN l.result ELSE r.result END AS result,
    CASE WHEN NOT l.stopped THEN l.outgoing END AS right_input
FROM demanded d
JOIN next_action a USING (eid)
JOIN spans p USING (eid)
LEFT JOIN reusable_spans l
    ON l.seed = p.seed
   AND l.lo = p.lo
   AND l.width = p.width / 2
   AND l.incoming = p.incoming
LEFT JOIN reusable_spans r
    ON NOT l.stopped
   AND r.seed = p.seed
   AND r.lo = l.actual_end
   AND r.width = l.width
   AND r.incoming = l.outgoing
WHERE a.action = 'compose';

CREATE INDEX span_plan_idx ON span_plan (owner, eid);

-- Only a cold wait on the current path or its first expired premise may
-- refresh. An obsolete permission check earlier in the trace wins even
-- if the provider is idle and the answer is already overdue.
CREATE VIEW needed_calls AS
SELECT DISTINCT
    d.owner,
    q.fingerprint,
    q.provider,
    q.args,
    coalesce(h.generation, 0) + 1 AS generation,
    q.meter,
    q.pool,
    q.reserve
FROM demanded d
JOIN observation_state q USING (eid)
LEFT JOIN first_issue f ON f.eid = d.eid
LEFT JOIN answer_heads h ON h.fingerprint = q.fingerprint
WHERE q.payload IS NULL
  AND (
      (q.expected IS NULL AND f.eid IS NULL)
      OR (q.expected IS NOT NULL AND f.pos = q.pos)
  );

CREATE INDEX needed_idx ON needed_calls (fingerprint);

-- A fresh check covers the driver, the full prefix and the child proof.
-- The immutable key includes the owner, function and exact arguments.
CREATE VIEW sealable AS
SELECT DISTINCT d.owner, p.step_key, e.result
FROM demanded d
JOIN proposals p USING (eid)
JOIN children c USING (eid)
JOIN latest l ON l.owner = d.owner
JOIN evaluations e ON e.eid = c.child AND e.node_key = p.step_key
LEFT JOIN invalid_evaluations b ON b.eid = l.eid
LEFT JOIN seals s ON s.step_key = p.step_key
WHERE b.eid IS NULL AND s.step_key IS NULL AND e.result IS NOT NULL;

CREATE INDEX sealable_idx ON sealable (owner);

-- Copy the selected path back to the root in one batch. The repair slot
-- supplies the replacement ID. Each ancestor points at the new copy below
-- it. This also lets the writer carry a blocked helper back to its caller.
-- A later mismatch can keep the copied root invalid until the next repair.
CREATE VIEW repair_path AS
WITH path AS (
    -- Collect only the direct child IDs of callers on the active path.
    -- The children of a proof are immutable and recorded together. A
    -- position map keeps the binding unambiguous without pulling in any
    -- payload from the sibling subtrees.
    SELECT
        d.owner,
        d.eid,
        a.pos,
        CASE WHEN a.action = 'repair' THEN a.replacement END AS replacement,
        jsonb_object_agg(c.pos::text, c.child) AS bindings
    FROM demanded d
    JOIN next_action a USING (eid)
    JOIN children c USING (eid)
    WHERE a.action IN ('descend', 'repair')
    GROUP BY d.owner, d.eid, a.pos, a.action, a.replacement
)
SELECT
    p.owner,
    p.eid,
    p.pos,
    p.eid = l.eid AS is_root,
    p.replacement,
    e.fn,
    e.args,
    e.result,
    p.bindings
FROM path p
JOIN evaluations e USING (eid)
JOIN latest l ON p.owner = l.owner;

CREATE INDEX repair_idx ON repair_path (owner);

-- A return or future timer publishes the reached declarations. The runtime
-- checks eligibility again at a fresh timestamp after recording the trace.
CREATE VIEW complete_decisions AS
SELECT l.owner, l.eid
FROM latest l
JOIN driving_keys d USING (owner)
JOIN evaluations e USING (eid)
LEFT JOIN invalid_evaluations b USING (eid)
LEFT JOIN acceptances a USING (owner, seq)
LEFT JOIN (
    SELECT DISTINCT owner FROM demanded JOIN timers USING (eid)
) t USING (owner)
WHERE (e.result IS NOT NULL OR t.owner IS NOT NULL)
  AND b.eid IS NULL
  AND a.seq IS NULL;

-- Use stable (owner, evaluation) membership. A repaired path replaces
-- only the copied ancestors. Shared descendants keep the same identity.
-- During suspension the accepted tree remains in place. Passive candidates
-- carry no new authority, even when their evidence is reusable.
CREATE VIEW decision_members AS
WITH MUTUALLY RECURSIVE
    member (owner text, eid text) AS (
        SELECT owner, eid FROM complete_decisions

        UNION

        SELECT s.owner, s.eid
        FROM standing s
        LEFT JOIN complete_decisions c USING (owner)
        WHERE c.owner IS NULL

        UNION

        SELECT m.owner, c.child
        FROM member m
        JOIN children c USING (eid)
    )
SELECT * FROM member;

CREATE INDEX decision_members_idx ON decision_members (owner, eid);

-- Two different leaves cannot independently own the same business key.
-- Hold the previous decision while an ambiguous proposal is outstanding.
CREATE VIEW duplicate_declarations AS
SELECT owner, resource
FROM decision_members
JOIN declarations USING (eid)
GROUP BY owner, resource
HAVING count(*) > 1;

CREATE INDEX duplicates_idx ON duplicate_declarations (owner);

CREATE VIEW publishable AS
SELECT c.*
FROM complete_decisions c
LEFT JOIN duplicate_declarations d USING (owner)
WHERE d.owner IS NULL;

CREATE INDEX publish_idx ON publishable (owner);

-- The runtime subscribes to this view and re-reads the current row by owner
-- before acting. Column order matches the runtime's Work record. Publication
-- accepts the current sequence. A new root attempt advances it by one.
CREATE VIEW work AS
-- A new owner has no trace to repair. Its first call uses the driver payload.
SELECT
    d.owner,
    d.workflow,
    d.row_key,
    coalesce(l.seq, 0) AS seq,
    'invoke'::text AS action,
    d.workflow AS fn,
    d.payload AS args,
    NULL::text AS eid
FROM driving_keys d
LEFT JOIN latest l USING (owner)
WHERE l.eid IS NULL

UNION ALL

-- Withdrawal requires confirmed absence. A duplicate key still appears in
-- grouped_inputs. A blocked source cannot establish absence. The source name
-- travels in args so the writer can record the negative driver witness.
SELECT
    l.owner,
    l.workflow,
    l.row_key,
    l.seq,
    'withdraw',
    l.workflow,
    w.source,
    l.eid
FROM latest l
JOIN workflows w USING (workflow)
LEFT JOIN grouped_inputs i ON i.source = w.source AND i.k = l.row_key
LEFT JOIN blocked_sources b ON b.source = w.source
WHERE NOT l.departed
  AND i.k IS NULL
  AND b.source IS NULL

UNION ALL

-- Only the actionable end of the demanded path reaches the worker or repair
-- writer. Roots use the current driver. A helper's arguments come from the
-- call reached through the unchanged prefix of its caller.
SELECT
    d.owner,
    d.workflow,
    d.row_key,
    l.seq,
    a.action,
    e.fn,
    CASE WHEN l.eid = a.eid THEN d.payload ELSE e.args END,
    a.eid
FROM driving_keys d
JOIN latest l USING (owner)
JOIN demanded p USING (owner)
JOIN next_action a ON p.eid = a.eid
JOIN evaluations e ON a.eid = e.eid
WHERE a.action IN ('invoke', 'repair', 'compose')

UNION ALL

-- Publication appends an acceptance for the existing attempt. All required
-- evidence is already stored, so this action needs no function arguments.
SELECT
    owner,
    workflow,
    row_key,
    seq,
    'publish',
    NULL::text,
    NULL::text,
    eid
FROM publishable
JOIN latest USING (owner, eid);

CREATE INDEX work_idx ON work (owner);
