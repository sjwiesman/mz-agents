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
FROM drivers w
JOIN grouped_inputs i USING (source)
LEFT JOIN blocked_sources b USING (source);

-- Completed business keys leave demand permanently. An overlapping
-- page must wait for the application to supply a new, disjoint page.
-- A page owner remains reusable even when every result is a refusal.
CREATE VIEW final_members AS
SELECT d.workflow, d.k, d.k AS business_key
FROM driver_keys d JOIN finalizers f USING (workflow)
WHERE f.items IS NULL

UNION ALL

-- A malformed member retains its position with a NULL key. The
-- distinct count below then rejects the whole page.
SELECT p.workflow, p.k,
       CASE WHEN jsonb_typeof(item.value->p.key_field) = 'string'
            THEN nullif(item.value->>p.key_field, '') END
FROM (
    SELECT d.workflow, d.k, f.key_field, f.page_limit, d.payload::jsonb->f.items AS page
    FROM driver_keys d JOIN finalizers f USING (workflow)
    WHERE f.items IS NOT NULL AND NOT d.invalid
) p
CROSS JOIN LATERAL jsonb_array_elements(
    CASE WHEN jsonb_typeof(p.page) = 'array' THEN
        CASE WHEN jsonb_array_length(p.page) <= p.page_limit THEN p.page END
    END
) item;

CREATE VIEW eligible_finals AS
SELECT m.workflow, m.k
FROM final_members m
LEFT JOIN final_bindings o ON o.workflow = m.workflow AND o.row_key = m.business_key
GROUP BY m.workflow, m.k
HAVING count(o.row_key) = 0 AND count(DISTINCT m.business_key) = count(*);

-- Only an unambiguous, ready input can start or resume a root. Workflow
-- names are identifiers, so the first colon separates them from any text key.
CREATE VIEW driving_keys AS
SELECT
    workflow || ':' || k AS owner,
    workflow,
    k AS row_key,
    payload
FROM driver_keys d
WHERE NOT invalid AND (
    NOT EXISTS (SELECT 1 FROM finalizers f WHERE f.workflow = d.workflow)
    OR EXISTS (SELECT 1 FROM eligible_finals e WHERE e.workflow = d.workflow AND e.k = d.k)
);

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
FROM (
    SELECT * FROM driver_keys d
    WHERE NOT EXISTS (SELECT 1 FROM finalizers f WHERE f.workflow = d.workflow)
) d
FULL OUTER JOIN candidate_outputs s ON d.workflow = s.workflow AND d.k = s.row_key

UNION ALL

-- Absence is observable until publication. A permanent row has no
-- live producer edge and survives withdrawal of its original driver.
SELECT '@' || workflow, row_key, encoded, false, NULL::text FROM final_outputs

UNION ALL

-- A missing supply suspends a final allocation. Only its first
-- authoritative report can wake this internal absence witness.
SELECT '@$limit', k, val, false, NULL::text
FROM heads WHERE scope = 'limit' AND val IS NOT NULL AND val <> 'null';

-- A source-wide block covers missing keys too. Propagate it to every
-- workflow driven by that source, including keys with no output row.
CREATE VIEW unavailable_sources AS
SELECT source
FROM blocked_sources

UNION ALL

SELECT '@' || w.workflow
FROM drivers w
JOIN blocked_sources b USING (source)
WHERE NOT EXISTS (SELECT 1 FROM finalizers f WHERE f.workflow = w.workflow);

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
FROM reads_by_node w
LEFT JOIN inputs i ON w.source = i.source AND w.k = i.k
LEFT JOIN unavailable_sources b ON b.source = w.source;

-- A witness can be stale locally or depend on another proof, or both.
-- An unavailable input must wait. A stale producer also repairs under
-- its own driver. Only an ordinary child can be repaired by this caller.
CREATE VIEW witnesses AS
SELECT eid, pos, unavailable OR changed AS stale, unavailable AS blocked,
       producer AS dependency, true AS external
FROM observed

UNION ALL

SELECT eid, pos, true, blocked, NULL, false FROM observation_issues

UNION ALL

SELECT eid, pos, true, false, NULL, false FROM effect_issues

UNION ALL

-- A settled seal wakes the caller through effect_issues. Only the final
-- call loses its dependency. An earlier use of the same child stays live.
SELECT c.eid, c.pos, false, false, c.child, false
FROM children c
WHERE NOT EXISTS (
    SELECT 1 FROM proposals_by_node p JOIN step_values USING (step_key)
    WHERE p.eid = c.eid AND p.pos = c.pos
);

CREATE INDEX witnesses_idx ON witnesses (eid);

CREATE VIEW dependencies AS
SELECT eid, dependency AS child FROM witnesses WHERE dependency IS NOT NULL;

-- Propagate invalidity upwards through both edge kinds. UNION keeps one
-- row per affected evaluation even when several paths reach the same caller.
-- A restored witness removes its contribution to this set automatically.
CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (eid text) AS (
        SELECT eid
        FROM witnesses WHERE stale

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

-- A completed proof can answer the same scoped function call whenever all
-- its evidence holds. eid breaks ties deterministically among valid answers.
CREATE VIEW reusable AS
SELECT DISTINCT ON (node_key)
    node_key,
    eid,
    result
FROM evaluations
LEFT JOIN invalid_evaluations b USING (eid)
WHERE b.eid IS NULL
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

-- Use the same witness for validity and for the first repair position.
-- A changed output whose producer is still invalid must wait even if
-- the previously consumed bytes already differ.
CREATE VIEW issues AS
SELECT w.eid, w.pos, w.blocked OR (w.external AND b.eid IS NOT NULL) AS blocked
FROM witnesses w
LEFT JOIN invalid_evaluations b ON w.dependency = b.eid
WHERE w.stale OR b.eid IS NOT NULL;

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
    q.quotes
FROM demanded d
JOIN observation_state q USING (eid)
LEFT JOIN first_issue f ON f.eid = d.eid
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
JOIN proposals_by_node p USING (eid)
JOIN children c USING (eid, pos)
JOIN latest l ON l.owner = d.owner
JOIN evaluations e ON e.eid = c.child AND e.node_key = p.step_key
LEFT JOIN invalid_evaluations b ON b.eid = l.eid
LEFT JOIN step_values s ON s.step_key = p.step_key
WHERE b.eid IS NULL AND s.step_key IS NULL AND e.result IS NOT NULL;

CREATE INDEX sealable_idx ON sealable (owner);

-- Copy the selected path back to the root in one batch. The repair slot
-- supplies the replacement ID. Each ancestor points at the new copy below
-- it. This also lets the writer carry a blocked helper back to its caller.
-- A later mismatch can keep the copied root invalid until the next repair.
-- The immutable node body already contains ordered bindings and every
-- local witness. The indexed path never expands a sibling subtree.
CREATE VIEW repair_path AS
SELECT d.owner, d.eid, a.pos, d.eid = l.eid AS is_root, a.replacement, n.body
FROM demanded d
JOIN next_action a USING (eid)
JOIN nodes n USING (eid)
JOIN latest l ON l.owner = d.owner
WHERE a.action IN ('descend', 'repair');

CREATE INDEX repair_idx ON repair_path (owner);

-- A hint is only a prompt to re-read this row at a fresh pin.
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
JOIN drivers w USING (workflow)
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
WHERE a.action IN ('invoke', 'repair', 'compose');

CREATE INDEX work_idx ON work (owner);
