-- Each batch belongs to a single surviving ticket. Edges can refer to
-- earlier winners or to nodes in this batch. No row from a rejected batch
-- can participate in a cache lookup, a repair or a provider request.
CREATE VIEW nodes AS
SELECT w.ticket, w.epoch, n.value->>'eid' AS eid, n.value AS body
FROM committed_writes w, jsonb_array_elements(w.val::jsonb) n
WHERE w.scope = 'nodes';

CREATE INDEX nodes_idx ON nodes (eid);

-- A root write and its new nodes win together. A completed child repair
-- can populate the cache without replacing the owner. The shared graph
-- uses seq only for equality here. Its value is the native root epoch.
CREATE VIEW attempts AS
SELECT k AS owner, epoch AS seq, val::jsonb->>'eid' AS eid,
       val::jsonb->>'workflow' AS workflow, val::jsonb->>'key' AS row_key,
       (val::jsonb->>'departed')::bool AS departed
FROM committed_writes WHERE scope = 'proof';

CREATE VIEW latest AS
SELECT DISTINCT ON (owner) * FROM attempts ORDER BY owner, seq DESC;

CREATE INDEX latest_idx ON latest (owner);

CREATE VIEW spans AS
SELECT eid, s->>1 AS seed, (s->>2)::bigint AS lo, (s->>3)::bigint AS width,
       s->>4 AS incoming, (s->>5)::bigint AS actual_end, (s->>6)::bool AS stopped,
       s->>7 AS outgoing, (s->>8)::bool AS gap, owner, recorded_at_seq
FROM (
    SELECT eid, body->'span' AS s, body->>'owner' AS owner,
           (body->>'recorded_at_seq')::bigint AS recorded_at_seq
    FROM nodes WHERE body->>'fn' = '$span'
) ranges;

-- Positions preserve execution order across reads, calls and waits.
-- The same projections support pinned fetches and path-only repair.
CREATE VIEW children AS
SELECT eid, (c.value->>0)::int AS pos, c.value->>1 AS child
FROM nodes, jsonb_array_elements(body->'children') c;

CREATE INDEX calls_idx ON children (eid);
CREATE INDEX parents_idx ON children (child);

-- A suspension shortens the active path. Retain the last complete
-- tree as a passive source of reusable spans until replacement or
-- withdrawal. Its declarations and return have no independent authority.
CREATE VIEW standing AS
SELECT DISTINCT ON (owner) a.*, n.body->>'result' AS result
FROM attempts a JOIN nodes n USING (eid)
WHERE n.body->>'result' IS NOT NULL OR a.departed
ORDER BY owner, seq DESC;

-- Reuse and retention must agree even while a checkpoint is being
-- written. Standalone results recorded against this root can still be
-- bound by an upcoming repair. Advancing the owner conflicts with any
-- proposal pinned to the previous set of reusable nodes.
CREATE VIEW retained_roots AS
SELECT owner, seq, eid, true AS active FROM latest
UNION ALL
SELECT s.owner, s.seq, s.eid, false
FROM standing s JOIN latest l USING (owner)
WHERE s.eid <> l.eid;

-- Follow exact identities once for both membership and retention.
-- A subtree can be reachable in both roles. Sharing a passive ancestor
-- must never promote its declarations to the active decision.
CREATE VIEW reachability AS
WITH MUTUALLY RECURSIVE
    reach (owner text, eid text, active bool) AS (
        SELECT owner, eid, active FROM retained_roots
        UNION
        SELECT l.owner, n.eid, false FROM nodes n JOIN latest l
          ON n.body->>'owner' = l.owner
         AND (n.body->>'recorded_at_seq')::bigint = l.seq
        UNION
        SELECT r.owner, c.child, r.active FROM reach r JOIN children c USING (eid)
    )
SELECT * FROM reach;

CREATE INDEX reachability_idx ON reachability (eid);

CREATE VIEW members AS SELECT owner, eid FROM reachability WHERE active;
CREATE INDEX members_idx ON members (owner, eid);

CREATE VIEW retained AS SELECT DISTINCT eid FROM reachability;
CREATE INDEX retained_idx ON retained (eid);

-- A discarded seed cannot supply a cache hit, even before collection.
CREATE VIEW known_seeds AS SELECT DISTINCT seed FROM spans JOIN retained USING (eid);
CREATE INDEX seeds_idx ON known_seeds (seed);

CREATE VIEW evaluations AS
SELECT eid, body->>'key' AS node_key, body->>'fn' AS fn,
       body->>'args' AS args, body->>'result' AS result
FROM nodes JOIN retained USING (eid);

CREATE INDEX evaluations_idx ON evaluations (eid);

CREATE VIEW reads_by_node AS
SELECT eid, (r.value->>0)::int AS pos, r.value->>1 AS source,
       r.value->>2 AS k, r.value->>3 AS expected, (r.value->>4)::bool AS blocked
FROM nodes, jsonb_array_elements(body->'reads') r;

CREATE INDEX reads_idx ON reads_by_node (eid);

CREATE VIEW declarations_by_node AS
SELECT eid, (d.value->>'pos')::int AS pos, d.value->>'resource' AS resource,
       d.value->>'kind' AS kind, d.value->>'action' AS action, d.value->>'key' AS subkey,
       d.value->>'payload' AS payload, d.value->'quotes' AS quotes, (d.value->>'awaited')::bool AS awaited,
       (d.value->>'promote_ms')::bigint AS promote_ms,
       (d.value->>'can_update')::bool AS can_update,
       nullif(d.value->'allocation', 'null'::jsonb) AS allocation,
       body->>'owner' AS declarer
FROM nodes, jsonb_array_elements(body->'declarations') d;

CREATE INDEX declarations_idx ON declarations_by_node (eid);

CREATE VIEW receipts_by_node AS
SELECT eid, (r.value->>0)::int AS pos, r.value->>1 AS operation
FROM nodes, jsonb_array_elements(body->'receipts') r;

CREATE INDEX receipts_idx ON receipts_by_node (eid);

CREATE VIEW observations_by_node AS
SELECT eid, (q.value->>'pos')::int AS pos, q.value->>'fingerprint' AS fingerprint,
       q.value->>'name' AS provider, q.value->>'args' AS args, q.value->>'expected' AS expected,
       q.value->'quotes' AS quotes
FROM nodes, jsonb_array_elements(body->'observations') q;

CREATE INDEX observations_idx ON observations_by_node (eid);

CREATE VIEW observation_state AS
SELECT q.*, a.payload FROM observations_by_node q LEFT JOIN current_answers a USING (fingerprint);

CREATE VIEW observation_issues AS
SELECT eid, pos, payload IS NULL AS blocked
FROM observation_state
WHERE expected IS NOT NULL AND expected IS DISTINCT FROM payload;

CREATE VIEW proposals_by_node AS
-- A proposal always ends with the child it wants to seal. Bind this
-- occurrence by position, since an earlier call can share the child ID.
SELECT eid, body->>'proposal' AS step_key, (body->'children'->-1->>0)::int AS pos
FROM nodes WHERE body->>'proposal' IS NOT NULL;

CREATE INDEX proposals_idx ON proposals_by_node (eid);

CREATE VIEW timers_by_node AS
SELECT eid, (body->>'deadline')::bigint AS deadline_ms
FROM nodes WHERE body->>'deadline' IS NOT NULL;

CREATE INDEX timers_idx ON timers_by_node (eid);

-- Pending members of a mixed await disappear independently. Its terminal
-- slot becomes actionable only when the entire group has answers.
CREATE VIEW pending AS
SELECT d.* FROM declarations_by_node d
LEFT JOIN effect_results r ON d.resource = r.resource AND d.payload = r.target
    AND (r.reader IS NULL OR r.reader = d.declarer)
    AND (r.mode IS NULL OR r.mode = d.kind)
WHERE d.awaited AND r.operation IS NULL;

CREATE VIEW waiting_nodes AS
SELECT eid FROM declarations_by_node WHERE awaited
UNION
SELECT eid FROM observations_by_node WHERE expected IS NULL;

CREATE VIEW incomplete_nodes AS
SELECT eid FROM pending
UNION
SELECT eid FROM observation_state WHERE expected IS NULL AND payload IS NULL;

CREATE VIEW effect_issues AS
SELECT eid, 0 AS pos FROM spans WHERE gap
UNION ALL
SELECT w.eid, w.pos FROM receipts_by_node w
LEFT JOIN effect_results r USING (operation) WHERE r.operation IS NULL
UNION ALL
SELECT eid, 2147483647 FROM timers_by_node WHERE mz_now() >= deadline_ms::mz_timestamp
UNION ALL
SELECT eid, 2147483647 FROM (
    SELECT eid FROM waiting_nodes EXCEPT SELECT eid FROM incomplete_nodes
) ready
UNION ALL
SELECT eid, 2147483647 FROM proposals_by_node JOIN step_values USING (step_key);

CREATE VIEW collisions AS
SELECT owner, resource FROM members JOIN declarations_by_node USING (eid)
GROUP BY owner, resource HAVING count(*) > 1;

CREATE INDEX collisions_idx ON collisions (owner);

-- A consumer must check the producer's transitive evidence at its pin.
-- Keep the candidate separate from the final output to avoid a SQL cycle.
CREATE VIEW candidate_outputs AS
SELECT s.workflow, s.row_key, s.result AS encoded, s.eid
FROM standing s JOIN latest l USING (owner, eid)
WHERE s.result IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM collisions c WHERE c.owner = s.owner);
