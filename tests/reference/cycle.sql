-- The source is independent of the proposal log. Each key has unique,
-- increasing revisions. A null payload withdraws a row. Expiration removes
-- the newest revision without revealing an older value.
CREATE TABLE events (
    source text, k text, revision bigint, payload text, expires_ms bigint
);

CREATE TABLE drivers (workflow text, source text);
CREATE TABLE limits (budget text, capacity bigint, window_ms bigint);

CREATE VIEW input_heads AS
SELECT DISTINCT ON (source, k) *
FROM events
ORDER BY source, k, revision DESC;

CREATE VIEW current_inputs AS
SELECT source, k, payload, false AS invalid
FROM input_heads
WHERE payload IS NOT NULL AND expires_ms IS NULL
UNION ALL
SELECT source, k, payload, false AS invalid
FROM input_heads
WHERE payload IS NOT NULL AND mz_now() < expires_ms::mz_timestamp;

CREATE INDEX current_inputs_idx ON current_inputs (source, k);

-- The local source is complete, including negative lookups. Both relations
-- implement the indexed read interface used by the SDK evidence verifier.
CREATE VIEW unavailable_sources AS
SELECT source FROM drivers WHERE false;

CREATE DEFAULT INDEX ON unavailable_sources;

-- A reservation is one immutable attempt. Its ticket is the operation ID.
-- The submitted value freezes the provider arguments and both charges.
-- A reply is a separate surviving transaction, keyed by that exact ID.
CREATE VIEW reservations AS
SELECT
    ticket AS operation, epoch, body->>'owner' AS owner,
    body->>'proof' AS proof, body->>'resource' AS resource,
    body->>'kind' AS kind, body->>'action' AS action, body->>'subkey' AS subkey,
    body->>'target' AS target, body->>'previous' AS previous, body->>'receipt' AS receipt,
    body->>'budget' AS budget, body->>'bucket' AS bucket, (body->>'cost')::bigint AS cost,
    body->>'meter' AS meter, body->>'pool' AS pool, (body->>'reserve')::bigint AS reserve
FROM (
    SELECT ticket, epoch, val::jsonb AS body FROM committed_writes WHERE scope = 'reserve'
) r;

CREATE INDEX reservation_idx ON reservations (operation);

CREATE VIEW operations AS
SELECT r.*, s.ticket AS settlement, s.epoch AS settled_at,
       s.val::jsonb->>'status' AS status, s.val::jsonb->>'result' AS result,
       s.val::jsonb->>'refusal' AS refusal, (s.val::jsonb->>'units')::bigint AS units
FROM reservations r
LEFT JOIN heads s ON s.scope = 'settle' AND s.k = r.operation;

CREATE INDEX operations_idx ON operations (operation);

-- A skipped attempt never left the runtime. It cannot claim a commit
-- identity or replace a held value. An open attempt prevents a new request
-- on its resource. Other resources of this owner are independent.
CREATE VIEW resource_heads AS
SELECT DISTINCT ON (resource) *
FROM operations
WHERE status IS DISTINCT FROM 'skipped'
ORDER BY resource, epoch DESC, operation DESC;

CREATE INDEX resource_heads_idx ON resource_heads (resource);

CREATE VIEW applied AS
SELECT DISTINCT ON (resource) *
FROM operations
WHERE status = 'result'
ORDER BY resource, epoch DESC, operation DESC;

CREATE INDEX applied_idx ON applied (resource);

-- A refusal is an answer for its exact target. A failed update leaves
-- the previous successful holding intact. During a provider call neither
-- value may be consumed until the outcome is known.
CREATE VIEW effect_results AS
SELECT a.resource, a.target, a.operation, a.result, a.refusal
FROM applied a JOIN resource_heads h USING (resource)
WHERE h.settlement IS NOT NULL AND a.target IS NOT NULL
UNION ALL
SELECT resource, target, operation, result, refusal
FROM resource_heads WHERE status = 'refusal' AND target IS NOT NULL;

CREATE INDEX effect_results_idx ON effect_results (resource, target);

-- Keep the full reservation until the provider settles. A completed charge
-- stays in its rolling window measured from the native settlement time.
-- Cleanup consumes a separate provider lane and no business capacity.
CREATE VIEW charges AS
SELECT operation, 'business'::text AS lane, budget, bucket, cost AS units, settled_at
FROM operations
WHERE budget IS NOT NULL AND status IS DISTINCT FROM 'skipped'
UNION ALL
SELECT operation, CASE WHEN target IS NULL THEN 'cleanup' ELSE 'provider' END,
       meter, pool, coalesce(units, reserve), settled_at
FROM operations
WHERE meter IS NOT NULL AND status IS DISTINCT FROM 'skipped';

CREATE VIEW active_charges AS
SELECT * FROM charges WHERE settled_at IS NULL
UNION ALL
SELECT c.operation, c.lane, c.budget, c.bucket, c.units, c.settled_at
FROM charges c JOIN limits l ON c.budget = l.budget
WHERE settled_at IS NOT NULL AND mz_now() < (settled_at + window_ms)::mz_timestamp;

CREATE VIEW budget_usage AS
SELECT lane, budget, bucket, sum(units) AS used
FROM active_charges
GROUP BY lane, budget, bucket;

CREATE INDEX usage_idx ON budget_usage (lane, budget, bucket);

-- The most recent surviving evaluation owns a proof. A proof is private
-- until its reads and consumed receipts agree with current indexed state.
CREATE VIEW proofs AS
SELECT k AS owner, ticket AS proof, val::jsonb AS body, val::jsonb->>'result' AS result
FROM heads WHERE scope = 'proof';

CREATE INDEX proofs_idx ON proofs (owner);

CREATE VIEW invalid AS
SELECT p.proof
FROM proofs p, jsonb_array_elements(p.body->'reads') w
LEFT JOIN current_inputs i ON i.source = w.value->>0 AND i.k = w.value->>1
WHERE i.payload IS DISTINCT FROM (w.value->>2)
UNION
SELECT p.proof
FROM proofs p, jsonb_array_elements_text(p.body->'receipts') r
LEFT JOIN effect_results e ON e.operation = r.value
WHERE e.operation IS NULL;

CREATE VIEW live AS
SELECT p.* FROM proofs p
WHERE NOT EXISTS (SELECT 1 FROM invalid i WHERE i.proof = p.proof);

CREATE INDEX live_idx ON live (owner);

-- This projection contains current completed returns. A pending await,
-- obsolete evidence or withdrawn driver cannot publish a value.
CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT owner, result::jsonb AS value FROM live WHERE result IS NOT NULL;

CREATE INDEX outputs_idx ON workflow_outputs (owner);

CREATE VIEW declarations AS
SELECT p.owner, p.proof, d.value->>'resource' AS resource,
       d.value->>'kind' AS kind, d.value->>'action' AS action, d.value->>'key' AS subkey,
       d.value->>'payload' AS target, d.value->>'budget' AS budget, d.value->>'bucket' AS bucket,
       (d.value->>'cost')::bigint AS cost, d.value->>'meter' AS meter, d.value->>'pool' AS pool,
       (d.value->>'reserve')::bigint AS reserve, (d.value->>'awaited')::bool AS awaited
FROM live p, jsonb_array_elements(p.body->'declarations') d;

-- Include tombstones only for owners that have actually run. A negative
-- driver witness can authorize cleanup and becomes stale on reappearance.
CREATE VIEW driver_rows AS
SELECT d.workflow || ':' || h.k AS owner, d.workflow, d.source, h.k, i.payload
FROM drivers d JOIN input_heads h USING (source)
LEFT JOIN current_inputs i USING (source, k);

CREATE VIEW evaluate AS
SELECT d.* FROM driver_rows d
LEFT JOIN live l USING (owner)
WHERE (l.proof IS NULL AND (d.payload IS NOT NULL OR EXISTS (
    SELECT 1 FROM proofs p WHERE p.owner = d.owner
))) OR EXISTS (
    SELECT 1 FROM declarations x JOIN effect_results e USING (resource, target)
    WHERE x.owner = d.owner AND x.awaited
);

CREATE INDEX evaluate_idx ON evaluate (owner);

-- Only awaited requests may proceed from a suspended proof. A complete
-- decision or confirmed departure may clear an omitted holding. There is
-- no clear while waiting for a new decision or a receipt.
CREATE VIEW wanted AS
SELECT d.owner, d.proof, d.resource, d.kind, d.action, d.subkey, d.target,
       d.budget, d.bucket, d.cost, d.meter, d.pool, d.reserve
FROM declarations d JOIN live l USING (owner, proof)
WHERE l.result IS NOT NULL OR d.awaited
UNION ALL
SELECT a.owner, l.proof, a.resource, a.kind, a.action, a.subkey, NULL::text,
       NULL::text, ''::text, 0::bigint, a.meter, a.pool, a.reserve
FROM applied a JOIN live l USING (owner)
WHERE a.kind = 'maintain' AND a.target IS NOT NULL
  AND (l.result IS NOT NULL OR (l.body->>'departed')::bool)
  AND NOT EXISTS (SELECT 1 FROM declarations d WHERE d.resource = a.resource);

CREATE INDEX wanted_idx ON wanted (owner, resource);

-- Select the difference against settled state. An existing commit identity
-- is permanent even if a different owner proposes different arguments.
CREATE VIEW differences AS
SELECT w.*, a.target AS previous, CASE WHEN a.target IS NOT NULL THEN a.result END AS receipt
FROM wanted w
LEFT JOIN resource_heads h USING (resource)
LEFT JOIN applied a USING (resource)
WHERE h.operation IS NULL OR (
    w.kind = 'maintain' AND h.settlement IS NOT NULL
    AND w.target IS DISTINCT FROM h.target AND w.target IS DISTINCT FROM a.target
);

CREATE VIEW ready AS
SELECT d.*
FROM differences d
LEFT JOIN limits b ON b.budget = d.budget
LEFT JOIN limits m ON m.budget = d.meter
LEFT JOIN budget_usage u ON u.lane = 'business' AND u.budget = d.budget AND u.bucket = d.bucket
LEFT JOIN budget_usage v ON v.lane = CASE WHEN d.target IS NULL THEN 'cleanup' ELSE 'provider' END
    AND v.budget = d.meter AND v.bucket = d.pool
WHERE (d.budget IS NULL OR coalesce(u.used, 0) + d.cost <= b.capacity)
  AND (d.meter IS NULL OR coalesce(v.used, 0) + d.reserve <= m.capacity);

CREATE INDEX ready_idx ON ready (owner, resource);

-- One positive outbox update per closed reservation. The dispatcher reads
-- the exact operation again immediately before sending. Stale authority
-- produces a skipped settlement, including when an external TTL expires.
CREATE VIEW delivery AS
SELECT o.*, EXISTS (
    SELECT 1 FROM wanted w WHERE w.proof = o.proof AND w.resource = o.resource
      AND w.target IS NOT DISTINCT FROM o.target
) AS authorized
FROM operations o WHERE o.settlement IS NULL;

CREATE INDEX delivery_idx ON delivery (operation);

CREATE VIEW work AS
SELECT 'evaluate'::text AS kind, owner, ''::text AS resource FROM evaluate
UNION ALL
SELECT 'reserve', owner, resource FROM ready;

CREATE INDEX work_idx ON work (owner, resource);
