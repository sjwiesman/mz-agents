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

CREATE TABLE observation_limits (provider text, ttl_ms bigint);

CREATE VIEW workflows AS SELECT * FROM drivers;

CREATE VIEW input_rows AS
SELECT source, k, payload
FROM input_heads
WHERE payload IS NOT NULL AND expires_ms IS NULL
UNION ALL
SELECT source, k, payload
FROM input_heads
WHERE payload IS NOT NULL AND mz_now() < expires_ms::mz_timestamp;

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
WHERE status = 'result' AND kind IN ('maintain', 'commit')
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
FROM resource_heads WHERE kind IN ('maintain', 'commit') AND status = 'refusal' AND target IS NOT NULL;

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

-- The fingerprint includes owner, provider version and exact arguments.
-- A refresh gets a new operation. Its settlement timestamp starts the TTL.
-- Rank before expiration so an old answer can never resurface.
CREATE VIEW answer_heads AS
SELECT
    o.resource AS fingerprint,
    o.epoch AS generation,
    CASE WHEN status = 'result' THEN '+' || result ELSE '-' || refusal END AS payload,
    CASE WHEN status = 'result' THEN settled_at + ttl_ms END AS expires_ms
FROM resource_heads o
JOIN observation_limits l ON o.action = l.provider
WHERE kind = 'observe' AND settlement IS NOT NULL;

CREATE VIEW current_answers AS
SELECT * FROM answer_heads WHERE expires_ms IS NULL
UNION ALL
SELECT * FROM answer_heads WHERE mz_now() < expires_ms::mz_timestamp;

CREATE INDEX answers_idx ON current_answers (fingerprint);

-- A seal is an authorized local copy of a child answer. The next invocation
-- consumes the frozen bytes without retaining a live edge to the child.
CREATE VIEW seals AS
SELECT resource AS step_key, result FROM operations
WHERE kind = 'seal' AND status = 'result';

CREATE VIEW step_values AS SELECT * FROM seals;
CREATE INDEX seals_idx ON step_values (step_key);
