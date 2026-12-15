CREATE TABLE deployment (manifest text);
CREATE VIEW installed AS SELECT * FROM deployment;
CREATE DEFAULT INDEX ON installed;

-- A NULL field selects a fresh quantity observable. Each provider is
-- bound to one allocation, with an identical target and business key.
CREATE TABLE applications (allocation text, provider text);
CREATE TABLE capacities (prefix text, source text, field text, price_field text);
CREATE TABLE guarded_sources (source text);
-- NULL items means one decision per driver. A page names the ordered
-- array and the business key field in each element.
CREATE TABLE finalizers (workflow text, items text, key_field text, page_limit bigint);
CREATE TABLE drivers (workflow text, source text);
CREATE TABLE limits (budget text, capacity bigint, window_ms bigint);

CREATE TABLE observation_limits (provider text, ttl_ms bigint);

-- A reservation is one immutable attempt. Its ticket is the operation ID.
-- The submitted value freezes the provider arguments and all quotes.
-- Only local allocations can propose their own settlement atomically.
CREATE VIEW reservations AS
SELECT
    ticket AS operation, epoch, body->>'owner' AS owner,
    body->>'proof' AS proof, body->>'resource' AS resource,
    body->>'kind' AS kind, body->>'action' AS action, body->>'subkey' AS subkey,
    (body->>'held_since')::bigint AS held_since, body->>'receipt_operation' AS receipt_operation,
    body->>'target' AS target, body->>'previous' AS previous, body->>'receipt' AS receipt,
    body->'quotes' AS quotes, nullif(body->'allocation', 'null'::jsonb) AS allocation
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

-- Carry the start of uninterrupted ownership across replacements. A
-- release ends it even when the next request has the same owner and key.
CREATE VIEW confirmed AS
SELECT DISTINCT ON (resource) *,
       CASE WHEN target IS NOT NULL THEN coalesce(held_since, settled_at) END AS since_ms
FROM operations
WHERE status = 'result' AND kind IN ('maintain', 'commit', 'promote')
ORDER BY resource, epoch DESC, operation DESC;

CREATE INDEX confirmed_resource_idx ON confirmed (resource);
CREATE INDEX confirmed_idx ON confirmed (owner);

-- A competing refusal does not change the resource. Keep each negative
-- answer against the same applied state so owners cannot wake each other
-- into a cycle of failed acquisitions. A success changes that state.
CREATE VIEW current_refusals AS
SELECT DISTINCT ON (o.resource, o.kind, o.owner, o.target) o.*
FROM operations o LEFT JOIN confirmed a USING (resource)
WHERE o.kind IN ('maintain', 'commit') AND o.status = 'refusal'
  AND (a.operation IS NULL OR o.epoch > a.epoch)
ORDER BY o.resource, o.kind, o.owner, o.target, o.epoch DESC, o.operation DESC;

-- NULL reader or mode means any owner or lifecycle can reuse the result.
-- A local promotion leaves the underlying holding visible until it settles.
-- Promotion also preserves the provider operation ID across checkpoints.
-- The original reader stays valid while waiting commit readers wake up.
CREATE VIEW effect_results AS
SELECT a.resource, a.target, coalesce(a.receipt_operation, a.operation) AS operation,
       a.result, a.refusal,
       CASE WHEN a.kind = 'maintain' THEN a.owner END AS reader,
       CASE WHEN a.kind = 'maintain' THEN a.kind END AS mode,
       CASE WHEN a.kind = 'commit' THEN a.owner END AS acquired_by
FROM confirmed a JOIN resource_heads h USING (resource)
WHERE (h.settlement IS NOT NULL OR h.kind = 'promote') AND a.target IS NOT NULL
UNION ALL
SELECT resource, target, operation, result, refusal,
       CASE WHEN kind = 'maintain' THEN owner END, kind, NULL
FROM current_refusals WHERE target IS NOT NULL;

CREATE INDEX effect_results_idx ON effect_results (resource, target);

-- Keep the full reservation until the provider settles. A completed charge
-- stays in its rolling window measured from the native settlement time.
-- Cleanup consumes a separate provider lane and no business capacity.
-- The business charge is fixed. Only the provider reports actual usage.
CREATE VIEW charges AS
SELECT o.operation, q.key AS lane, q.value->>0 AS budget, q.value->>1 AS bucket,
       CASE WHEN q.key = 'business' THEN (q.value->>2)::bigint
            ELSE coalesce(o.units, (q.value->>2)::bigint) END AS units,
       o.settled_at
FROM operations o, jsonb_each(o.quotes) q
WHERE o.status IS DISTINCT FROM 'skipped';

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
CREATE VIEW step_values AS
SELECT resource AS step_key, result FROM operations
WHERE kind = 'seal' AND status = 'result';

CREATE INDEX seals_idx ON step_values (step_key);
