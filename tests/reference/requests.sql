RESET search_path;

-- Only the current graph can publish or authorize actions. An ambiguous
-- declaration blocks the owner, including release of prior holdings.
CREATE VIEW live AS
SELECT l.owner, l.eid AS proof, l.departed, e.result
FROM latest l JOIN evaluations e USING (eid)
WHERE NOT EXISTS (SELECT 1 FROM invalid_evaluations i WHERE i.eid = l.eid)
  AND NOT EXISTS (SELECT 1 FROM collisions c WHERE c.owner = l.owner);

CREATE INDEX live_idx ON live (owner);

CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT owner, result::jsonb AS value FROM live WHERE result IS NOT NULL;

CREATE INDEX outputs_idx ON workflow_outputs (owner);

-- A completed decision, confirmed withdrawal or future sleep establishes
-- the full desired set. Other suspensions authorize only explicit awaits.
CREATE VIEW decided AS
SELECT l.* FROM live l
WHERE result IS NOT NULL OR departed OR EXISTS (
    SELECT 1 FROM demanded d JOIN timers USING (eid) WHERE d.owner = l.owner
);

CREATE VIEW desired AS
SELECT m.owner, d.* FROM members m JOIN declarations d USING (eid);

CREATE VIEW wanted AS
SELECT d.owner, l.proof, d.resource, d.kind, d.action, d.subkey, d.payload AS target,
       d.budget, d.bucket, d.cost, d.meter, d.pool, d.reserve
FROM desired d JOIN live l USING (owner)
WHERE d.awaited OR EXISTS (SELECT 1 FROM decided x WHERE x.owner = l.owner)

UNION ALL

SELECT a.owner, l.proof, a.resource, a.kind, a.action, a.subkey, NULL::text,
       NULL::text, ''::text, 0::bigint, a.meter, a.pool, a.reserve
FROM applied a JOIN decided l USING (owner)
WHERE a.kind = 'maintain' AND a.target IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM desired d WHERE d.resource = a.resource)

UNION ALL

-- Expired answers invalidate their callers. The shared graph selects
-- the first demanded question whose earlier guards are still valid.
SELECT n.owner, l.eid, n.fingerprint, 'observe', n.provider, '', n.args,
       NULL, '', 0, n.meter, n.pool, n.reserve
FROM needed_calls n JOIN latest l USING (owner)

UNION ALL

-- A step passes the same fresh dispatch check as a remote operation.
-- The executor copies the proposed answer locally and charges nothing.
SELECT s.owner, l.proof, s.step_key, 'seal', '', '', s.result,
       NULL, '', 0, NULL, '', 0
FROM sealable s JOIN live l USING (owner);

CREATE INDEX wanted_idx ON wanted (owner, resource);

-- Select the difference against settled state. An existing commit identity
-- is permanent even if a different owner proposes different arguments.
CREATE VIEW differences AS
SELECT w.*, a.target AS previous, CASE WHEN a.target IS NOT NULL THEN a.result END AS receipt
FROM wanted w
LEFT JOIN resource_heads h USING (resource)
LEFT JOIN applied a USING (resource)
WHERE h.operation IS NULL OR (
    w.kind = 'observe' AND h.settlement IS NOT NULL
) OR (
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

CREATE VIEW hints AS
SELECT 'evaluate'::text AS kind, owner, ''::text AS resource FROM work
UNION ALL
SELECT 'reserve', owner, resource FROM ready;

CREATE INDEX hints_idx ON hints (owner, resource);
