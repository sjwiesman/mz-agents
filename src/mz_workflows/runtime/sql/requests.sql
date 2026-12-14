-- Only the current graph can publish or authorize actions. An ambiguous
-- declaration blocks the owner, including release of prior holdings.
CREATE VIEW live AS
SELECT l.owner, l.eid AS proof, l.departed, e.result
FROM latest l JOIN evaluations e USING (eid)
WHERE NOT EXISTS (SELECT 1 FROM invalid_evaluations i WHERE i.eid = l.eid)
  AND NOT EXISTS (SELECT 1 FROM collisions c WHERE c.owner = l.owner);

CREATE INDEX live_idx ON live (owner);

CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT l.owner, a.workflow, a.row_key, l.result AS encoded, l.result::jsonb AS value
FROM live l JOIN latest a USING (owner)
WHERE l.result IS NOT NULL;

CREATE INDEX output_key_idx ON workflow_outputs (workflow, row_key);

-- A suspended or invalidated owner can still have a previous return.
-- This is the opt-in diagnostic projection for last known values.
CREATE VIEW decision_status AS
SELECT s.workflow, s.row_key, s.result::jsonb AS last_value, o.owner IS NOT NULL AS valid
FROM standing s LEFT JOIN workflow_outputs o USING (owner)
WHERE s.result IS NOT NULL;

CREATE INDEX status_idx ON decision_status (workflow, row_key);

CREATE INDEX outputs_idx ON workflow_outputs (owner);

-- A completed decision, confirmed withdrawal or future sleep establishes
-- the full desired set. Other suspensions authorize only explicit awaits.
CREATE VIEW decided AS
SELECT l.* FROM live l
WHERE result IS NOT NULL OR departed OR EXISTS (
    SELECT 1 FROM demanded d JOIN timers_by_node USING (eid) WHERE d.owner = l.owner
);

CREATE VIEW desired AS
SELECT m.owner, d.* FROM members m JOIN declarations_by_node d USING (eid);

CREATE VIEW authorized_actions AS
SELECT d.*, l.proof
FROM desired d JOIN live l USING (owner)
WHERE d.awaited OR EXISTS (SELECT 1 FROM decided x WHERE x.owner = l.owner);

-- Promotion needs a live matching declaration and an exact current hold.
-- Only declarations with a transfer delay can adopt a hold. Zero is immediate.
-- The temporal filter schedules the deadline without a Python timer.
CREATE VIEW promotable AS
SELECT d.owner, d.proof, d.resource, d.action, d.subkey, d.payload,
       a.since_ms + d.promote_ms AS due_ms
FROM authorized_actions d JOIN confirmed a USING (owner, resource)
WHERE a.kind = 'maintain' AND a.target = d.payload
  AND d.promote_ms IS NOT NULL;

CREATE VIEW wanted AS
SELECT d.owner, d.proof, d.resource, d.kind, d.action, d.subkey, d.payload AS target,
       d.quotes, d.can_update
FROM authorized_actions d

UNION ALL

-- Local receipt transfer has no provider or business charge.
SELECT owner, proof, resource, 'promote', action, subkey, payload,
       '{}'::jsonb, false
FROM promotable WHERE mz_now() >= due_ms::mz_timestamp

UNION ALL

-- Another owner's blocked request must never suppress our cleanup.
SELECT a.owner, l.proof, a.resource, a.kind, a.action, a.subkey, NULL::text,
       CASE WHEN a.quotes->'provider' IS NULL THEN '{}'::jsonb
            ELSE jsonb_build_object('cleanup', a.quotes->'provider') END, false
FROM confirmed a JOIN decided l USING (owner)
WHERE a.kind = 'maintain' AND a.target IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM desired d WHERE d.owner = a.owner AND d.resource = a.resource)

UNION ALL

-- Expired answers invalidate their callers. The shared graph selects
-- the first demanded question whose earlier guards are still valid.
SELECT n.owner, l.eid, n.fingerprint, 'observe', n.provider, '', n.args,
       n.quotes, false
FROM needed_calls n JOIN latest l USING (owner)

UNION ALL

-- A step passes the same fresh dispatch check as a remote operation.
-- The executor copies the proposed answer locally and charges nothing.
SELECT s.owner, l.proof, s.step_key, 'seal', '', '', s.result,
       '{}'::jsonb, false
FROM sealable s JOIN live l USING (owner);

CREATE INDEX wanted_idx ON wanted (owner, resource);

-- Each resource admits one operation at a time. Only its owner can
-- change a hold. Permanent results and definitive commit refusals are
-- terminal. A failed replacement leaves the previous receipt available.
CREATE VIEW differences AS
SELECT w.*, a.target AS previous, CASE WHEN a.target IS NOT NULL THEN a.result END AS receipt,
       a.since_ms AS held_since,
       CASE WHEN w.kind = 'promote' THEN a.operation END AS receipt_operation
FROM wanted w
LEFT JOIN resource_heads h USING (resource)
LEFT JOIN confirmed a USING (resource)
WHERE h.operation IS NULL OR (
    h.settlement IS NOT NULL AND (
        w.kind IN ('observe', 'promote')
        OR (
            w.kind IN ('maintain', 'commit') AND h.kind = 'maintain'
            AND NOT EXISTS (
                SELECT 1 FROM current_refusals f
                WHERE f.resource = w.resource AND f.kind = w.kind AND f.owner = w.owner
                  AND f.target IS NOT DISTINCT FROM w.target
            )
            AND (
                a.target IS NULL
                OR (a.kind = 'maintain' AND w.kind = 'maintain' AND w.owner = a.owner
                    AND w.target IS DISTINCT FROM a.target AND (w.target IS NULL OR w.can_update))
            )
        )
    )
);

-- Expand a request into independently metered lanes. A lane has one
-- budget, one partition and one maximum charge. The key includes the lane
-- even when both kinds of work use the same named budget.
CREATE VIEW requested_charges AS
SELECT d.owner, d.resource, q.key AS lane,
       q.value->>0 AS budget, q.value->>1 AS bucket, (q.value->>2)::bigint AS units,
       jsonb_build_array(q.key, q.value->>0, q.value->>1)::text AS k
FROM differences d, jsonb_each(d.quotes) q;

-- Quote the absolute ceiling at this pin. Missing limits fail closed.
-- Cumulative totals stay monotone across expiry, refunds and checkpoints.
CREATE VIEW capacity_checks AS
SELECT c.owner, c.resource,
       bool_and(l.capacity IS NOT NULL AND coalesce(u.used, 0) + c.units <= l.capacity) AS fits,
       jsonb_object_agg(c.k, jsonb_build_array(
           c.units, coalesce(t.total, 0) + l.capacity - coalesce(u.used, 0)
       )) AS debits
FROM requested_charges c
LEFT JOIN limits l USING (budget)
LEFT JOIN budget_usage u USING (lane, budget, bucket)
LEFT JOIN admitted_totals t USING (k)
GROUP BY c.owner, c.resource;

-- Without quotes the resource is the only write conflict. Otherwise
-- every lane must fit and all debits travel in the same proposal.
CREATE VIEW ready AS
SELECT d.*, coalesce(c.debits, '{}'::jsonb) AS debits
FROM differences d LEFT JOIN capacity_checks c USING (owner, resource)
WHERE c.fits OR d.quotes = '{}'::jsonb;

CREATE INDEX ready_idx ON ready (owner, resource);

-- One positive outbox update per closed reservation. The dispatcher reads
-- the exact operation again immediately before sending. Stale authority
-- produces a skipped settlement, including when an external TTL expires.
-- SQL NULL means a provider is required. Even a sealed JSON null is text.
-- At most one lane measures the actual usage reported by that provider.
CREATE VIEW delivery AS
SELECT o.*,
       CASE o.kind WHEN 'seal' THEN o.target WHEN 'promote' THEN o.receipt END AS local_value,
       (coalesce(o.quotes->'provider', o.quotes->'cleanup')->>2)::bigint AS max_usage,
       EXISTS (
           SELECT 1 FROM wanted w
           WHERE w.proof = o.proof AND w.resource = o.resource
             AND w.owner = o.owner AND w.kind = o.kind
             AND w.target IS NOT DISTINCT FROM o.target
       ) AS authorized
FROM operations o WHERE o.settlement IS NULL;

CREATE INDEX delivery_idx ON delivery (operation);

CREATE VIEW hints AS
SELECT 'evaluate'::text AS kind, owner, ''::text AS resource FROM work
UNION ALL
SELECT 'reserve', owner, resource FROM ready;

CREATE INDEX hints_idx ON hints (owner, resource);

-- An eligibility row can remain unchanged after a loss, a stale proof,
-- or a detached child repair. Change its subscription identity on closure
-- so a worker never has to wait for a verdict or hold an owner lock.
-- Dropping a historical token can cause a harmless extra indexed probe.
CREATE VIEW attempts_by_hint AS
SELECT DISTINCT ON (kind, owner, resource) kind, owner, resource, ticket
FROM (
    SELECT 'evaluate'::text AS kind, val::jsonb->0->>'owner' AS owner,
           ''::text AS resource, ticket, epoch
    FROM ordered_accesses WHERE scope = 'nodes'
    UNION ALL
    SELECT 'reserve', val::jsonb->>'owner', val::jsonb->>'resource', ticket, epoch
    FROM ordered_accesses WHERE scope = 'reserve'
) issued
ORDER BY kind, owner, resource, epoch DESC, ticket DESC;

-- An open operation enters exactly once. Authorization can change while
-- queued but cannot produce a second delivery notification. Never join a
-- provider notification to the changing attempt token.
CREATE VIEW dispatch AS
SELECT kind, owner, resource, ticket
FROM hints LEFT JOIN attempts_by_hint USING (kind, owner, resource)
UNION ALL
SELECT 'deliver', owner, resource, operation
FROM operations WHERE settlement IS NULL;

CREATE INDEX dispatch_idx ON dispatch (owner);

CREATE VIEW operation_history AS
SELECT *, epoch AS started_ms FROM operations WHERE kind IN ('commit', 'maintain', 'promote');

CREATE INDEX history_idx ON operation_history (owner);
