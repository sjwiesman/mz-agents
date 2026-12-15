-- Open calls, the last outcome per resource, the last successful
-- holding and every unexpired charge survive. Keep request and answer
-- together so an old answer can never become a new delivery.
CREATE VIEW keep_operations AS
SELECT operation FROM operations WHERE settlement IS NULL
UNION
SELECT operation FROM confirmed
UNION
-- A contested resource can have multiple refused owners on one version.
SELECT operation FROM current_refusals
UNION
-- The last terminal answer remains a possible head while a newer
-- operation is open. A skip makes that answer visible again.
SELECT operation FROM (
    SELECT DISTINCT ON (resource) operation FROM operations
    WHERE status IN ('result', 'refusal')
    ORDER BY resource, epoch DESC, operation DESC
) answered
UNION
-- The prefix is a conservative time bound for maintenance. An idle
-- system can retain expired charges until the next closed timestamp.
SELECT c.operation
FROM charges c JOIN limits l USING (budget)
CROSS JOIN closed_prefix p
WHERE c.settled_at IS NULL OR p.epoch < c.settled_at + l.window_ms;

-- Heads carry conflict versions even after a budget window expires.
-- Private batch IDs and operation IDs are fresh. Only their payloads
-- need special retention. Every settlement also writes the resource,
-- which rejects a late duplicate even after its operation disappears.
CREATE VIEW checkpoint_image AS
SELECT ticket, epoch, scope, k, val
FROM heads
WHERE scope NOT IN ('proof', 'nodes', 'reserve', 'settle', 'quota')

UNION ALL

SELECT h.ticket, h.epoch, 'quota', h.k, jsonb_build_array(t.total, NULL::numeric, t.held)::text
FROM heads h JOIN admitted_totals t USING (k)
WHERE h.scope = 'quota'

UNION ALL

SELECT w.ticket, w.epoch, w.scope, w.k, w.val
FROM committed_writes w
JOIN retained_roots roots ON w.k = roots.owner AND w.epoch = roots.seq
WHERE w.scope = 'proof'

UNION ALL

-- A single retained sibling must not pin every obsolete member of its
-- original batch. Regroup by original ticket after following the edges.
SELECT ticket, epoch, 'nodes', ticket, jsonb_agg(body ORDER BY eid)::text
FROM nodes JOIN retained USING (eid)
GROUP BY ticket, epoch

UNION ALL

SELECT w.ticket, w.epoch, w.scope, w.k, w.val
FROM committed_writes w JOIN keep_operations o ON w.k = o.operation
WHERE w.scope IN ('reserve', 'settle');

CREATE INDEX image_idx ON checkpoint_image (scope, k);
