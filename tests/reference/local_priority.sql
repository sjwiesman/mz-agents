-- Schedule the oldest currently feasible driver on each contested SKU.
-- Ignore reductions, missing capacity and infeasible demands. The same
-- total order breaks ties on every key so a cycle cannot block the oldest.
CREATE VIEW eligible_increases AS
SELECT l.owner, l.resource, l.k AS sku, h.epoch
FROM allocation_legs l
JOIN allocation_checks c USING (owner, resource)
JOIN candidates x USING (owner, resource)
JOIN latest p ON p.owner = l.owner
JOIN drivers d USING (workflow)
JOIN heads h ON h.scope = 'input' AND h.k = length(d.source)::text || ':' || d.source || p.row_key
WHERE l.delta > 0 AND c.known AND c.fits;

CREATE VIEW ready AS
SELECT d.* FROM candidates d
WHERE NOT EXISTS (
    SELECT 1 FROM eligible_increases a JOIN eligible_increases b USING (sku)
    WHERE (b.epoch, b.owner, b.resource) < (a.epoch, a.owner, a.resource)
      AND a.owner = d.owner AND a.resource = d.resource
);
