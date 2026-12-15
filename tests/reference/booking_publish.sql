-- A current completed root owns one bounded scan. Keep only active
-- leaves, including cached ones. Passive and incomplete roots cannot
-- authorize any trade. The last leaf can be an empty sentinel.
CREATE VIEW candidate_groups AS
SELECT o.owner, o.row_key AS symbol, o.value AS decisions
FROM workflow_outputs o WHERE o.workflow = 'packed'
UNION ALL
SELECT o.owner, o.row_key,
       jsonb_agg(s.outgoing::jsonb->'decision' ORDER BY s.lo)
FROM workflow_outputs o
JOIN members m USING (owner)
JOIN spans s USING (owner, eid)
WHERE o.workflow = 'ranged' AND s.width = 1
  AND s.outgoing::jsonb->'decision' <> 'null'::jsonb
GROUP BY o.owner, o.row_key;

-- Read the published prefix together with the group, the authorized
-- identities in order, the current market and the answer generation.
CREATE VIEW publishable AS
SELECT g.owner, g.symbol, g.decisions, p.orders, l.price, l.wait_ms, l.answers
FROM candidate_groups g
JOIN order_pages p USING (symbol)
JOIN book_limits l USING (symbol);
CREATE INDEX publishable_key ON publishable (owner);

-- The direct adapter never stores a graph proof. The ordinary dispatch
-- token would then stay unchanged across both a lost proposal and a new
-- page for the same symbol. A closed attempt advances this token even
-- when the entire ticket loses. Earlier hints confer no authority.
CREATE VIEW page_dispatch AS
SELECT p.symbol, p.orders->0->>'id' AS first_id, a.ticket
FROM order_pages p
LEFT JOIN (
    SELECT DISTINCT ON (k) k, ticket
    FROM ordered_accesses
    WHERE scope = 'position'
    ORDER BY k, epoch DESC, ticket DESC
) a ON p.symbol = a.k;

CREATE INDEX page_dispatch_key ON page_dispatch (symbol);
