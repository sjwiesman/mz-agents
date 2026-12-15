-- The warehouse publishes snapshots per location. The indexed view sums
-- across locations. A withdrawn location contributes no supply. Conflicting
-- rows at the latest revision make the whole SKU unavailable.
CREATE TABLE stock_reports (sku text, location text, revision bigint, units bigint);

CREATE VIEW inventory AS
SELECT sku, sum(units) AS supply
FROM stock_reports r
JOIN (
    SELECT sku, location, max(revision) AS revision
    FROM stock_reports GROUP BY sku, location
) h USING (sku, location, revision)
GROUP BY sku
HAVING count(*) = count(DISTINCT location) AND min(units) >= 0 AND count(units) > 0;

CREATE INDEX inventory_key ON inventory (sku);

-- One progress frontier closes proposal tickets and guarded changes at
-- exactly the same native time. Relay-generated tickets never feed back.
CREATE VIEW native_inputs AS
SELECT 'ticket'::text AS kind, ticket AS k, NULL::text AS val
FROM submitted WHERE left(ticket, 1) <> '!'
UNION ALL
SELECT 'limit', sku, supply::text FROM inventory
UNION ALL
SELECT 'driver', workflow || ':' || k, payload
FROM input_rows JOIN drivers USING (source);

CREATE DEFAULT INDEX ON native_inputs;

-- The study admits fixed integer units only. Each confirmed change to
-- consumption also changes the signed prefix by exactly the same amount.
CREATE VIEW stock_room AS
SELECT h.k, h.val::numeric AS supply, coalesce(t.total, 0) AS used,
       h.val::numeric - coalesce(t.total, 0) AS available
FROM (SELECT k, CASE WHEN scope = 'limit' THEN val END AS val FROM heads WHERE scope = 'limit') h
LEFT JOIN admitted_totals t ON t.k = 'stock/' || h.k;

CREATE INDEX stock_room_key ON stock_room (k);
