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


CREATE VIEW input_rows AS
SELECT * FROM event_rows
UNION ALL
SELECT 'app.inventory', sku, jsonb_build_object('supply', supply)::text FROM inventory;
