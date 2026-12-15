-- A warehouse publishes two projections of the same revision. The covered
-- total counts units of this deployment's irreversible purchases already
-- reflected in net inventory, measured from the same opening balance.
CREATE TABLE reports (
    sku text NOT NULL,
    revision bigint NOT NULL,
    part text NOT NULL,
    units bigint NOT NULL
);

-- Select the newest revision seen on either feed. A half update withdraws
-- the limit. Falling back to an older complete pair can oversell stock.
CREATE VIEW newest AS
SELECT sku, max(revision) AS revision FROM reports GROUP BY sku;

CREATE VIEW balances AS
SELECT sku, revision,
       min(units) FILTER (WHERE part = 'net') AS net,
       min(units) FILTER (WHERE part = 'covered') AS covered
FROM reports JOIN newest USING (sku, revision)
GROUP BY sku, revision
HAVING count(DISTINCT units) FILTER (WHERE part = 'net') = 1
   AND count(DISTINCT units) FILTER (WHERE part = 'covered') = 1
   AND min(units) >= 0;

CREATE INDEX balances_key ON balances (sku);

-- The guarded projection carries only the ceiling. Pure handoffs leave
-- this value unchanged and therefore produce no new resolver work.
CREATE VIEW inventory AS
SELECT sku, net::numeric + covered AS supply FROM balances;

CREATE INDEX inventory_key ON inventory (sku);

CREATE VIEW input_rows AS
SELECT * FROM event_rows
UNION ALL
SELECT 'app.inventory', sku, jsonb_build_object('supply', supply)::text FROM inventory;

-- Only superseded physical rows are disposable. Retain the newest version
-- even if incomplete, so late arrivals cannot recreate an older ceiling.
CREATE VIEW expired_reports AS
SELECT r.* FROM reports r JOIN newest n USING (sku)
WHERE r.revision < n.revision;

CREATE INDEX expired_reports_key ON expired_reports (sku);
