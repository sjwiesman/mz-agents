-- A warehouse posting identifies both the physical change and the order.
-- The warehouse numbers immutable postings contiguously per SKU from one.
-- Redelivery preserves the number. 'other' includes opening stock, other
-- sales channels and returns. A final void prevents future shipment.
CREATE TABLE movements (
    sku text NOT NULL,
    posting bigint NOT NULL,
    kind text NOT NULL,
    cart text,
    units bigint NOT NULL
);

-- A single maintainer copies a closed warehouse prefix after every
-- purchase in the corresponding engine prefix has cleared for this SKU.
CREATE TABLE archives (
    sku text NOT NULL,
    last_posting bigint NOT NULL,
    engine_cut bigint NOT NULL,
    net numeric NOT NULL,
    covered numeric NOT NULL
);

CREATE VIEW base AS
SELECT DISTINCT ON (sku) *
FROM archives ORDER BY sku, last_posting DESC;

CREATE VIEW entries AS
SELECT DISTINCT m.* FROM movements m LEFT JOIN base b USING (sku)
WHERE m.posting > coalesce(b.last_posting, 0);

-- The opening row lets an entirely archived SKU keep serving its balance.
-- A gap or a conflicting copy makes the latest report incomplete.
CREATE VIEW physical AS
SELECT sku, max(posting) AS last_posting,
       sum(CASE WHEN kind = 'ship' THEN -units ELSE units END) AS net,
       sum(covered) AS archived
FROM (
    SELECT sku, last_posting AS posting, 'base' AS kind, net AS units, covered
    FROM base
    UNION ALL
    SELECT sku, posting, kind, CASE WHEN kind = 'void' THEN 0 ELSE units END, 0
    FROM entries
) changes
GROUP BY sku
HAVING count(*) = count(DISTINCT posting)
   AND count(*) = max(posting) - coalesce(min(posting) FILTER (WHERE kind = 'base'), 1) + 1
   AND NOT EXISTS (
       SELECT 1 FROM entries e WHERE e.sku = changes.sku
         AND NOT ((e.kind = 'other' AND e.cart IS NULL)
                  OR (e.kind IN ('ship', 'void') AND e.cart IS NOT NULL AND e.units > 0))
   );

-- A receipt for an active hold, declined request or another SKU cannot
-- cover a posting. Only the irreversible checkout workflow participates.
-- An archived receipt cannot cover a second posting under a new number.
CREATE VIEW purchased AS
SELECT a.cart, a.sku, a.units
FROM (
    SELECT r.subkey AS cart, r.epoch, substring(i.key FROM length(c.prefix) + 1) AS sku,
           i.value::numeric AS units
    FROM confirmed r, capacities c, jsonb_each(r.allocation) i
    WHERE r.action = 'stock' AND r.kind IN ('commit', 'promote')
      AND split_part(r.owner, ':', 1) = 'fulfill'
      AND c.source = 'app.inventory' AND c.field = 'supply'
      AND left(i.key, length(c.prefix)) = c.prefix
) a LEFT JOIN base b USING (sku)
WHERE a.epoch > coalesce(b.engine_cut, 0);

CREATE INDEX purchased_key ON purchased (cart, sku);

CREATE VIEW posted AS
SELECT cart, sku, sum(units) AS units
FROM entries WHERE kind IN ('ship', 'void') GROUP BY cart, sku;

-- An unknown or excessive posting withdraws the SKU. Clamping an error
-- could leave a plausible but incorrect limit that decides a purchase.
CREATE VIEW coverage AS
SELECT p.sku, sum(p.units) AS units,
       bool_and(a.units IS NOT NULL AND p.units <= a.units) AS valid
FROM posted p LEFT JOIN purchased a USING (cart, sku)
GROUP BY p.sku;

CREATE VIEW reconciled AS
SELECT s.sku, s.last_posting, s.net, s.archived + coalesce(c.units, 0) AS covered
FROM physical s LEFT JOIN coverage c USING (sku)
WHERE c.valid IS NOT FALSE AND s.net >= 0;

CREATE VIEW inventory AS
SELECT sku, net + covered AS supply FROM reconciled;

CREATE INDEX inventory_key ON inventory (sku);

CREATE VIEW open_purchases AS
SELECT a.cart, a.sku, a.units - coalesce(p.units, 0) AS outstanding
FROM purchased a JOIN inventory i USING (sku) LEFT JOIN posted p USING (cart, sku)
WHERE a.units > coalesce(p.units, 0);

CREATE INDEX open_key ON open_purchases (cart, sku);

CREATE VIEW archivable AS
SELECT r.sku, r.last_posting, p.epoch AS engine_cut, r.net, r.covered
FROM reconciled r CROSS JOIN closed_prefix p
WHERE EXISTS (SELECT 1 FROM entries e WHERE e.sku = r.sku)
  AND NOT EXISTS (SELECT 1 FROM open_purchases o WHERE o.sku = r.sku);

CREATE INDEX archive_key ON archivable (sku);

CREATE VIEW expired_movements AS
SELECT m.* FROM movements m JOIN base b USING (sku) WHERE m.posting <= b.last_posting;

CREATE INDEX expired_movements_key ON expired_movements (sku);

CREATE VIEW expired_archives AS
SELECT a.* FROM archives a JOIN base b USING (sku) WHERE a.last_posting < b.last_posting;

CREATE INDEX expired_archives_key ON expired_archives (sku);

CREATE VIEW input_rows AS
SELECT * FROM event_rows
UNION ALL
SELECT 'app.inventory', sku, jsonb_build_object('supply', supply)::text FROM inventory;
