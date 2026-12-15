-- This fixture projects the registered stock action from the typed cart.
-- A replacement takes the difference against the confirmed receipt. A
-- failed increase cannot leak a credit for an item it wanted to give up.
CREATE VIEW allocation_legs AS
SELECT owner, resource, sku, sum(delta) AS delta
FROM (
    SELECT d.owner, d.resource, i.key AS sku, i.value::numeric AS delta
    FROM differences d, jsonb_each(d.target::jsonb->'items') i
    WHERE d.action = 'stock' AND d.kind <> 'promote'
    UNION ALL
    SELECT d.owner, d.resource, i.key, -i.value::numeric
    FROM differences d, jsonb_each(d.previous::jsonb->'items') i
    WHERE d.action = 'stock' AND d.kind <> 'promote'
    UNION ALL
    -- Verified saga acquisition and exact original commit. The inverse
    -- has its own permanent action key derived from that operation ID.
    SELECT d.owner, d.resource, i.key, -i.value::numeric
    FROM differences d JOIN confirmed a
      ON a.operation = d.subkey AND a.owner = d.owner,
      jsonb_each(a.target::jsonb->'items') i
    WHERE d.action = 'stock$compensate' AND a.action = 'stock' AND a.kind = 'commit'
      AND d.target::jsonb->>'target' = a.target
      AND d.target::jsonb->>'receipt' = a.result
) legs
GROUP BY owner, resource, sku;

-- Missing supply blocks increases without deciding them. Releasing a
-- previous receipt is always safe. Only an increase needs a ceiling.
CREATE VIEW allocation_checks AS
SELECT owner, resource,
       bool_and(delta <= 0 OR supply IS NOT NULL) AS known,
       bool_and(delta <= 0 OR coalesce(delta <= available, false)) AS fits,
       jsonb_object_agg('stock/' || sku, jsonb_build_array(delta,
           CASE WHEN delta > 0 THEN supply END)) AS debits
FROM allocation_legs l LEFT JOIN stock_room r ON l.sku = r.k
GROUP BY owner, resource;

-- A first attempt can produce an explicit refusal. Keep that answer
-- readable while waiting. A live refused demand wakes only when its
-- entire replacement fits. Concurrent candidates still compete in SQL.
CREATE VIEW ready AS
SELECT d.*, c.debits
FROM differences d JOIN allocation_checks c USING (owner, resource)
WHERE c.known AND (
    c.fits OR NOT EXISTS (
        SELECT 1 FROM current_refusals f
        WHERE f.resource = d.resource AND f.owner = d.owner
          AND f.kind = d.kind AND f.target = d.target
    )
)
UNION ALL
SELECT d.*, coalesce(c.debits, '{}'::jsonb)
FROM differences d LEFT JOIN capacity_checks c USING (owner, resource)
WHERE (d.action NOT IN ('stock', 'stock$compensate') OR d.kind = 'promote')
  AND (c.fits OR d.quotes = '{}'::jsonb);
