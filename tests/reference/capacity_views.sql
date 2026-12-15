-- The amount may include both fixed units and a quantity that revalues
-- at the current resource mark. Each accepted allocation contributes its
-- exact stored coefficients. A denied alternative has no contributions.
CREATE VIEW bindings AS
SELECT k AS identity, ticket, val::jsonb AS body FROM heads WHERE scope = 'choice';

CREATE INDEX binding_key ON bindings (identity);

CREATE VIEW committed_load AS
SELECT leg.key AS k, sum((leg.value->>0)::numeric) AS fixed,
       sum((leg.value->>1)::numeric) AS quantity
FROM bindings, jsonb_each(body->'changes') leg
GROUP BY leg.key;

-- Limit and unit price are one guarded input. Totals count signed changes
-- at the mark when each was admitted. A difference of totals since a pin
-- is valid only while the input version remains unchanged.
CREATE VIEW capacity_inputs AS
SELECT k, CASE WHEN scope = 'limit' THEN val::jsonb END AS body
FROM heads WHERE scope = 'limit';

CREATE INDEX capacity_input_key ON capacity_inputs (k);

CREATE VIEW room AS
SELECT c.k, (c.body->>1)::numeric AS price,
       (c.body->>0)::numeric - coalesce(l.fixed, 0)
           - coalesce(l.quantity, 0) * (c.body->>1)::numeric AS available,
       coalesce(t.total, 0) AS cumulative
FROM capacity_inputs c
LEFT JOIN committed_load l USING (k)
LEFT JOIN admitted_totals t USING (k);

CREATE INDEX room_key ON room (k);
