-- Source relations are already present in Materialize. Prices and limits
-- are in cents. Orders are immutable, with a unique ID and a source time
-- in milliseconds. Each symbol has one instrument and a stream of marks.
CREATE VIEW app.market AS
SELECT DISTINCT ON (symbol) symbol, price, at_ms
FROM upstream.marks ORDER BY symbol, at_ms DESC;

CREATE INDEX ON app.market (symbol);

CREATE VIEW app.limits AS
SELECT symbol || suffix AS side, price, ceiling
FROM app.market JOIN upstream.instruments USING (symbol)
CROSS JOIN (VALUES ('/buy'), ('/sell')) AS sides(suffix);

CREATE INDEX ON app.limits (side);

-- Only the head of each queue can be evaluated. A pending admission
-- has already reserved capacity and must let the next request proceed.
-- Order by source time among visible requests. The upstream ID breaks
-- ties. A late arrival cannot displace an already admitted order.
CREATE VIEW app.next_requests AS
SELECT DISTINCT ON (r.symbol) r.id, r.symbol, r.quantity, m.price,
       i.threshold, i.ceiling,
       CASE WHEN abs(r.quantity) * m.price > i.threshold THEN i.window_ms END AS review_ms
FROM upstream.orders r
JOIN upstream.instruments i USING (symbol)
JOIN app.market m USING (symbol)
WHERE NOT EXISTS (
    SELECT 1 FROM mw.final_bindings f WHERE f.workflow = 'book' AND f.row_key = r.id
)
ORDER BY r.symbol, r.requested_at, r.id;

CREATE INDEX ON app.next_requests (id);

-- The review clock starts at admission. It uses the frozen window even
-- if the instrument rules change or the source order is withdrawn.
CREATE VIEW app.pending_trades AS
SELECT admission_id, row_key AS id, request, proposed,
       admitted_at + (request->>'review_ms')::bigint AS deadline
FROM mw.pending_decisions WHERE workflow = 'book';

CREATE INDEX ON app.pending_trades (admission_id);

-- Only votes visible before the deadline can win. At equality the
-- clock contributes the expiration row, even with no upstream activity.
-- The vote ID breaks ties within a timestamp. A later change to this
-- projection cannot replace the first eligible row in the closed prefix.
CREATE VIEW app.trade_resolutions AS
SELECT DISTINCT ON (admission_id) admission_id, outcome, reviewer, vote_id
FROM (
    SELECT p.admission_id, CASE WHEN v.approved THEN 'approved' ELSE 'rejected' END AS outcome,
           v.reviewer, v.vote_id
    FROM app.pending_trades p JOIN upstream.reviews v USING (admission_id)
    WHERE v.authorized AND v.approved IS NOT NULL
      AND v.reviewer <> '' AND v.vote_id <> ''
      AND mz_now() < p.deadline::mz_timestamp
    UNION ALL
    SELECT admission_id, 'expired', NULL::text, NULL::text
    FROM app.pending_trades WHERE mz_now() >= deadline::mz_timestamp
) eligible
ORDER BY admission_id, vote_id;

CREATE INDEX ON app.trade_resolutions (admission_id);
