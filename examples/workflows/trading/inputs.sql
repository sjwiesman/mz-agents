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
       i.threshold, i.ceiling, i.window_ms AS review_ms
FROM upstream.orders r
JOIN upstream.instruments i USING (symbol)
JOIN app.market m USING (symbol)
WHERE NOT EXISTS (
    SELECT 1 FROM mw.final_bindings f WHERE f.workflow = 'book' AND f.row_key = r.id
)
ORDER BY r.symbol, r.requested_at, r.id;

CREATE INDEX ON app.next_requests (id);

-- Only upstream responses from authorized reviewers qualify. A vote
-- ID breaks ties within a timestamp. Later changes to the projection
-- cannot replace a decision already closed by a vote or its deadline.
CREATE VIEW app.trade_approvals AS
SELECT DISTINCT ON (review_id) review_id, approved, reviewer, vote_id
FROM upstream.reviews
WHERE authorized AND approved IS NOT NULL AND reviewer <> '' AND vote_id <> ''
ORDER BY review_id, vote_id;

CREATE INDEX ON app.trade_approvals (review_id);
