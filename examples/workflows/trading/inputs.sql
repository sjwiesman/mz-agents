-- All amounts are integer cents. The simulation appends marks. Only the
-- latest price for each symbol is an input to the booking workflow.
CREATE TABLE app.instruments (
    symbol text, company text, reference_price bigint,
    ceiling bigint, threshold bigint, window_ms bigint
);

CREATE TABLE app.marks (symbol text, at_ms bigint, price bigint);
CREATE VIEW app.market AS
SELECT DISTINCT ON (symbol) symbol, price, at_ms
FROM app.marks ORDER BY symbol, at_ms DESC;

CREATE INDEX ON app.market (symbol);

CREATE VIEW app.limits AS
SELECT symbol || suffix AS side, price, ceiling
FROM app.market JOIN app.instruments USING (symbol)
CROSS JOIN (VALUES ('/buy'), ('/sell')) AS sides(suffix);

CREATE INDEX ON app.limits (side);

-- Each client request uses its own permanent key with a zero pin. An
-- identical retry has no effect. The original ticket breaks timestamp ties.
CREATE VIEW app.trade_requests AS
SELECT k AS id, epoch AS requested_at, ticket AS priority,
       body->>'symbol' AS symbol, (body->>'quantity')::bigint AS quantity
FROM (
    SELECT k, epoch, ticket, (CASE WHEN scope = 'trade' THEN val END)::jsonb AS body
    FROM mw.heads WHERE scope = 'trade'
) requests;

CREATE INDEX ON app.trade_requests (id);

-- Only the head of each queue can be evaluated. A pending admission
-- has already reserved capacity and must let the next request proceed.
-- Eligibility changes when the resolver publishes a binding, regardless
-- of whether the resulting exposure changed.
CREATE VIEW app.next_requests AS
SELECT DISTINCT ON (r.symbol) r.id, r.symbol, r.quantity, m.price,
       i.threshold, i.ceiling,
       CASE WHEN abs(r.quantity) * m.price > i.threshold THEN i.window_ms END AS review_ms
FROM app.trade_requests r
JOIN app.instruments i USING (symbol)
JOIN app.market m USING (symbol)
WHERE NOT EXISTS (
    SELECT 1 FROM mw.final_bindings f WHERE f.workflow = 'book' AND f.row_key = r.id
)
ORDER BY r.symbol, r.requested_at, r.priority;

CREATE INDEX ON app.next_requests (id);
