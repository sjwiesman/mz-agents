-- Requested time comes from the source. Admission and completion use the
-- resolver clock. Pending and terminal receipts retain the admission price.
CREATE VIEW app.trades AS
SELECT r.id, r.requested_at, r.symbol, r.quantity,
       a.approval_id, a.deadline, a.reviewer, f.epoch AS completed_at,
       f.ticket AS completion, coalesce(a.admitted_at, f.epoch) AS admitted_at,
       coalesce(f.value->>'status', CASE WHEN a.approval_id IS NOT NULL THEN 'pending' ELSE 'requested' END) AS status,
       (coalesce(f.value, a.proposed)->>'price')::bigint AS price,
       (coalesce(f.value, a.proposed)->>'threshold')::bigint AS threshold,
       (coalesce(f.value, a.proposed)->>'ceiling')::bigint AS ceiling
FROM upstream.orders r
LEFT JOIN (
    SELECT ticket AS approval_id, row_key, epoch AS admitted_at,
           epoch + ((body->>'request')::jsonb->>'review_ms')::bigint AS deadline,
           resolution->>'reviewer' AS reviewer, (body->>'encoded')::jsonb AS proposed
    FROM mw.final_bindings WHERE workflow = 'book' AND source IS NOT NULL
) a ON a.row_key = r.id
LEFT JOIN mw.final_outputs f ON f.workflow = 'book' AND f.row_key = r.id;

CREATE INDEX ON app.trades (id);

-- FIFO basis. In each direction, shares up to the total traded in the
-- opposite direction are closed. Only the remaining fraction of a lot
-- contributes to unrealized P&L. Execution order includes approval time.
CREATE VIEW app.lots AS
SELECT symbol, quantity, price,
       sum(abs(quantity)) OVER (
           PARTITION BY symbol, quantity > 0 ORDER BY completed_at, completion
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS through_lot
FROM app.trades WHERE status = 'booked';

CREATE VIEW app.holdings AS
WITH volume AS (
    SELECT symbol, sum(greatest(quantity, 0)) AS bought,
           sum(greatest(-quantity, 0)) AS sold
    FROM app.lots GROUP BY symbol
)
SELECT symbol, sum(quantity) AS shares,
       sum((CASE WHEN quantity > 0 THEN 1 ELSE -1 END) * price * least(abs(quantity),
           greatest(0, through_lot - CASE WHEN quantity > 0 THEN sold ELSE bought END)
       )) AS basis,
       sum(quantity * price) AS cash_spent
FROM app.lots JOIN volume USING (symbol)
GROUP BY symbol;

-- Use the mark and both available amounts from the published resolver
-- state. A raw market tick can still be in flight at this snapshot.
CREATE VIEW app.positions AS
SELECT i.symbol, i.company, i.reference_price, i.threshold, i.ceiling, i.window_ms,
       flow.available AS order_slots,
       b.price, b.available AS buy_room, s.available AS sell_room,
       coalesce(h.shares, 0) AS shares, coalesce(h.basis, 0) AS basis,
       coalesce(h.shares, 0) * b.price AS market_value,
       coalesce(h.shares * b.price - h.basis, 0) AS unrealized,
       coalesce(h.basis - h.cash_spent, 0) AS realized
FROM upstream.instruments i
JOIN mw.capacities c ON c.source = 'app.limits'
JOIN mw.capacity_balances b ON b.k = c.prefix || i.symbol || '/buy'
JOIN mw.capacity_balances s ON s.k = c.prefix || i.symbol || '/sell'
-- Static partitions appear on the first request for each symbol.
LEFT JOIN mw.capacity_usage flow
  ON flow.source = 'orders_per_minute' AND flow.partition_key = i.symbol
LEFT JOIN app.holdings h ON i.symbol = h.symbol;

CREATE INDEX ON app.positions (symbol);

CREATE VIEW app.portfolio AS
SELECT sum(abs(market_value)) AS gross, sum(market_value) AS net,
       sum(unrealized) AS unrealized, sum(realized) AS realized
FROM app.positions;

CREATE DEFAULT INDEX ON app.portfolio;

-- One subscription gives the browser a consistent cut across all panels.
-- The chart has a bounded history. Ticks are indicative until
-- the corresponding limit revision has closed.
CREATE VIEW app.feed AS
SELECT 'position'::text AS kind, symbol AS id, jsonb_build_object(
    'symbol', symbol, 'name', company, 'reference', reference_price,
    'threshold', threshold, 'limit', ceiling, 'window', window_ms,
    'slots', order_slots, 'price', price, 'buy', buy_room, 'sell', sell_room, 'shares', shares,
    'basis', basis, 'value', market_value, 'pnl', unrealized
) AS data FROM app.positions
UNION ALL
SELECT 'trade', id, jsonb_build_object(
    'id', id, 'symbol', symbol, 'qty', quantity, 'status', status,
    'requested', requested_at, 'admitted', admitted_at,
    'completed', completed_at, 'price', price, 'approval', approval_id,
    'reviewer', reviewer, 'deadline', deadline, 'limit', ceiling, 'threshold', threshold
) FROM app.trades
UNION ALL
SELECT 'portfolio', 'total', jsonb_build_object(
    'gross', gross, 'net', net, 'pnl', unrealized, 'realized', realized
) FROM app.portfolio
UNION ALL
SELECT 'tick', symbol || '/' || at_ms::text, jsonb_build_array(symbol, at_ms, price)
FROM upstream.marks
WHERE mz_now() < (at_ms + 901000)::mz_timestamp;

CREATE INDEX ON app.feed (kind, id);
