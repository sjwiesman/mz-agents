-- The first 32 unresolved requests per symbol form a bounded input to
-- recursion. A later request cannot sort before a closed request. The
-- ordinal is transient and has no meaning outside this candidate batch.
CREATE VIEW booking_window AS
SELECT l.symbol, q.id, q.qty, l.price, l.wait_ms, l.answers,
       abs(q.qty) * l.price AS cost, l.threshold,
       l.cap - l.net * l.price - l.buys AS buy_room,
       l.cap + l.net * l.price - l.sells AS sell_room,
       row_number() OVER (PARTITION BY l.symbol ORDER BY q.epoch, q.ticket) AS pos
FROM book_limits l,
LATERAL (
    SELECT t.id, t.qty, h.epoch, h.ticket
    FROM trade_status t
    JOIN heads h ON h.scope = 'request' AND h.k = t.id
    WHERE t.status = 'requested' AND t.symbol = l.symbol
    ORDER BY h.epoch, h.ticket
    LIMIT 32
) q;

-- Each row depends only on its immediate predecessor. A refusal passes
-- both balances through. A reservation consumes one side. A booking also
-- creates room on the opposite side. Approval waits never stall the fold.
CREATE VIEW booking_batch AS
WITH MUTUALLY RECURSIVE
    balances (symbol text, pos bigint, buy numeric, sell numeric) AS (
        SELECT symbol, 0::bigint, buy_room, sell_room
        FROM booking_window WHERE pos = 1
        UNION ALL
        SELECT w.symbol, w.pos,
               b.buy + CASE WHEN d.decision = 'booked' AND w.qty < 0 THEN w.cost
                            WHEN d.decision <> 'rejected' AND w.qty > 0 THEN -w.cost
                            ELSE 0 END,
               b.sell + CASE WHEN d.decision = 'booked' AND w.qty > 0 THEN w.cost
                             WHEN d.decision <> 'rejected' AND w.qty < 0 THEN -w.cost
                             ELSE 0 END
        FROM booking_window w
        JOIN balances b ON b.symbol = w.symbol AND b.pos = w.pos - 1
        JOIN choices d ON d.symbol = w.symbol AND d.pos = w.pos
    ),
    choices (symbol text, pos bigint, decision text) AS (
        SELECT w.symbol, w.pos,
               CASE WHEN w.cost > CASE WHEN w.qty > 0 THEN b.buy ELSE b.sell END THEN 'rejected'
                    WHEN w.cost > w.threshold THEN 'pending'
                    ELSE 'booked' END
        FROM booking_window w
        JOIN balances b ON b.symbol = w.symbol AND b.pos = w.pos - 1
    )
SELECT w.symbol, w.pos, w.id, w.price, w.wait_ms, w.answers, d.decision
FROM choices d JOIN booking_window w USING (symbol, pos);

CREATE INDEX booking_batch_key ON booking_batch (symbol, pos);
