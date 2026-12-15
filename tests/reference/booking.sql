-- The resolver's checkpoint retains the latest value for every business
-- key. Request, admission and answer each bind at most once per trade.
-- Money is integral in the fixture. Quantity is signed and price positive.
CREATE VIEW tickets_to_book AS
SELECT k AS id, val::jsonb->>0 AS symbol, (val::jsonb->>1)::numeric AS qty
FROM heads
WHERE scope = 'request';

CREATE VIEW admissions AS
SELECT k AS id, epoch AS admitted_at, val::jsonb->>0 AS decision,
       (val::jsonb->>1)::numeric AS price, epoch + (val::jsonb->>2)::bigint AS deadline
FROM heads
WHERE scope = 'admission';

-- A trusted reviewer or a due timer may write exactly one answer.
-- A reviewer arriving at the deadline loses even if the timer is late.
-- Native time belongs to the winning write, independent of publication lag.
CREATE VIEW trade_status AS
SELECT r.id, r.symbol, r.qty, a.price, a.deadline,
       CASE
           WHEN a.id IS NULL THEN 'requested'
           WHEN a.decision <> 'pending' OR f.k IS NULL THEN a.decision
           WHEN f.epoch >= a.deadline THEN 'expired'
           WHEN f.val = '"approve"' THEN 'booked'
           ELSE 'rejected'
       END AS status
FROM tickets_to_book r
LEFT JOIN admissions a USING (id)
LEFT JOIN heads f ON f.scope = 'answer' AND f.k = r.id;

CREATE INDEX trade_lookup ON trade_status (id);

-- This temporal filter only requests a blind timeout proposal. It never
-- changes the book by itself. A preceding answer may still be in flight.
CREATE VIEW due_trades AS
SELECT id, symbol FROM trade_status
WHERE status = 'pending' AND mz_now() >= deadline::mz_timestamp;

CREATE INDEX due_lookup ON due_trades (id);

-- Pending trades use their original mark on one side. Booked quantity
-- contributes to both sides at the current mark. An unadmitted request
-- cannot reserve capacity. Its own cost is checked exactly once below.
CREATE VIEW exposure AS
SELECT symbol,
       sum(CASE WHEN status = 'booked' THEN qty ELSE 0 END) AS net,
       sum(CASE WHEN status = 'pending' AND qty > 0 THEN qty * price ELSE 0 END) AS buys,
       sum(CASE WHEN status = 'pending' AND qty < 0 THEN -qty * price ELSE 0 END) AS sells
FROM trade_status
GROUP BY symbol;

-- Market and rules share one versioned key. The cumulative counters
-- certify changes since a pin. They do not measure outstanding exposure.
CREATE VIEW book_limits AS
SELECT m.k AS symbol, (m.val::jsonb->>0)::numeric AS price,
       (m.val::jsonb->>1)::numeric AS cap, (m.val::jsonb->>2)::numeric AS threshold,
       (m.val::jsonb->>3)::bigint AS wait_ms,
       e.net, e.buys, e.sells, coalesce(b.total, 0) AS bought,
       coalesce(s.total, 0) AS sold, coalesce(f.total, 0) AS answers
FROM heads m
JOIN exposure e ON e.symbol = m.k
LEFT JOIN admitted_totals b ON b.k = 'buy/' || m.k
LEFT JOIN admitted_totals s ON s.k = 'sell/' || m.k
LEFT JOIN admitted_totals f ON f.k = 'answers/' || m.k
WHERE m.scope = 'market';

CREATE INDEX limits_by_symbol ON book_limits (symbol);

-- All fields used to construct a candidate come from the same indexed
-- snapshot. A winner removes only its own request from eligibility.
CREATE VIEW booking_candidates AS
SELECT id, symbol, price, wait_ms, answers, side, cost, room, spent, opposite,
       CASE WHEN cost > room THEN 'rejected'
            WHEN cost > threshold THEN 'pending'
            ELSE 'booked'
       END AS decision
FROM (
    SELECT t.id, t.symbol, l.price, l.wait_ms, l.answers, l.threshold,
           CASE WHEN qty > 0 THEN 'buy' ELSE 'sell' END AS side,
           abs(qty) * l.price AS cost,
           CASE WHEN qty > 0 THEN cap - net * l.price - buys
                ELSE cap + net * l.price - sells END AS room,
           CASE WHEN qty > 0 THEN bought ELSE sold END AS spent,
           CASE WHEN qty > 0 THEN sold ELSE bought END AS opposite
    FROM trade_status t JOIN book_limits l USING (symbol)
    WHERE status = 'requested'
) candidates;

CREATE INDEX candidate_key ON booking_candidates (id);
