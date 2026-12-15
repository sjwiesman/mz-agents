-- booking_window is the bounded Top-K input, upstream of the SQL
-- recurrence. Neither worker sees the recurrence or its decisions.
CREATE VIEW active_books AS SELECT DISTINCT symbol FROM booking_window;
CREATE INDEX active_book_key ON active_books (symbol);

CREATE VIEW market_capacity AS
SELECT symbol, price::bigint, threshold::bigint,
       (cap - net * price - buys)::bigint AS buy,
       (cap + net * price - sells)::bigint AS sell
FROM book_limits;
CREATE INDEX capacity_key ON market_capacity (symbol);

-- A stable position witnesses the request ID as well as the quantity.
-- Once an earlier window wins, position zero may name a different trade.
CREATE VIEW order_slots AS
SELECT symbol || '/' || (pos - 1)::text AS slot, id, qty::bigint
FROM booking_window;
CREATE INDEX order_slot_key ON order_slots (slot);

CREATE VIEW order_pages AS
SELECT symbol, jsonb_agg(jsonb_build_object('id', id, 'qty', qty) ORDER BY pos) AS orders
FROM booking_window
GROUP BY symbol;
CREATE INDEX order_page_key ON order_pages (symbol);
