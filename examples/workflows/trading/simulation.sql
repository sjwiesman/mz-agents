-- Local stand-ins for a source database replicated into Materialize.
-- Only the demo writes to sim. Application SQL reads the upstream views.
CREATE SCHEMA sim;
CREATE SCHEMA upstream;

CREATE TABLE sim.listings (
    symbol text, company text, reference_price bigint, target_price bigint,
    ceiling bigint, threshold bigint, window_ms bigint
);

CREATE VIEW upstream.instruments AS
SELECT symbol, company, reference_price, ceiling, threshold, window_ms
FROM sim.listings;

-- The quote generator only needs these three fields. Its target price
-- controls the simulation and does not participate in admission.
CREATE VIEW sim.quotes AS
SELECT symbol, reference_price, target_price FROM sim.listings;

CREATE INDEX ON sim.quotes (symbol);

CREATE TABLE sim.ticks (symbol text, at_ms bigint, price bigint);
CREATE VIEW upstream.marks AS
SELECT symbol, 0::bigint AS at_ms, reference_price AS price FROM sim.listings
UNION ALL
SELECT symbol, at_ms, price FROM sim.ticks;

-- The simulator accepts blind inserts. A real source uses an immutable
-- primary key. Retries here must repeat the same ID, symbol and quantity.
CREATE TABLE sim.orders (
    id text, symbol text, quantity bigint,
    requested_at bigint DEFAULT (extract(epoch FROM now()) * 1000)::bigint
);

CREATE VIEW upstream.orders AS
SELECT DISTINCT ON (id) id, symbol, quantity, requested_at
FROM sim.orders
ORDER BY id, requested_at, symbol, quantity;

CREATE INDEX ON upstream.orders (id);

-- A real review service authenticates the reviewer and supplies the
-- authorization decision for this admission. Vote IDs are unique.
CREATE TABLE sim.reviews (
    admission_id text, vote_id text, reviewer text, approved boolean, authorized boolean
);

CREATE VIEW upstream.reviews AS
SELECT admission_id, vote_id, reviewer, approved, authorized FROM sim.reviews;
