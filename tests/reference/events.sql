-- The source is independent of the proposal log. Each key has unique,
-- increasing revisions. A null payload withdraws a row. Expiration removes
-- the newest revision without revealing an older value.
CREATE TABLE events (
    source text, k text, revision bigint, payload text, expires_ms bigint
);

CREATE VIEW input_heads AS
SELECT DISTINCT ON (source, k) *
FROM events
ORDER BY source, k, revision DESC;

CREATE VIEW input_rows AS
SELECT source, k, payload
FROM input_heads
WHERE payload IS NOT NULL AND expires_ms IS NULL
UNION ALL
SELECT source, k, payload
FROM input_heads
WHERE payload IS NOT NULL AND mz_now() < expires_ms::mz_timestamp;
