-- Install this optional application schema before registering projections.
-- Only the conditional append statement writes entries. Both the position
-- and request ID bindings are permanent within a stream.
CREATE SCHEMA journal;

CREATE TABLE journal.records (
    stream text NOT NULL,
    request_id text NOT NULL,
    body text NOT NULL,
    ordinal bigint NOT NULL
);

-- The same immutable event supports point reads by position or retry ID.
CREATE VIEW journal.entries AS
SELECT stream, request_id, body, ordinal,
       stream || '/' || ordinal::text AS entry_key
FROM journal.records;

CREATE INDEX journal_position_idx ON journal.entries (stream, ordinal);
CREATE INDEX journal_request_idx ON journal.entries (stream, request_id);

-- A head is also a stable driver for the stream. A workflow projecting
-- only stream sees new entries through its read of the first missing key.
CREATE VIEW journal.heads AS
SELECT stream, max(ordinal) AS last_ordinal
FROM journal.records
GROUP BY stream;

CREATE INDEX journal_head_idx ON journal.heads (stream);
