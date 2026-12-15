-- A request ID is an immutable first write. Native epochs order requests
-- across writers. The ticket breaks ties inside a single closed timestamp.
-- Checkpoints preserve both parts of that order for every permanent binding.
CREATE SCHEMA journal;

CREATE VIEW journal.entries AS
SELECT stream, request_id, body, ordinal, stream || '/' || ordinal::text AS entry_key
FROM (
    SELECT k::jsonb->>0 AS stream, k::jsonb->>1 AS request_id, val AS body,
           row_number() OVER (PARTITION BY k::jsonb->>0 ORDER BY epoch, ticket) AS ordinal
    FROM mw.heads
    WHERE scope = 'journal'
) ranked;

CREATE INDEX journal_position_idx ON journal.entries (stream, ordinal);
CREATE INDEX journal_request_idx ON journal.entries (stream, request_id);

CREATE VIEW journal.heads AS
SELECT stream, max(ordinal) AS last_ordinal
FROM journal.entries GROUP BY stream;

CREATE INDEX journal_head_idx ON journal.heads (stream);
