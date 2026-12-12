-- Event streams. A client sends an event into `event_inbox`, and the runtime
-- publishes it: it gives the event the next ordinal of its stream in
-- `event_positions`. A published position never changes, and an event sent
-- late goes after every event already published.

-- One row per event ID: its first submission. Retries of a send repeat its
-- row, and are one event.
CREATE VIEW event_submissions AS
SELECT DISTINCT ON (event_id) workflow, case_id, name, event_id, payload, producer, producer_seq, at
FROM event_inbox
ORDER BY event_id, at, producer, producer_seq;

-- An event ID sent with two different streams or payloads. Its stream is
-- quarantined: nothing more of it is published until an operator resolves it.
CREATE VIEW event_conflicts AS
SELECT event_id
FROM (SELECT DISTINCT event_id, workflow, case_id, name, payload FROM event_inbox) d
GROUP BY event_id
HAVING count(*) > 1;

CREATE VIEW quarantined_streams AS
SELECT DISTINCT i.workflow, i.case_id, i.name
FROM event_inbox i
JOIN event_conflicts c ON c.event_id = i.event_id;

-- The events sent and not yet published, of streams not quarantined.
CREATE VIEW unpublished_events AS
SELECT s.*
FROM event_submissions s
WHERE NOT EXISTS (SELECT FROM event_positions p WHERE p.event_id = s.event_id)
  AND NOT EXISTS (SELECT FROM quarantined_streams q
                  WHERE q.workflow = s.workflow AND q.case_id = s.case_id AND q.name = s.name);

CREATE INDEX unpublished_events_case ON unpublished_events (workflow, case_id);

-- Each published stream's head: how many events it holds, and when its first
-- was submitted.
CREATE VIEW stream_heads AS
SELECT workflow, case_id, name, count(*) AS count,
       min(submitted) FILTER (WHERE ordinal = 0) AS first_since
FROM event_positions
GROUP BY workflow, case_id, name;

CREATE INDEX stream_heads_case ON stream_heads (workflow, case_id);
