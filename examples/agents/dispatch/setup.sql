CREATE TABLE app.notices (depot text, message text);
CREATE TABLE app.loads (id text, depot text, chilled bool);
CREATE TABLE app.gate_events (depot text, revision int, closed bool);
CREATE TABLE app.requests (id text, load text, terms jsonb);
CREATE TABLE app.votes (admission_id text, outcome text);

CREATE VIEW app.submitted AS SELECT count(*) AS attempts FROM app.requests;
CREATE DEFAULT INDEX ON app.submitted;

CREATE VIEW app.gates AS
SELECT DISTINCT ON (depot) depot, closed
FROM app.gate_events ORDER BY depot, revision DESC;

CREATE INDEX ON app.gates (depot);

-- Decisions are per attempt. The load remains the business identity
-- across attempts and is retired only by a successful booking.
CREATE VIEW app.booked AS
SELECT value->'terms'->>'id' AS id, value->'terms'->>'depot' AS depot,
       (value->'terms'->>'fee')::int AS fee
FROM mw.final_outputs WHERE workflow='book' AND value->>'status'='booked';

CREATE INDEX ON app.booked (id);

-- This is the desk's actual work list. An absent workflow result is
-- still being evaluated. A JSON null is a completed, ineligible load.
CREATE VIEW app.queue AS
SELECT l.id, l.depot, l.chilled, w.value AS terms,
       CASE WHEN b.id IS NOT NULL THEN 'booked'
            WHEN p.admission_id IS NOT NULL THEN 'review'
            WHEN w.row_key IS NULL THEN 'evaluating'
            WHEN w.value = 'null'::jsonb THEN 'blocked'
            ELSE 'ready' END AS state
FROM app.loads l
LEFT JOIN mw.workflow_outputs w ON w.workflow='eligible' AND w.row_key=l.id
LEFT JOIN app.booked b ON b.id=l.id
LEFT JOIN mw.pending_decisions p ON p.workflow='book' AND p.request->>'load'=l.id;

CREATE INDEX ON app.queue (id);
