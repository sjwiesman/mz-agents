-- Single owner per resource. Membership is supplied by a keyed application view.
CREATE TABLE membership (owner text, seq int, ready bool, present bool);
CREATE TABLE departures (eid text);
CREATE TABLE operations (owner text, resource text, seq int, outcome text);
CREATE TABLE dependencies (consumer text, producer text);

CREATE VIEW dependency_cycles AS
WITH MUTUALLY RECURSIVE
    paths (consumer text, producer text) AS (
        SELECT consumer, producer FROM dependencies
        UNION
        SELECT p.consumer, d.producer FROM paths p JOIN dependencies d ON p.producer = d.consumer
    )
SELECT consumer FROM paths WHERE consumer = producer;
CREATE INDEX cycles_by_consumer ON dependency_cycles (consumer);

CREATE VIEW coverage AS
SELECT DISTINCT ON (owner) * FROM membership ORDER BY owner, seq DESC;
CREATE INDEX coverage_by_owner ON coverage (owner);
CREATE VIEW current_attempts AS
SELECT l.owner, l.seq, l.eid, c.present
FROM latest l JOIN coverage c USING (owner)
LEFT JOIN departures d USING (eid)
LEFT JOIN invalid_evaluations b USING (eid)
WHERE c.ready AND b.eid IS NULL AND c.present = (d.eid IS NULL);
CREATE INDEX current_attempt_by_owner ON current_attempts (owner);

CREATE VIEW acceptable AS
SELECT p.owner, p.seq FROM publishable p JOIN current_attempts a USING (owner, seq, eid);
CREATE INDEX acceptable_by_owner ON acceptable (owner);
CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT s.owner, s.result FROM standing s LEFT JOIN departures d USING (eid)
WHERE d.eid IS NULL;
CREATE INDEX output_by_owner ON workflow_outputs (owner);
CREATE VIEW current_decisions AS
SELECT s.owner, s.eid, a.present FROM standing s JOIN current_attempts a USING (owner, seq, eid);
CREATE INDEX decisions_by_owner ON current_decisions (owner);

CREATE VIEW confirmed AS
SELECT DISTINCT ON (owner, resource) owner, resource, outcome FROM operations
ORDER BY owner, resource, seq DESC;
CREATE INDEX confirmed_by_key ON confirmed (owner, resource);

-- Only an explicit pending request can precede publication. With a single
-- outstanding operation, an unknown outcome blocks either direction.
CREATE VIEW targets AS
SELECT d.owner, d.resource FROM desired d JOIN current_decisions s USING (owner)
WHERE s.present
UNION
SELECT r.owner, r.request FROM requested r JOIN current_attempts a USING (owner)
JOIN demanded path USING (owner)
JOIN waits w ON path.eid = w.eid AND w.request = r.request
JOIN declarations d ON d.eid = w.eid AND d.resource = w.request
WHERE a.present;

CREATE VIEW eligible AS
SELECT t.owner, t.resource, 'set'::text AS action
FROM targets t LEFT JOIN confirmed c USING (owner, resource)
WHERE c.outcome IS NULL OR c.outcome = 'cleared'
UNION ALL
SELECT c.owner, c.resource, 'clear'::text
FROM confirmed c JOIN current_decisions s USING (owner)
LEFT JOIN desired d USING (owner, resource)
WHERE c.outcome = 'applied' AND d.resource IS NULL;
CREATE INDEX eligible_by_owner ON eligible (owner, resource);
