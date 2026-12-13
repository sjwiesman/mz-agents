-- These fixtures extend graph.sql. Each resource has one owner. Input
-- coverage, accepted intent and recorded provider outcomes change independently.

-- A missing driver permits cleanup only when the application confirms that
-- its view is ready. A departure identifies a proof of that absence.
CREATE TABLE membership (
    owner text,
    seq int,
    ready bool,
    present bool
);

CREATE TABLE departures (
    eid text
);

-- seq orders outcomes per resource, including resolution of an unknown write.
CREATE TABLE operations (
    owner text,
    resource text,
    seq int,
    outcome text
);

-- Declared workflow dependencies cover reads of other workflows' outputs.
-- A side effect that changes its own driver lies outside this graph.
CREATE TABLE dependencies (
    consumer text,
    producer text
);

-- Each reachable pair occurs once. Reaching the starting consumer identifies
-- a cycle, including a workflow reading its own output directly.
CREATE VIEW dependency_cycles AS
WITH MUTUALLY RECURSIVE
    paths (consumer text, producer text) AS (
        SELECT consumer, producer
        FROM dependencies

        UNION

        SELECT p.consumer, d.producer
        FROM paths p
        JOIN dependencies d ON p.producer = d.consumer
    )
SELECT consumer
FROM paths
WHERE consumer = producer;

CREATE INDEX cycles_by_consumer ON dependency_cycles (consumer);

-- Select readiness and presence together from one version of the driver's
-- membership record. Filtering out unready rows first could revive old data.
CREATE VIEW coverage AS
SELECT DISTINCT ON (owner) *
FROM membership
ORDER BY owner, seq DESC;

CREATE INDEX coverage_by_owner ON coverage (owner);

-- A live attempt needs a present driver. A departure needs confirmed absence.
-- Both require valid evidence, including any children on the executed path.
CREATE VIEW current_attempts AS
SELECT l.owner, l.seq, l.eid, c.present
FROM latest l
JOIN coverage c USING (owner)
LEFT JOIN departures d USING (eid)
LEFT JOIN invalid_evaluations b USING (eid)
WHERE c.ready
  AND b.eid IS NULL
  AND c.present = (d.eid IS NULL);

CREATE INDEX current_attempt_by_owner ON current_attempts (owner);

-- Publication combines graph completeness with current membership. Matching
-- the sequence and eid prevents a superseded attempt from passing this gate.
CREATE VIEW acceptable AS
SELECT p.owner, p.seq
FROM publishable p
JOIN current_attempts a USING (owner, seq, eid);

CREATE INDEX acceptable_by_owner ON acceptable (owner);

-- The accepted result stays available for reporting during a wait or
-- backfill. An accepted departure withdraws the row.
CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT s.owner, s.result
FROM standing s
LEFT JOIN departures d USING (eid)
WHERE d.eid IS NULL;

CREATE INDEX output_by_owner ON workflow_outputs (owner);

-- Reconciliation needs the accepted decision to be the current attempt.
-- A pending replacement freezes ordinary sets and clears.
CREATE VIEW current_decisions AS
SELECT s.owner, s.eid, a.present
FROM standing s
JOIN current_attempts a USING (owner, seq, eid);

CREATE INDEX decisions_by_owner ON current_decisions (owner);

-- Use the latest recorded provider outcome, including unknown or refused.
-- Ignoring those states could expose an older success and permit a new write.
CREATE VIEW confirmed AS
SELECT DISTINCT ON (owner, resource)
    owner,
    resource,
    outcome
FROM operations
ORDER BY owner, resource, seq DESC;

CREATE INDEX confirmed_by_key ON confirmed (owner, resource);

-- The first branch supplies the complete accepted intent of a live owner.
-- The second permits an unfinished call to obtain a receipt it needs to
-- finish. UNION coalesces identical requests for the same resource.
CREATE VIEW targets AS
SELECT d.owner, d.resource
FROM desired d
JOIN current_decisions s USING (owner)
WHERE s.present

UNION

-- A pending request must match a declaration on the same demanded proof.
-- Unrelated declarations in the suspended call remain private.
SELECT r.owner, r.request
FROM requested r
JOIN current_attempts a USING (owner)
JOIN demanded path USING (owner)
JOIN waits w ON path.eid = w.eid AND w.request = r.request
JOIN declarations d ON d.eid = w.eid AND d.resource = w.request
WHERE a.present;

-- A set is eligible only for a new resource or a confirmed clear. An
-- uncertain outcome blocks both directions until the provider resolves it.
CREATE VIEW eligible AS
SELECT t.owner, t.resource, 'set'::text AS action
FROM targets t
LEFT JOIN confirmed c USING (owner, resource)
WHERE c.outcome IS NULL
   OR c.outcome = 'cleared'

UNION ALL

-- Start from applied resources so cleanup includes a successful early await.
-- Require a current accepted decision before interpreting omission as release.
-- Loss of readiness must never turn all outstanding holds into clears.
SELECT c.owner, c.resource, 'clear'::text
FROM confirmed c
JOIN current_decisions s USING (owner)
LEFT JOIN desired d USING (owner, resource)
WHERE c.outcome = 'applied'
  AND d.resource IS NULL;

CREATE INDEX eligible_by_owner ON eligible (owner, resource);
