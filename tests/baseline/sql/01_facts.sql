-- The runtime appends immutable evidence and publication decisions. A reader
-- reconstructs the latest attempt and the accepted result independently.
-- This file depends only on stored facts. Application views can therefore
-- consume workflow_outputs without a cycle through the live input adapter.

-- The runtime and worker must present the installed manifest digest. Each
-- workflow names the projection whose keys drive its root computations.
CREATE TABLE deployment (
    manifest text NOT NULL
);

CREATE TABLE workflows (
    workflow text NOT NULL,
    source text NOT NULL
);

-- node_key identifies a question within one owner and build. eid identifies
-- one answer and its evidence. Multiple answers can share a node_key, and
-- equal answers can depend on different inputs.
CREATE TABLE evaluations (
    eid text NOT NULL,
    node_key text NOT NULL,
    fn text NOT NULL,
    args text NOT NULL,
    -- SQL NULL marks an incomplete or departed evaluation. A successful
    -- Python None has the non-null JSON encoding 'null'.
    result text
);

-- Spans use the same evaluations and ordered child edges as function calls.
-- The seed is scoped to one owner, transition, call path and explicit inputs.
-- Width is nominal even when a stop shortens the answer. A gap is the first
-- question beyond the worker's batch and has no answer or outgoing edges.
CREATE TABLE spans (
    eid text,
    seed text,
    lo bigint,
    width bigint,
    incoming text,
    actual_end bigint,
    stopped bool,
    outgoing text,
    gap bool,
    owner text,
    recorded_at_seq bigint
);

CREATE VIEW known_seeds AS
SELECT DISTINCT seed FROM spans;

CREATE INDEX seeds_idx ON known_seeds (seed);

-- Witnesses and child calls share one ordered sequence of positions per eid.
-- The root's driver read occupies position -1, before any user code runs.
-- The first invalid position determines how far the recorded path still holds.
CREATE TABLE witnesses (
    eid text,
    pos int,
    source text,
    k text,
    -- A missing key and a blocked lookup both lack a payload. Only the
    -- missing key is a value the function can act on.
    expected text,
    blocked bool
);

-- A call binds the exact child evaluation that supplied its result. This edge
-- also identifies which child's witnesses can invalidate the caller.
CREATE TABLE children (
    eid text,
    pos int,
    child text
);

-- owner combines workflow and row_key. seq orders root attempts within that
-- owner, including blocked attempts, repaired paths and confirmed departures.
-- The public columns retain the original key without parsing the owner.
CREATE TABLE attempts (
    owner text,
    seq bigint,
    eid text,
    workflow text,
    row_key text,
    departed bool
);

-- Acceptance points to a specific attempt. An attempt alone cannot change
-- the published result, even if its evaluation has a complete return value.
CREATE TABLE acceptances (
    owner text,
    seq bigint
);

-- The runtime reads the deployment at startup. Its other lookups
-- during repair are keyed by the evaluation IDs selected in repair_path.
CREATE VIEW installed AS
SELECT manifest
FROM deployment;

CREATE DEFAULT INDEX ON installed;

CREATE VIEW by_id AS
SELECT *
FROM evaluations;

CREATE INDEX eval_idx ON by_id (eid);

CREATE VIEW reads_by_node AS
SELECT *
FROM witnesses;

CREATE INDEX reads_idx ON reads_by_node (eid);

-- Repair reads a caller's slots in the forward direction. Invalidation
-- follows the reverse edges from a child to all callers that used it.
CREATE VIEW calls_by_node AS
SELECT *
FROM children;

CREATE INDEX calls_idx ON calls_by_node (eid);
CREATE INDEX parents_idx ON calls_by_node (child);

-- The newest attempt supplies the path to validate and the sequence to
-- advance, even while publication still points to an older path.
CREATE VIEW latest AS
SELECT DISTINCT ON (owner) *
FROM attempts
ORDER BY owner, seq DESC;

CREATE INDEX latest_idx ON latest (owner);

-- Select the newest accepted attempt before filtering departures. Filtering
-- first would make an older accepted value reappear after its driver left.
CREATE VIEW accepted_heads AS
SELECT DISTINCT ON (owner)
    owner,
    seq,
    eid,
    workflow,
    row_key,
    result,
    departed
FROM acceptances
JOIN attempts USING (owner, seq)
JOIN evaluations USING (eid)
ORDER BY owner, seq DESC;

CREATE VIEW standing AS
SELECT *
FROM accepted_heads
WHERE NOT departed;

CREATE INDEX standing_idx ON standing (owner);

-- Timers publish declarations without a value. Keep the most recent
-- completed return for reporting until an accepted departure removes it.
-- Both this head and the ownership head protect their exact attempt.
CREATE VIEW published_heads AS
SELECT DISTINCT ON (owner)
    owner, seq, eid, workflow, row_key, result, departed
FROM acceptances
JOIN attempts USING (owner, seq)
JOIN evaluations USING (eid)
WHERE result IS NOT NULL OR departed
ORDER BY owner, seq DESC;

-- SQL consumers read value. Workflow lookups use encoded to preserve the
-- exact bytes compared by witnesses. Evidence IDs stay out of this projection
-- so accepting an equal result changes no output row. decision_status exposes
-- whether the last accepted value is supported by current inputs.
CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT
    workflow,
    row_key,
    result::jsonb AS value,
    result AS encoded
FROM published_heads
WHERE NOT departed;

CREATE INDEX outputs_idx ON workflow_outputs (workflow, row_key);
