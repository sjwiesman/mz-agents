-- Roots and their transitions declare effects. The resource includes the action name and
-- business key. A maintained resource also includes the workflow owner.
-- Payloads retain the exact validated JSON encoding used for matching.
CREATE TABLE declarations (
    eid text,
    pos int,
    resource text,
    kind text,
    action text,
    subkey text,
    payload text,
    budget text,
    bucket text,
    cost bigint,
    meter text,
    pool text,
    reserve bigint,
    awaited bool
);

CREATE VIEW declarations_by_node AS
SELECT *
FROM declarations;

CREATE INDEX declarations_idx ON declarations_by_node (eid);

-- A consumed receipt is evidence at its position in the execution. A pending
-- await instead marks its declaration above. Partial answers to a single
-- suspension can arrive independently without invalidating the caller.
CREATE TABLE receipt_reads (
    eid text,
    pos int,
    operation text
);

CREATE VIEW receipts_by_node AS
SELECT *
FROM receipt_reads;

CREATE INDEX receipt_reads_idx ON receipts_by_node (eid);

-- A future sleep ends the trace. Materialize introduces the mismatch when
-- logical time reaches the absolute deadline, even with no input changes.
CREATE TABLE timers (
    eid text,
    deadline_ms bigint
);

CREATE VIEW timers_by_node AS
SELECT *
FROM timers;

CREATE INDEX timers_idx ON timers_by_node (eid);

CREATE VIEW expired AS
SELECT eid
FROM timers
WHERE mz_now() >= deadline_ms::mz_timestamp;

CREATE INDEX expired_idx ON expired (eid);

-- An admission is also the first attempt. It freezes the provider request
-- before any network call. A NULL target means clear, and a NULL previous
-- means there is no applied value. JSON null receipts are stored as 'null'.
CREATE TABLE operations (
    operation text,
    resource text,
    seq bigint,
    owner text,
    kind text,
    action text,
    subkey text,
    target text,
    previous text,
    receipt text,
    budget text,
    bucket text,
    cost bigint,
    meter text,
    pool text,
    reserve bigint,
    started_ms bigint
);

-- Only definitive answers close attempts. The certified executor records one
-- outcome per operation. Evidence identifies the provider or recovery source.
CREATE TABLE outcomes (
    operation text,
    result text,
    refusal text,
    evidence text,
    final_attempt text,
    billed bigint
);

CREATE VIEW internal_operations AS
SELECT *
FROM operations
LEFT JOIN outcomes USING (operation);

-- Public evidence includes the durable operation identity. Local ranks
-- are private to selection of the latest request and applied state.
CREATE VIEW operation_history AS
SELECT operation, resource, owner, kind, action, subkey, target, previous, receipt,
       budget, bucket, cost, meter, pool, reserve, started_ms,
       result, refusal, evidence, final_attempt, billed
FROM internal_operations;

CREATE INDEX history_idx ON operation_history (operation);

CREATE VIEW unresolved AS
SELECT *
FROM operation_history
WHERE evidence IS NULL;

CREATE INDEX unresolved_idx ON unresolved (operation);

-- The newest request controls serialization and refusal suppression. Only
-- successful operations change applied state. Rank successes before testing
-- for a clear so that clearing A never exposes an older value.
CREATE VIEW operation_heads AS
SELECT DISTINCT ON (resource) *
FROM internal_operations
ORDER BY resource, seq DESC;

CREATE INDEX heads_idx ON operation_heads (resource);

CREATE VIEW confirmed AS
SELECT DISTINCT ON (resource) operation, resource, owner, kind, action, subkey, target, previous, receipt,
       budget, bucket, cost, meter, pool, reserve, started_ms,
       result, refusal, evidence, final_attempt, billed
FROM internal_operations
WHERE result IS NOT NULL
ORDER BY resource, seq DESC;

CREATE INDEX confirmed_idx ON confirmed (resource);

-- An impossible request has a stable refusal for this deployment. No
-- provider is contacted and no capacity is consumed. A different payload
-- under the same key can still qualify for its first admission.
CREATE TABLE rejections (
    rejection text,
    resource text,
    target text,
    reason text
);

-- During uncertainty neither the old nor the requested value is safe to
-- consume. A definitive refusal of B leaves a previous success for A usable.
-- A commit has only one operation. Its answer persists across departures.
CREATE VIEW effect_results AS
SELECT resource, target, rejection AS operation, NULL::text AS result, reason AS refusal
FROM rejections

UNION ALL

SELECT c.resource, c.target, c.operation, c.result, c.refusal
FROM confirmed c
JOIN operation_heads h USING (resource)
WHERE h.evidence IS NOT NULL
  AND c.target IS NOT NULL

UNION ALL

SELECT resource, target, operation, result, refusal
FROM operation_heads
WHERE refusal IS NOT NULL
  AND target IS NOT NULL;

CREATE INDEX results_idx ON effect_results (resource, target);
CREATE INDEX receipt_idx ON effect_results (operation);

-- Only an answer for the exact request removes a wait. A consumed answer
-- loses validity as soon as that operation stops serving the request.
CREATE VIEW pending AS
SELECT d.*
FROM declarations d
LEFT JOIN effect_results r
    ON d.resource = r.resource AND d.payload = r.target
WHERE d.awaited AND r.operation IS NULL;

CREATE INDEX pending_idx ON pending (eid);

-- A mixed SDK batch wakes only when every missing read and receipt is
-- available. Readiness is determined by membership, independent of order.
CREATE VIEW waiting_nodes AS
SELECT eid FROM declarations WHERE awaited
UNION
SELECT eid FROM observation_reads WHERE expected IS NULL;

CREATE VIEW incomplete_nodes AS
SELECT eid FROM pending
UNION
SELECT eid FROM observation_state WHERE expected IS NULL AND payload IS NULL;

-- The terminal slot sorts after every ordinary witness. A changed guard
-- earlier in the path can therefore discard a wait or a timer altogether.
CREATE VIEW effect_issues AS
-- The first missing range is actionable even without a changed witness.
-- A batch boundary is never a successful stop or a timer.
SELECT eid, 0 AS pos
FROM spans
WHERE gap

UNION ALL

SELECT w.eid, w.pos
FROM receipt_reads w
LEFT JOIN effect_results r USING (operation)
WHERE r.operation IS NULL

UNION ALL

SELECT eid, 2147483647
FROM expired

UNION ALL

-- Take a set difference on evaluation IDs. Pairing declarations with every
-- outstanding sibling would expand a single batch quadratically.
SELECT eid, 2147483647
FROM (
    SELECT eid FROM waiting_nodes
    EXCEPT
    SELECT eid FROM incomplete_nodes
) ready

UNION ALL

-- Once sealed the caller must re-enter through the immutable lookup.
SELECT eid, 2147483647
FROM proposals
JOIN seals USING (step_key);

CREATE INDEX effect_issues_idx ON effect_issues (eid);
