-- Policies are immutable for a deployment. The runtime validates exact
-- arguments and derives the scope and budget partition on each recorded read.
CREATE TABLE policies (
    kind text,
    provider text,
    ttl_ms bigint,
    cooldown_ms bigint,
    max_attempts bigint,
    backoff_ms bigint,
    timeout_ms bigint,
    dedup_ms bigint
);

CREATE TABLE budget_limits (
    budget text,
    capacity bigint,
    window_ms bigint
);

-- expected distinguishes a pending question (SQL NULL), a successful
-- value ('+' and its exact JSON), and an error ('-' and the refusal).
CREATE TABLE observation_reads (
    eid text,
    pos int,
    fingerprint text,
    provider text,
    args text,
    expected text,
    meter text,
    pool text,
    reserve bigint
);

CREATE VIEW observations_by_node AS
SELECT * FROM observation_reads;

CREATE INDEX observations_idx ON observations_by_node (eid);

CREATE TABLE answers (
    answer_id text,
    fingerprint text,
    generation bigint,
    payload text,
    expires_ms bigint
);

-- Rank before filtering so an older generation can never reappear when
-- its successor expires. A refresh changes evidence only if its value changes.
CREATE VIEW answer_heads AS
SELECT DISTINCT ON (fingerprint) *
FROM answers
ORDER BY fingerprint, generation DESC;

CREATE INDEX answer_heads_idx ON answer_heads (fingerprint);

CREATE VIEW current_answers AS
SELECT *
FROM answer_heads
WHERE expires_ms IS NULL

UNION ALL

SELECT *
FROM answer_heads
WHERE expires_ms IS NOT NULL
  AND mz_now() < expires_ms::mz_timestamp;

CREATE INDEX answers_idx ON current_answers (fingerprint);

-- A pending call is demand. An expired consumed value is a blocked
-- mismatch. Only a fresh, different answer requires Python to run again.
CREATE VIEW observation_state AS
SELECT r.*, a.payload
FROM observation_reads r
LEFT JOIN current_answers a USING (fingerprint);

CREATE VIEW observation_issues AS
SELECT eid, pos, payload IS NULL AS blocked
FROM observation_state
WHERE expected IS NOT NULL
  AND expected IS DISTINCT FROM payload;

CREATE INDEX obs_issues_idx ON observation_issues (eid);

-- Proposals bind a validated child at the end of a workflow or leaf. Seals
-- store only the answer. Reading an immutable seal introduces no live edge
-- to the helper or to any of the observations it consumed.
CREATE TABLE proposals (
    eid text,
    step_key text
);

CREATE VIEW proposals_by_node AS
SELECT * FROM proposals;

CREATE INDEX proposals_idx ON proposals_by_node (eid);

CREATE TABLE seals (
    step_key text,
    result text
);

CREATE VIEW step_values AS
SELECT * FROM seals;

CREATE INDEX seals_idx ON step_values (step_key);
