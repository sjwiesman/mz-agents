-- An operation row doubles as its first provider reservation. Subsequent
-- attempts and external reads each reserve separately. A missing report
-- conservatively consumes the full reservation through its rolling window.
CREATE TABLE reservations (
    attempt text,
    job text,
    attempt_no bigint,
    started_ms bigint,
    meter text,
    pool text,
    reserve bigint,
    cleanup bool
);

CREATE TABLE settlements (
    attempt text,
    status text,
    units bigint
);

-- A terminal action response closes and settles its attempt atomically.
-- Offline evidence resolves uncertainty without inventing a provider bill.
CREATE VIEW reported AS
SELECT * FROM settlements
UNION ALL
SELECT final_attempt, 'terminal', billed
FROM outcomes
WHERE final_attempt IS NOT NULL;

CREATE VIEW provider_attempts AS
SELECT
    operation AS attempt,
    operation AS job,
    1::bigint AS attempt_no,
    started_ms, meter, pool, reserve,
    target IS NULL AS cleanup
FROM operations

UNION ALL

SELECT * FROM reservations;

CREATE INDEX provider_attempts_idx ON provider_attempts (job);

-- Keep uncertainty across retries. A later refusal cannot establish that
-- a previous, possibly delivered request had no effect.
CREATE VIEW attempt_progress AS
SELECT
    job,
    max(attempt_no) AS tries,
    min(started_ms) AS first_ms,
    max(started_ms) AS last_ms,
    bool_or(status IS NULL OR status = 'unknown') AS uncertain
FROM provider_attempts
LEFT JOIN reported USING (attempt)
GROUP BY job;

CREATE INDEX progress_idx ON attempt_progress (job);

-- Business capacity is charged exactly once. Call capacity accounts for
-- each attempt separately, including failed and repeated reads. Cleanup
-- has its own copy of the provider limit and no business charge.
CREATE VIEW charges AS
SELECT
    operation AS charge,
    'business'::text AS lane,
    budget, bucket, cost AS units, started_ms
FROM operations
WHERE budget IS NOT NULL

UNION ALL

SELECT
    attempt,
    CASE WHEN cleanup THEN 'cleanup' ELSE 'provider' END,
    meter, pool, coalesce(units, reserve), started_ms
FROM provider_attempts
LEFT JOIN reported USING (attempt)
WHERE meter IS NOT NULL;

CREATE VIEW active_charges AS
SELECT c.*
FROM charges c
JOIN budget_limits b USING (budget)
WHERE mz_now() < (started_ms + window_ms)::mz_timestamp;

CREATE INDEX active_charges_idx ON active_charges (charge);

CREATE VIEW budget_usage AS
SELECT lane, budget, bucket, sum(units) AS used
FROM active_charges
GROUP BY lane, budget, bucket;

CREATE INDEX usage_idx ON budget_usage (lane, budget, bucket);

-- New admissions get a fresh operation ID only after the final read.
-- Outstanding writes retain their frozen request even after withdrawal.
-- Reads have one job per scoped fingerprint and answer generation.
CREATE VIEW provider_jobs AS
SELECT d.*, NULL::text AS job
FROM differences d

UNION ALL

SELECT
    resource, seq, owner, kind, action, subkey, target, previous, receipt,
    NULL::text, '', 0, meter, pool, reserve, operation
FROM internal_operations WHERE evidence IS NULL

UNION ALL

SELECT
    fingerprint, generation, owner, 'observe', provider, '', args,
    NULL::text, NULL::text, NULL::text, '', 0, meter, pool, reserve,
    fingerprint || ':' || generation::text
FROM needed_calls;

-- An observation interrupted on the last try still needs a terminal
-- failure. Uncertain writes instead park unless an original-result
-- guarantee covers a complete new attempt, including its timeout.
CREATE VIEW retry_state AS
SELECT
    j.*,
    p.ttl_ms, p.cooldown_ms, p.max_attempts, p.timeout_ms,
    coalesce(a.tries, 0) + 1 AS attempt_no,
    coalesce(a.uncertain, false) AS uncertain,
    coalesce(a.last_ms + p.backoff_ms * a.tries, 0) AS next_ms,
    CASE
        WHEN j.kind <> 'observe' AND a.uncertain
            THEN a.first_ms + p.dedup_ms - p.timeout_ms
        ELSE 9223372036854775807
    END AS until_ms
FROM provider_jobs j
JOIN policies p ON j.kind = p.kind AND j.action = p.provider
LEFT JOIN attempt_progress a USING (job);

CREATE INDEX retry_state_idx ON retry_state (owner);

-- Temporal filters wake work at backoff and quota boundaries without a
-- timer loop. All intervals are half open, so expiry wins at equality.
CREATE VIEW due_requests AS
SELECT *
FROM retry_state
WHERE mz_now() >= next_ms::mz_timestamp
  AND mz_now() < until_ms::mz_timestamp
  AND (attempt_no <= max_attempts OR kind = 'observe');

CREATE INDEX due_requests_idx ON due_requests (owner);

CREATE VIEW capacity AS
SELECT
    r.*,
    CASE
        WHEN r.attempt_no > r.max_attempts THEN 'exhausted'
        WHEN r.cost > b.capacity OR r.reserve > m.capacity THEN 'impossible'
        WHEN r.cost + coalesce(u.used, 0) > b.capacity THEN 'business'
        WHEN r.reserve + coalesce(v.used, 0) > m.capacity THEN 'provider'
    END AS blocked
FROM due_requests r
LEFT JOIN budget_limits b ON b.budget = r.budget
LEFT JOIN budget_limits m ON m.budget = r.meter
LEFT JOIN budget_usage u
    ON u.lane = 'business' AND u.budget = r.budget AND u.bucket = r.bucket
LEFT JOIN budget_usage v
    ON v.lane = CASE WHEN r.target IS NULL THEN 'cleanup' ELSE 'provider' END
    AND v.budget = r.meter AND v.bucket = r.pool;

CREATE INDEX capacity_idx ON capacity (owner);

-- Concurrent readers can see the same capacity. Only a fresh lookup by
-- the certified resource and budget writer can authorize a reservation.
CREATE VIEW eligible AS
SELECT *
FROM capacity
WHERE blocked IS NULL;

CREATE INDEX eligible_idx ON eligible (owner);

-- Encode bucket pairs here so both the dispatcher and the executor use
-- the same conflict keys, even when values contain delimiters.
CREATE VIEW provider_work AS
SELECT c.*,
       CASE WHEN budget IS NOT NULL THEN jsonb_build_array(budget, bucket)::text END AS business_key,
       CASE WHEN meter IS NOT NULL THEN jsonb_build_array(meter, pool)::text END AS meter_key,
       CASE WHEN target IS NULL THEN 'cleanup' ELSE 'provider' END AS meter_lane
FROM capacity c
WHERE blocked IS NULL OR blocked IN ('impossible', 'exhausted');

CREATE INDEX provider_work_idx ON provider_work (owner);

-- Suppress occupied resources and buckets only when selecting hints. The
-- final authorization reads provider_work while holding its own tickets.
CREATE VIEW ready_requests AS
SELECT p.*
FROM provider_work p
WHERE NOT EXISTS (SELECT 1 FROM outstanding WHERE scope = 'resource' AND k = p.resource)
  AND NOT EXISTS (SELECT 1 FROM outstanding WHERE scope = 'business' AND k = p.business_key)
  AND NOT EXISTS (SELECT 1 FROM outstanding WHERE scope = p.meter_lane AND k = p.meter_key);

CREATE INDEX ready_requests_idx ON ready_requests (owner);

-- An announcement retracts its owner's hints. Closing the last conflicting
-- ticket restores any remaining work, so a losing executor can give up
-- its slot without polling or missing the next opportunity to make progress.
CREATE VIEW dispatch AS
SELECT d.owner
FROM (
    SELECT owner FROM work
    UNION ALL
    SELECT owner FROM sealable
    UNION ALL
    SELECT owner FROM ready_requests
) d
WHERE NOT EXISTS (SELECT 1 FROM outstanding WHERE scope = 'owner' AND k = d.owner);

CREATE INDEX dispatch_idx ON dispatch (owner);
