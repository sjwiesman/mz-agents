-- All identities below are local to one runtime session. Readers must
-- check freshness against database time even if the last row looks healthy.
CREATE SCHEMA mw_introspection;
CREATE SCHEMA mw_internal;
CREATE TABLE mw_introspection.runtimes (session text, slot_limit bigint);
CREATE TABLE mw_internal.samples (
    session text, sample_no bigint, received_through bigint, published_through bigint, activation_n bigint
);
CREATE VIEW mw_introspection.progress AS
SELECT DISTINCT ON (session) * FROM mw_internal.samples ORDER BY session, sample_no DESC;
CREATE DEFAULT INDEX ON mw_introspection.progress;

-- Retain a worker's original build for attribution after departure.
CREATE TABLE mw_introspection.slot_history (
    session text, slot bigint, process bigint, fingerprint text, joined_at bigint
);
CREATE TABLE mw_internal.retirements (session text, slot bigint, retired_at bigint);
CREATE TABLE mw_introspection.worker_events (
    session text, event_id bigint, at_ms bigint, process bigint, slot bigint, fingerprint text, cause text
);

-- A start of either kind records queue age even for an immediate match.
CREATE TABLE mw_introspection.evaluation_attempts (
    session text, slot bigint, assigned_at bigint, eligible_at bigint, alone boolean,
    workflow text, driver_key text, function text
);
CREATE TABLE mw_introspection.service_attempts (
    session text, slot bigint, assigned_at bigint, eligible_at bigint, alone boolean,
    resource text, workflow text, driver_key text, handler text, verb text
);
CREATE VIEW mw_introspection.assignments AS
SELECT session, slot, assigned_at, eligible_at, alone FROM mw_introspection.evaluation_attempts
UNION ALL
SELECT session, slot, assigned_at, eligible_at, alone FROM mw_introspection.service_attempts;
CREATE TABLE mw_introspection.finishes (
    session text, slot bigint, assigned_at bigint, ended_at bigint, outcome text
);
CREATE TABLE mw_introspection.authorizations (
    session text, slot bigint, assigned_at bigint, checked_at bigint, disposition text, operation text
);
CREATE TABLE mw_internal.lease_starts (session text, slot bigint, assigned_at bigint, lease_due_at bigint);
CREATE VIEW mw_introspection.running AS
SELECT a.* FROM mw_introspection.assignments a
LEFT JOIN mw_introspection.finishes f USING (session, slot, assigned_at) WHERE f.ended_at IS NULL;
CREATE INDEX running_slot ON mw_introspection.running (session, slot);
CREATE VIEW mw_introspection.leases AS
SELECT l.* FROM mw_internal.lease_starts l JOIN mw_introspection.running USING (session, slot, assigned_at);

-- A retired worker can finish its last job but cannot take another.
CREATE VIEW mw_introspection.slots AS
SELECT h.*, r.retired_at AS draining_at FROM mw_introspection.slot_history h
LEFT JOIN mw_internal.retirements r USING (session, slot)
LEFT JOIN mw_introspection.running a USING (session, slot)
WHERE r.retired_at IS NULL OR a.assigned_at IS NOT NULL;
CREATE INDEX slots_build ON mw_introspection.slots (session, fingerprint);
CREATE VIEW mw_introspection.processes AS
SELECT session, process, count(*) AS slots FROM mw_introspection.slots GROUP BY session, process;

-- Only count the most recent claimed session. A listener with no worker
-- may publish progress without ever claiming the installation.
CREATE VIEW mw.builds AS
SELECT fingerprint, fingerprint IN (SELECT fingerprint FROM mw.installed) AS active,
       coalesce(workers, 0) AS workers
FROM (SELECT DISTINCT fingerprint FROM mw.deployment) deployed
LEFT JOIN (
    SELECT fingerprint, count(*) AS workers FROM mw_introspection.slots
    WHERE draining_at IS NULL AND session IN (
        SELECT session FROM mw.sessions JOIN mw_introspection.progress USING (session)
        ORDER BY published_through DESC, session LIMIT 1
    ) GROUP BY fingerprint
) connected USING (fingerprint);

-- Select the head first. A null eligible_at or phase withdraws the key.
CREATE TABLE mw_internal.evaluation_versions (
    session text, workflow text, driver_key text, epoch bigint,
    eligible_at bigint, alone boolean, function text
);
CREATE VIEW mw_introspection.evaluation_queue AS
SELECT session, workflow, driver_key, eligible_at, alone, function FROM (
    SELECT DISTINCT ON (session, workflow, driver_key) * FROM mw_internal.evaluation_versions
    ORDER BY session, workflow, driver_key, epoch DESC
) heads WHERE eligible_at IS NOT NULL;
CREATE INDEX evaluation_owner ON mw_introspection.evaluation_queue (session, workflow, driver_key);
CREATE TABLE mw_internal.service_versions (
    session text, resource text, epoch bigint, eligible_at bigint, alone boolean,
    workflow text, driver_key text, handler text, verb text
);
CREATE VIEW mw_introspection.service_queue AS
SELECT session, resource, eligible_at, alone, workflow, driver_key, handler, verb FROM (
    SELECT DISTINCT ON (session, resource) * FROM mw_internal.service_versions
    ORDER BY session, resource, epoch DESC
) heads WHERE eligible_at IS NOT NULL;
CREATE INDEX service_resource ON mw_introspection.service_queue (session, resource);
CREATE TABLE mw_internal.isolation_versions (session text, process bigint, epoch bigint, phase text);
CREATE VIEW mw_introspection.isolation AS
SELECT session, process, phase FROM (
    SELECT DISTINCT ON (session, process) * FROM mw_internal.isolation_versions
    ORDER BY session, process, epoch DESC
) heads WHERE phase IS NOT NULL;

-- Group each side before joining so workers cannot multiply queue depth.
-- Omit a sample while the latest requested activation is still in flight.
CREATE VIEW mw_introspection.capacity AS
WITH jobs AS (
    SELECT session, eligible_at, alone FROM mw_introspection.evaluation_queue
    UNION ALL
    SELECT session, eligible_at, alone FROM mw_introspection.service_queue
), backlog AS (
    SELECT session, count(*) FILTER (WHERE NOT alone) AS queued,
           min(eligible_at) FILTER (WHERE NOT alone) AS oldest,
           count(*) FILTER (WHERE alone) AS isolated_queue
    FROM jobs GROUP BY session
), capacity AS (
    SELECT s.session, s.fingerprint, count(*) AS admitted,
           count(*) FILTER (WHERE i.process IS NULL AND b.slot IS NULL) AS free,
           count(*) FILTER (WHERE i.process IS NULL AND b.slot IS NOT NULL) AS busy
    FROM mw_introspection.slots s
    LEFT JOIN mw_introspection.isolation i USING (session, process)
    LEFT JOIN mw_introspection.running b USING (session, slot)
    WHERE s.draining_at IS NULL
    GROUP BY s.session, s.fingerprint
)
SELECT p.*, a.fingerprint, r.slot_limit, coalesce(c.admitted, 0) AS admitted,
       coalesce(c.free, 0) AS free, coalesce(c.busy, 0) AS busy,
       coalesce(q.queued, 0) AS queued, p.published_through - q.oldest AS oldest_wait_ms,
       coalesce(q.isolated_queue, 0) AS isolated_queue
FROM mw_introspection.progress p JOIN mw_introspection.runtimes r USING (session)
JOIN mw.activation a ON a.n = p.activation_n
LEFT JOIN capacity c ON c.session = p.session AND c.fingerprint = a.fingerprint
LEFT JOIN backlog q ON q.session = p.session;
CREATE DEFAULT INDEX ON mw_introspection.capacity;
