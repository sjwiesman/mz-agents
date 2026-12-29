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
    FROM mw_internal.admitted s
    LEFT JOIN mw_introspection.isolation i USING (session, process)
    LEFT JOIN mw_introspection.running b USING (session, slot)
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
