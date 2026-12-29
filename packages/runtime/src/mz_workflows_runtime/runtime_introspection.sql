-- What the scheduler of an engine on a DDIR runtime is doing. The names and the
-- columns are those of introspection.sql, as far as the runtime has them. It keeps
-- what is true now. What has ended is only in operation_history.
--
-- There is one session for all engines of a runtime. published_through tells
-- whether one is running. An engine writes it every few seconds.
CREATE SCHEMA mw_introspection;
CREATE SCHEMA mw_internal;
CREATE VIEW mw_introspection.runtimes AS SELECT session, slot_limit FROM {schema}.engine_status;
CREATE VIEW mw_introspection.progress AS
SELECT session, received_through, published_through, activation_n FROM {schema}.engine_status;
CREATE DEFAULT INDEX ON mw_introspection.progress;

-- A worker that leaves is gone from here at once. Its last job is still in running.
CREATE VIEW mw_introspection.slots AS
SELECT session, slot, process, fingerprint FROM {schema}.slot_builds, {schema}.engine_status;
CREATE INDEX slots_build ON mw_introspection.slots (session, fingerprint);
CREATE VIEW mw_introspection.processes AS
SELECT session, process, count(*) AS slots FROM mw_introspection.slots GROUP BY session, process;
CREATE VIEW mw_internal.admitted AS SELECT * FROM mw_introspection.slots;

-- A call has an operation once it may have been sent. A call that got no
-- permission has no handler, and ends at the next cut.
CREATE VIEW mw_introspection.running AS
SELECT session, slot, assigned_at, job, nullif(driver_workflow, '') AS workflow,
       CASE WHEN driver_workflow <> '' THEN driver_key END AS driver_key,
       nullif(resource, '') AS resource, nullif(handler, '') AS handler,
       CASE verb WHEN 0 THEN 'observe' WHEN 1 THEN 'maintain' WHEN 2 THEN 'commit' WHEN 3 THEN 'promote'
                 WHEN 4 THEN 'undo' WHEN 5 THEN 'sample' WHEN 6 THEN 'lookup' END AS verb,
       nullif(operation, '') AS operation, nullif(lease_due_at, 0) AS lease_due_at
FROM {schema}.open_jobs, {schema}.engine_status;
CREATE INDEX running_slot ON mw_introspection.running (session, slot);
CREATE VIEW mw_introspection.leases AS
SELECT session, slot, assigned_at, lease_due_at FROM mw_introspection.running WHERE lease_due_at IS NOT NULL;

CREATE VIEW mw_introspection.evaluation_queue AS
SELECT session, workflow, row_key AS driver_key, eligible_at, alone = 1 AS alone, function
FROM {schema}.evaluation_queue, {schema}.engine_status;
CREATE INDEX evaluation_owner ON mw_introspection.evaluation_queue (session, workflow, driver_key);
CREATE VIEW mw_introspection.service_queue AS
SELECT session, resource, eligible_at, alone = 1 AS alone, nullif(driver_workflow, '') AS workflow,
       CASE WHEN driver_workflow <> '' THEN driver_key END AS driver_key, handler,
       CASE verb WHEN 0 THEN 'observe' WHEN 1 THEN 'maintain' WHEN 2 THEN 'commit' WHEN 3 THEN 'promote'
                 WHEN 4 THEN 'undo' WHEN 5 THEN 'sample' WHEN 6 THEN 'lookup' END AS verb
FROM {schema}.service_queue, {schema}.engine_status;
CREATE INDEX service_resource ON mw_introspection.service_queue (session, resource);
CREATE VIEW mw_introspection.isolation AS
SELECT session, process, phase FROM {schema}.isolation, {schema}.engine_status;

-- An engine that has crashed leaves its slots here until the next one starts.
CREATE VIEW mw.builds AS
SELECT fingerprint, fingerprint IN (SELECT fingerprint FROM mw.installed) AS active,
       coalesce(workers, 0) AS workers
FROM (SELECT DISTINCT fingerprint FROM mw.deployment) deployed
LEFT JOIN (
    SELECT fingerprint, count(*) AS workers FROM mw_introspection.slots GROUP BY fingerprint
) connected USING (fingerprint);
