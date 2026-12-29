-- The tables of mw_introspection are outputs of durable.ddp. These indexes are
-- those of introspection.sql.
CREATE DEFAULT INDEX ON mw_introspection.progress;
CREATE INDEX slots_build ON mw_introspection.slots (session, fingerprint);
CREATE INDEX running_slot ON mw_introspection.running (session, slot);
CREATE INDEX evaluation_owner ON mw_introspection.evaluation_queue (session, workflow, driver_key);
CREATE INDEX service_resource ON mw_introspection.service_queue (session, resource);

-- The workers that can get a job, for capacity.sql.
CREATE SCHEMA mw_internal;
CREATE VIEW mw_internal.admitted AS SELECT * FROM mw_introspection.slots;

-- An engine that has crashed leaves its slots here until the next one starts.
CREATE VIEW mw.builds AS
SELECT fingerprint, fingerprint IN (SELECT fingerprint FROM mw.installed) AS active,
       coalesce(workers, 0) AS workers
FROM (SELECT DISTINCT fingerprint FROM mw.deployment) deployed
LEFT JOIN (
    SELECT fingerprint, count(*) AS workers FROM mw_introspection.slots GROUP BY fingerprint
) connected USING (fingerprint);
