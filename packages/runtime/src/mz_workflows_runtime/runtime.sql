-- The results of an engine on a DDIR runtime of Materialize. Its outputs are the
-- tables of mw_engine, and host.py lists their columns. mirror.sql has the same two
-- relations over tables that the engine writes itself.
--
-- A table has the current rows only. So nothing here is superseded, and nothing
-- needs maintenance.
CREATE VIEW mirror_heads AS
WITH results AS (
    SELECT 'live' AS kind, workflow, row_key, value AS encoded FROM mw_engine.live
    UNION ALL
    SELECT 'standing', workflow, row_key, value FROM mw_engine.standing
    UNION ALL
    SELECT 'releases', admission, label, value FROM mw_engine.release_labels
    UNION ALL
    SELECT 'waiting', request, part, jsonb_build_object(
        'owner', jsonb_build_array(owner_workflow, owner_key), 'action', action, 'action_key', action_key,
        'reason', reason, 'name', name, 'needs', needs, 'place', place)::text
    FROM mw_engine.waiting
    UNION ALL
    SELECT 'missing_rows', subject, part, jsonb_build_object(
        'owner', jsonb_build_array(owner_workflow, owner_key), 'name', name, 'args', args,
        'source', source, 'key', source_key, 'since', since)::text
    FROM mw_engine.missing_rows
    UNION ALL
    -- The key of an ambiguous row is plain text. The arguments of the other kinds are JSON already.
    SELECT 'failures', subject, part, jsonb_build_object(
        'owner', jsonb_build_array(owner_workflow, owner_key), 'kind', kind, 'name', name,
        'args', CASE WHEN kind = 'ambiguous' THEN to_jsonb(args)::text ELSE args END,
        'reason', reason, 'since', since)::text
    FROM mw_engine.failures
)
SELECT kind, workflow, row_key, NULL::bigint AS epoch, encoded,
       NULL::text AS admission, NULL::bigint AS admitted_at, NULL::text AS driver_key, NULL::text AS review_source,
       NULL::text AS accept_label, NULL::text AS request, NULL::text AS status, NULL::text AS proof,
       NULL::bigint AS finished_at, NULL::bigint AS amount
FROM results
UNION ALL
SELECT 'bindings', workflow, row_key, finished_at, value, admission, admitted_at, owner_key, review_source,
       accept_label, request, status, proof, finished_at, NULL::bigint
FROM mw_engine.bindings
UNION ALL
SELECT 'balances', workflow, row_key, NULL::bigint, NULL::text, NULL::text, NULL::bigint, NULL::text, NULL::text,
       NULL::text, NULL::text, NULL::text, NULL::text, NULL::bigint, amount
FROM mw_engine.balances;

CREATE VIEW delivery_log AS
SELECT operation, owner, resource, kind, action, subkey, nullif(target, '') AS target,
       nullif(previous, '') AS previous, CASE WHEN status = 'result' THEN answer END AS result,
       CASE WHEN status <> 'result' THEN answer END AS refusal, status,
       started_ms, started_ms AS epoch, settled_at
FROM mw_engine.operations;
