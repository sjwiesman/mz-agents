-- A deployment binds the SDK manifest to these input projections.
CREATE TABLE deployment (manifest text);
CREATE VIEW installed AS SELECT manifest FROM deployment;
CREATE DEFAULT INDEX ON installed;

-- One append-only stream conveys both live answers and diagnostic values.
-- A null encoded payload removes a key. JSON null is the text 'null'.
CREATE TABLE mirror (
    kind text, workflow text, row_key text, epoch bigint, encoded text
);

-- Select the newest version before removing tombstones. Otherwise an old
-- answer would reappear as soon as the workflow became invalid.
CREATE VIEW mirror_heads AS
SELECT DISTINCT ON (kind, workflow, row_key) *
FROM mirror
ORDER BY kind, workflow, row_key, epoch DESC;
CREATE INDEX mirror_heads_idx ON mirror_heads (kind, workflow, row_key);

CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT workflow || ':' || row_key AS owner, workflow, row_key, encoded, encoded::jsonb AS value
FROM mirror_heads
WHERE kind = 'live' AND encoded IS NOT NULL;
CREATE INDEX output_key_idx ON workflow_outputs (workflow, row_key);
CREATE INDEX output_owner_idx ON workflow_outputs (owner);

CREATE VIEW decision_status AS
SELECT s.workflow, s.row_key, s.encoded::jsonb AS last_value, o.owner IS NOT NULL AS valid
FROM mirror_heads s
LEFT JOIN workflow_outputs o USING (workflow, row_key)
WHERE s.kind = 'standing' AND s.encoded IS NOT NULL;
CREATE INDEX status_idx ON decision_status (workflow, row_key);

-- Maintenance can retract any version strictly behind its durable head.
CREATE VIEW obsolete AS
SELECT m.* FROM mirror m JOIN mirror_heads h USING (kind, workflow, row_key)
WHERE m.epoch < h.epoch;
CREATE DEFAULT INDEX ON obsolete;

-- Operation history is an application projection. Worker reads use the
-- DDIR receipt at the invocation epoch, independent of mirror progress.
CREATE TABLE delivery_log (
    operation text, owner text, resource text, kind text, action text, subkey text,
    target text, previous text, result text, refusal text, status text,
    started_ms bigint, epoch bigint, settled_at bigint
);
CREATE VIEW operation_history AS SELECT * FROM delivery_log WHERE kind <> 'observe';
CREATE INDEX history_idx ON operation_history (operation);
CREATE VIEW confirmed AS
SELECT DISTINCT ON (resource) * FROM delivery_log
WHERE status = 'result' AND kind <> 'observe'
ORDER BY resource, epoch DESC;
CREATE INDEX confirmed_idx ON confirmed (resource);

CREATE VIEW answer_heads AS
SELECT DISTINCT ON (resource) * FROM delivery_log
WHERE kind = 'observe'
ORDER BY resource, epoch DESC;
CREATE INDEX answers_idx ON answer_heads (resource);
