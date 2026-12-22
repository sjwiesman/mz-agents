-- A deployment binds the SDK manifest to these input projections.
CREATE TABLE deployment (manifest text);
CREATE VIEW installed AS SELECT manifest FROM deployment;
CREATE DEFAULT INDEX ON installed;

-- One append-only stream conveys both live answers and diagnostic values.
-- A null encoded payload removes a key. JSON null is the text 'null'.
CREATE TABLE mirror (
    kind text, workflow text, row_key text, epoch bigint, encoded text,
    admission text, admitted_at bigint, driver_key text, review_source text,
    accept_label text, request text, status text, proof text, finished_at bigint,
    supply bigint, price bigint, total bigint, held bigint
);

-- Select the newest version before removing tombstones. Otherwise an old
-- answer would reappear as soon as the workflow became invalid.
CREATE VIEW mirror_heads AS
SELECT DISTINCT ON (kind, workflow, row_key) *
FROM mirror
ORDER BY kind, workflow, row_key, epoch DESC;
CREATE INDEX mirror_heads_idx ON mirror_heads (kind, workflow, row_key);

-- Only a currently justified reactive answer belongs in workflow_outputs.
-- Readers that need the last known answer during repair use decision_status
-- and check valid.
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

-- A refused update leaves the previous successful effect in place. A
-- successful undo supersedes that effect with a null target.
CREATE VIEW confirmed AS
SELECT DISTINCT ON (resource) * FROM delivery_log
WHERE status = 'result' AND kind <> 'observe'
ORDER BY resource, epoch DESC;
CREATE INDEX confirmed_idx ON confirmed (resource);

-- A refusal is itself an observation answer. This view records the last
-- response even after its reuse deadline has passed.
CREATE VIEW answer_heads AS
SELECT DISTINCT ON (resource) * FROM delivery_log
WHERE kind = 'observe'
ORDER BY resource, epoch DESC;
CREATE INDEX answers_idx ON answer_heads (resource);

-- Bindings keep their original admission time even after a review.
-- Application views may feed eligible outcomes back through input_rows.
-- Here ticket identifies the admission across reviews. The epoch fields
-- and mirror.epoch use the same Materialize millisecond timeline.
-- A later resolution preserves the original admission timestamp.
CREATE VIEW review_releases AS
SELECT workflow AS admission, jsonb_object_agg(row_key, encoded) AS alternatives
FROM mirror_heads WHERE kind = 'releases' GROUP BY workflow;

CREATE MATERIALIZED VIEW final_bindings AS
SELECT workflow || ':' || row_key AS k, workflow, row_key,
       admission AS ticket, admitted_at AS epoch,
       CASE WHEN status = 'resolved' THEN epoch::text || ':' || admission ELSE admission END AS current_ticket,
       finished_at AS current_epoch,
       jsonb_build_object('workflow', workflow, 'key', row_key, 'owner', workflow || ':' || driver_key,
                          'encoded', encoded)
       || CASE WHEN status = 'direct' THEN '{}'::jsonb ELSE
            jsonb_build_object('status', status, 'source', review_source, 'accept', accept_label,
                               'request', request, 'release', coalesce(alternatives, '{}'::jsonb)) END
       || CASE WHEN status = 'resolved' THEN
            jsonb_build_object('resolution', nullif(proof,'')::jsonb,
                               'admission_id', admission, 'admitted_at', admitted_at)
          ELSE '{}'::jsonb END AS body,
       nullif(review_source, '') AS source, nullif(proof,'')::jsonb AS resolution, status
FROM mirror_heads LEFT JOIN review_releases USING (admission)
WHERE kind = 'bindings' AND encoded IS NOT NULL;
CREATE INDEX binding_key ON final_bindings (workflow, row_key);

-- An admission under review already owns its business key. Reviewers can
-- see the proposal while ordinary readers of final_outputs still see no
-- answer.
CREATE VIEW pending_decisions AS
SELECT ticket AS admission_id, workflow, row_key, epoch AS admitted_at,
       (body->>'request')::jsonb AS request, (body->>'encoded')::jsonb AS proposed
FROM final_bindings WHERE status = 'pending';
CREATE INDEX pending_key ON pending_decisions (admission_id);

CREATE MATERIALIZED VIEW final_outputs AS
SELECT workflow, row_key, body->>'encoded' AS encoded, (body->>'encoded')::jsonb AS value,
       current_ticket AS ticket, current_epoch AS epoch
FROM final_bindings WHERE status <> 'pending';
CREATE INDEX final_key ON final_outputs (workflow, row_key);

-- The balance and the decision that changed it share one mirror commit.
CREATE TABLE registrations (prefix text, source text, field text, price_field text);
CREATE VIEW capacities AS SELECT * FROM registrations;
CREATE INDEX capacity_key ON capacities (prefix);

-- Rules read these fields when the engine decides.
CREATE TABLE live_fields (source text, field text);

-- Only live units reprice. A pending reservation keeps its original cost
-- until the reviewer accepts or releases it.
CREATE VIEW partition_balances AS
SELECT *, total * price + held AS used, supply - (total * price + held) AS available
FROM (
    SELECT workflow AS prefix, row_key AS partition_key, supply::numeric, price::numeric, total::numeric, held::numeric
    FROM mirror_heads WHERE kind = 'balances' AND supply IS NOT NULL
) balances;

CREATE VIEW capacity_balances AS
SELECT prefix || partition_key AS k, supply, price, total, held, used, available
FROM partition_balances;
CREATE INDEX balance_key ON capacity_balances (k);

CREATE VIEW capacity_usage AS
SELECT c.source, c.field, b.partition_key, b.supply, b.used, b.available
FROM partition_balances b JOIN capacities c USING (prefix);
CREATE INDEX usage_key ON capacity_usage (source, field, partition_key);
