-- One row holds the encoded application that these projections serve, and its
-- ID. The runtime needs nothing else to know the application.
CREATE TABLE deployment (artifact bytea, fingerprint text);
CREATE VIEW installed AS SELECT fingerprint FROM deployment;
CREATE DEFAULT INDEX ON installed;

-- One append-only stream conveys both live answers and diagnostic values.
-- A null encoded payload removes a key. JSON null is the text 'null'.
-- The review columns are null for a decision that nobody has to review. proof
-- is the row of the vote, and null unless a vote resolved the review.
CREATE TABLE mirror (
    kind text, workflow text, row_key text, epoch bigint, encoded text,
    admission text, admitted_at bigint, driver_key text, review_source text,
    accept_label text, request text, status text, proof text, finished_at bigint,
    amount bigint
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

-- Actions that may or may not have happened. refusal says what went wrong. The
-- row goes away once the same operation has a definitive outcome.
CREATE VIEW unknown_outcomes AS
SELECT operation, owner, action, subkey AS action_key, target::jsonb AS target,
       refusal AS reason, settled_at AS since
FROM delivery_log d
WHERE status = 'unknown' AND NOT EXISTS (
    SELECT 1 FROM delivery_log later WHERE later.operation = d.operation AND later.status <> 'unknown'
);
CREATE INDEX unknown_idx ON unknown_outcomes (operation);

-- A person who found out inserts one row here. With a receipt the action
-- happened, and the receipt must fit what the action returns. Without one it did
-- not happen, and refusal can say why. A null target above marks an undo, whose
-- receipt is the JSON value null.
--
--   INSERT INTO mw.settlements (operation, receipt) VALUES ('...', '"truck 9"')
--   INSERT INTO mw.settlements (operation, refusal) VALUES ('...', 'no such booking')
CREATE TABLE settlements (operation text NOT NULL, receipt jsonb, refusal text);

-- A refused update leaves the previous successful effect in place. So does one
-- with an unknown outcome until it is settled. A successful undo supersedes that effect with a null target.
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
            jsonb_build_object('resolution', proof::jsonb,
                               'admission_id', admission, 'admitted_at', admitted_at)
          ELSE '{}'::jsonb END AS body,
       review_source AS source, proof::jsonb AS resolution, status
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

-- Rules read these fields when the engine decides.
CREATE TABLE live_fields (source text, field text);

-- The deployment lists its pools. A pool whose limit is a field of a view, or
-- comes from a provider, has no fixed limit here.
CREATE TABLE pools (pool text, fixed_limit bigint, priced boolean);
CREATE TABLE counters (counter text);

-- The balance and the decision that changed it share one mirror commit. kind
-- is pool, undo or counter. Undoing a hold draws on a balance of its own. The
-- row_key of the mirror only tells the balances apart. The columns come from
-- the parts of the account.
CREATE VIEW balances AS
SELECT measure, body->>'kind' AS kind, body->>'name' AS name, body->>'key' AS k, amount
FROM (SELECT workflow AS measure, encoded::jsonb AS body, amount
      FROM mirror_heads WHERE kind = 'balances' AND amount IS NOT NULL) heads;

-- used includes held, which is what reviews and running calls might still
-- take. A pool with a price shows its value now. It has no row while that
-- price is missing or negative. A key of a pool with a fixed limit appears once
-- something uses it. undo_used is what undoing holds takes. It has the same
-- limit and does not lower available.
CREATE VIEW pool_balances AS
SELECT pool, pool_key, pool_limit, price, used, held, pool_limit - used AS available, undo_used
FROM (
    SELECT name AS pool, k AS pool_key, priced,
           coalesce(fixed_limit, max(amount) FILTER (WHERE measure = 'limit'))::numeric AS pool_limit,
           max(amount) FILTER (WHERE measure = 'price') AS price,
           coalesce(max(amount) FILTER (WHERE measure = 'used' AND kind = 'pool'), 0)::numeric AS used,
           coalesce(max(amount) FILTER (WHERE measure = 'held' AND kind = 'pool'), 0)::numeric AS held,
           coalesce(max(amount) FILTER (WHERE measure = 'used' AND kind = 'undo'), 0)::numeric AS undo_used
    FROM balances JOIN pools ON pool = name WHERE kind IN ('pool', 'undo') GROUP BY name, k, fixed_limit, priced
) totals
WHERE pool_limit IS NOT NULL AND (NOT priced OR price >= 0);
CREATE INDEX pool_key_idx ON pool_balances (pool, pool_key);

CREATE VIEW counter_values AS
SELECT counter, k AS counter_key, amount AS n
FROM balances JOIN counters ON counter = name WHERE kind = 'counter' AND measure = 'used';
CREATE INDEX counter_key_idx ON counter_values (counter, counter_key);

-- One row for each reason a request is still waiting.
--
--   balance   a pool is short, or a counter is too high. needs is what the
--             request would take, or 0 if it only reads the balance
--   field     a live field of a view does not satisfy a rule
--   missing   a price or limit has no value
--   worker    nothing but a free worker
--   never     a rule compares only constants and fails
--
-- The runtime writes null for what does not apply: needs for every reason but
-- balance, name for worker and never, and place for a call that is not in line.
-- place orders the line. If available covers needs, a request with an earlier
-- place holds the difference. A decision has no action. undo marks what
-- undoing a hold or a booking draws on. Its available is what is left for that.
CREATE VIEW waiting_requests AS
SELECT request, workflow, row_key, action, action_key, undo, reason, name, needs,
       CASE WHEN undo THEN pool_limit - undo_used ELSE available END AS available, place
FROM (
    SELECT workflow AS request, body->>'workflow' AS workflow, body->>'row_key' AS row_key,
           body->>'action' AS action, body->>'action_key' AS action_key, body->>'reason' AS reason,
           body->>'name' AS name, (body->>'undo')::boolean AS undo,
           body->>'pool' AS short_pool, body->>'pool_key' AS short_key,
           (body->>'needs')::bigint AS needs, (body->>'place')::bigint AS place
    FROM (SELECT workflow, encoded::jsonb AS body FROM mirror_heads WHERE kind = 'waiting' AND encoded IS NOT NULL) heads
) waits
LEFT JOIN pool_balances ON short_pool = pool AND short_key = pool_key;
CREATE INDEX waiting_idx ON waiting_requests (workflow, row_key);
