-- Every build of the application, which is one version of its declarations and
-- code. The fingerprint identifies the encoded artifact. The runtime needs
-- nothing else to know the application.
CREATE TABLE deployment (artifact bytea, fingerprint text);

-- The newest activation says which build runs. An older build can come back, so
-- the same fingerprint can appear again under a higher number.
CREATE TABLE activations (n bigint, fingerprint text);
CREATE VIEW activation AS SELECT n, fingerprint FROM activations ORDER BY n DESC LIMIT 1;
CREATE VIEW installed AS SELECT fingerprint FROM activation;
CREATE DEFAULT INDEX ON installed;

-- Every session that claimed its first worker. The runtime keeps its receipts in memory, so
-- a second session would repeat what the first one completed.
CREATE TABLE sessions (session text);

-- One append-only stream conveys both live answers and diagnostic values.
-- A null amount removes a balance. Other retractable kinds use
-- a null encoded payload to remove a key. JSON null is the text 'null'.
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

-- What each build declares. A view over each table shows the active build, so an
-- activation switches all of them at one timestamp.
--
-- Rules read the live fields when the engine decides. A pool whose limit is a
-- field of a view, or comes from a provider, has no fixed limit here.
CREATE TABLE live_fields (fingerprint text, source text, field text);
CREATE TABLE build_pools (fingerprint text, pool text, fixed_limit bigint, priced boolean);
CREATE TABLE build_counters (fingerprint text, counter text);
CREATE VIEW pools AS SELECT pool, fixed_limit, priced FROM build_pools JOIN installed USING (fingerprint);
CREATE VIEW counters AS SELECT counter FROM build_counters JOIN installed USING (fingerprint);

-- The balance and the decision that changed it share one mirror commit. Undoing
-- a hold draws on a balance of its own, which the engine names release:pool/key.
CREATE VIEW balances AS
SELECT workflow AS measure, row_key LIKE 'release:%' AS undo,
       regexp_replace(split_part(row_key, '/', 1), '^release:', '') AS name,
       substr(row_key, position('/' IN row_key) + 1) AS k, amount
FROM mirror_heads WHERE kind = 'balances' AND amount IS NOT NULL;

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
           coalesce(max(amount) FILTER (WHERE measure = 'used' AND NOT undo), 0)::numeric AS used,
           coalesce(max(amount) FILTER (WHERE measure = 'held' AND NOT undo), 0)::numeric AS held,
           coalesce(max(amount) FILTER (WHERE measure = 'used' AND undo), 0)::numeric AS undo_used
    FROM balances JOIN pools ON pool = name GROUP BY name, k, fixed_limit, priced
) totals
WHERE pool_limit IS NOT NULL AND (NOT priced OR price >= 0);
CREATE INDEX pool_key_idx ON pool_balances (pool, pool_key);

CREATE VIEW counter_values AS
SELECT counter, k AS counter_key, amount AS n
FROM balances JOIN counters ON counter = name WHERE measure = 'used';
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
-- Every reason but balance has a needs of NULL, because no quantity applies.
-- place orders the line. If available covers needs, a request with an earlier
-- place holds the difference. A decision has no action. undo marks what
-- undoing a hold or a booking draws on. Its available is what is left for that.
CREATE VIEW waiting_requests AS
SELECT request, workflow, row_key, action, action_key, undo, reason, name, needs,
       CASE WHEN undo THEN pool_limit - undo_used ELSE available END AS available, place
FROM (
    SELECT workflow AS request, encoded::jsonb->'owner'->>0 AS workflow, encoded::jsonb->'owner'->>1 AS row_key,
           nullif(encoded::jsonb->>'action', '') AS action, nullif(encoded::jsonb->>'action_key', '') AS action_key,
           encoded::jsonb->>'reason' AS reason, nullif(regexp_replace(encoded::jsonb->>'name', '^release:', ''), '') AS name,
           encoded::jsonb->>'name' LIKE 'release:%' AS undo,
           CASE WHEN encoded::jsonb->>'reason' = 'balance' THEN (encoded::jsonb->>'needs')::bigint END AS needs,
           nullif((encoded::jsonb->>'place')::bigint, 0) AS place
    FROM mirror_heads WHERE kind = 'waiting' AND encoded IS NOT NULL
) waits
LEFT JOIN pool_balances ON name = pool || '/' || pool_key AND reason = 'balance';
CREATE INDEX waiting_idx ON waiting_requests (workflow, row_key);

-- The rows that a workflow needs and nobody has written. It goes on by itself
-- once the row exists. Until then its holds stay as they are.
--
-- name is the function that needs the row, and args is what it was asked, which
-- is null for the workflow itself. source is a view, or @ and the name of a
-- workflow or decision whose result is missing.
CREATE VIEW missing_rows AS
SELECT encoded::jsonb->'owner'->>0 AS workflow, encoded::jsonb->'owner'->>1 AS row_key,
       encoded::jsonb->>'name' AS name, nullif(encoded::jsonb->>'args', '')::jsonb AS args,
       encoded::jsonb->>'source' AS source, encoded::jsonb->>'key' AS key,
       (encoded::jsonb->>'since')::bigint AS since
FROM mirror_heads WHERE kind = 'missing_rows' AND encoded IS NOT NULL;
CREATE INDEX missing_rows_idx ON missing_rows (workflow, row_key);

-- Everything that stands still because something failed. The other rows go on.
--
--   raised       the code raised an error. reason says where, and the log of
--                the worker has the rest
--   lost         one run after the other lost its worker, three in a row
--   unanswered   an observable or an action had nothing to show, three times
--   refused      a hold that nobody wants could not be undone, so it stays
--   stuck        the request does not fit what its key has for good, or a hold
--                that nothing can update. Only another request helps, so a row
--                in retries does not
--   ambiguous    several rows of a view have the key that it needs. It goes on
--                once there is one, and a row in retries does not help
--
-- name is the function, observable or action, and args is what it was asked,
-- which is null for the workflow itself. For ambiguous they are the view and
-- the key. The last answer stays in
-- decision_status and is not valid. Holds stay too.
--
-- A raised or lost run starts again when a row that it read changes. A row in
-- retries starts it in any case. It asks once, so ask again after a new failure.
-- Deleting such a row asks for nothing.
--
--   INSERT INTO mw.retries SELECT workflow, row_key FROM mw.failures
CREATE VIEW failures AS
SELECT encoded::jsonb->'owner'->>0 AS workflow, encoded::jsonb->'owner'->>1 AS row_key,
       encoded::jsonb->>'kind' AS kind, encoded::jsonb->>'name' AS name,
       nullif(encoded::jsonb->>'args', '')::jsonb AS args,
       encoded::jsonb->>'reason' AS reason, (encoded::jsonb->>'since')::bigint AS since
FROM mirror_heads WHERE kind = 'failures' AND encoded IS NOT NULL;
CREATE INDEX failures_idx ON failures (workflow, row_key);

CREATE TABLE retries (workflow text NOT NULL, row_key text NOT NULL);
