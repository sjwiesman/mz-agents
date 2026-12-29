-- What the engine publishes itself. runtime.sql has the same two relations,
-- mirror_heads and delivery_log, for an engine whose results are tables of a DDIR
-- runtime.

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
