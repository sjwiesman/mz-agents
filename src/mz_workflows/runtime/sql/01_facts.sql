CREATE TABLE deployment (manifest text NOT NULL);
CREATE TABLE workflows (workflow text NOT NULL, source text NOT NULL);
CREATE TABLE evaluations (
    eid text NOT NULL, node_key text NOT NULL, fn text NOT NULL, args text NOT NULL, result text
);
CREATE TABLE witnesses (eid text, pos int, source text, k text, expected text, blocked bool);
CREATE TABLE children (eid text, pos int, child text);
CREATE TABLE attempts (owner text, seq bigint, eid text, workflow text, row_key text, departed bool);
CREATE TABLE acceptances (owner text, seq bigint);

CREATE VIEW installed AS SELECT manifest FROM deployment;
CREATE DEFAULT INDEX ON installed;
CREATE VIEW by_id AS SELECT * FROM evaluations;
CREATE INDEX eval_idx ON by_id (eid);
CREATE VIEW reads_by_node AS SELECT * FROM witnesses;
CREATE INDEX reads_idx ON reads_by_node (eid);
CREATE VIEW calls_by_node AS SELECT * FROM children;
CREATE INDEX calls_idx ON calls_by_node (eid);
CREATE INDEX parents_idx ON calls_by_node (child);
CREATE VIEW latest AS SELECT DISTINCT ON (owner) * FROM attempts ORDER BY owner, seq DESC;
CREATE INDEX latest_idx ON latest (owner);
CREATE VIEW accepted_heads AS
SELECT DISTINCT ON (owner) owner, seq, eid, workflow, row_key, result, departed
FROM acceptances JOIN attempts USING (owner, seq) JOIN evaluations USING (eid)
ORDER BY owner, seq DESC;
CREATE VIEW standing AS SELECT * FROM accepted_heads WHERE NOT departed;
CREATE INDEX standing_idx ON standing (owner);
CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT workflow, row_key, result::jsonb AS value, result AS encoded
FROM standing;
CREATE INDEX outputs_idx ON workflow_outputs (workflow, row_key);
