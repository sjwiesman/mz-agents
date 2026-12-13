-- Run with psql -X -v ON_ERROR_STOP=1 in an empty scratch schema.
-- One accepted root reads a guard, calls one child and returns its own value.
-- All traces are complete. Text stands for canonical keys and values.
-- The inserts below stand in for verified worker replies and writer appends.
CREATE TABLE facts (k text NOT NULL, seq int NOT NULL, val text NOT NULL);
CREATE TABLE evaluations (
    evaluation_id text NOT NULL, node_key text NOT NULL, value_id text NOT NULL
);
CREATE TABLE witnesses (evaluation_id text NOT NULL, k text NOT NULL, expected text NOT NULL);
CREATE TABLE children (
    evaluation_id text NOT NULL, child_evaluation_id text NOT NULL, expected_value_id text NOT NULL
);
CREATE TABLE declarations (evaluation_id text NOT NULL, resource text NOT NULL);
CREATE TABLE acceptances (seq int NOT NULL, evaluation_id text NOT NULL);

CREATE VIEW current_inputs AS
SELECT DISTINCT ON (k) k, val FROM facts ORDER BY k, seq DESC;
CREATE INDEX inputs_by_key ON current_inputs (k);

CREATE VIEW direct_mismatches AS
SELECT DISTINCT w.evaluation_id
FROM witnesses w LEFT JOIN current_inputs i ON i.k = w.k
WHERE w.expected IS DISTINCT FROM i.val;
CREATE INDEX mismatches_by_id ON direct_mismatches (evaluation_id);

CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (evaluation_id text) AS (
        SELECT evaluation_id FROM direct_mismatches
        UNION
        SELECT c.evaluation_id
        FROM children c JOIN bad b ON c.child_evaluation_id = b.evaluation_id
    )
SELECT evaluation_id FROM bad;

CREATE INDEX invalid_by_id ON invalid_evaluations (evaluation_id);

CREATE VIEW reusable AS
SELECT DISTINCT ON (e.node_key) e.node_key, e.evaluation_id, e.value_id
FROM evaluations e LEFT JOIN invalid_evaluations b USING (evaluation_id)
WHERE b.evaluation_id IS NULL
ORDER BY e.node_key, e.evaluation_id;
CREATE INDEX reusable_by_key ON reusable (node_key);

-- Only acceptance changes the standing proof and its declaration.
CREATE VIEW standing AS
SELECT a.evaluation_id, e.value_id, c.child_evaluation_id, c.expected_value_id,
       child.node_key AS child_key, d.resource
FROM (SELECT * FROM acceptances ORDER BY seq DESC LIMIT 1) a
JOIN evaluations e USING (evaluation_id)
JOIN children c USING (evaluation_id)
JOIN evaluations child ON child.evaluation_id = c.child_evaluation_id
LEFT JOIN declarations d ON d.evaluation_id = c.child_evaluation_id;
CREATE INDEX standing_by_id ON standing (evaluation_id);

-- The guard is the root's only local read and always precedes the child call.
CREATE VIEW next_work AS
SELECT s.evaluation_id, s.value_id, s.resource,
       CASE WHEN guard.evaluation_id IS NOT NULL THEN 'invoke root'
            WHEN bad.evaluation_id IS NULL THEN 'clean'
            WHEN r.evaluation_id IS NULL THEN 'invoke child'
            WHEN r.value_id = s.expected_value_id THEN 'rebind'
            ELSE 'invoke root' END AS work,
       CASE WHEN guard.evaluation_id IS NULL AND bad.evaluation_id IS NOT NULL
                 AND r.value_id = s.expected_value_id THEN r.evaluation_id END AS replacement
FROM standing s
LEFT JOIN direct_mismatches guard ON guard.evaluation_id = s.evaluation_id
LEFT JOIN invalid_evaluations bad ON bad.evaluation_id = s.child_evaluation_id
LEFT JOIN reusable r ON r.node_key = s.child_key;
CREATE INDEX work_by_id ON next_work (evaluation_id);

INSERT INTO facts VALUES ('guard', 1, 'on'), ('route', 1, 'A'), ('A', 1, 'yes'), ('B', 1, 'yes');
INSERT INTO evaluations VALUES ('p1', 'parent', 'approved'), ('c1', 'child', 'true');
INSERT INTO witnesses VALUES ('p1', 'guard', 'on'), ('c1', 'route', 'A'), ('c1', 'A', 'yes');
INSERT INTO children VALUES ('p1', 'c1', 'true');
INSERT INTO declarations VALUES ('c1', 'hold');
INSERT INTO acceptances VALUES (1, 'p1');

-- An earlier changed guard takes precedence over a stale child.
INSERT INTO facts VALUES ('guard', 2, 'off'), ('route', 2, 'B');
SELECT * FROM next_work WHERE evaluation_id = 'p1'; -- invoke root, hold
INSERT INTO facts VALUES ('guard', 3, 'on');
SELECT * FROM next_work WHERE evaluation_id = 'p1'; -- invoke child, hold

-- Equal child result with new evidence and no declaration.
INSERT INTO evaluations VALUES ('c2', 'child', 'true');
INSERT INTO witnesses VALUES ('c2', 'route', 'B'), ('c2', 'B', 'yes');
SELECT * FROM next_work WHERE evaluation_id = 'p1'; -- rebind to c2, hold

-- A change before acceptance retracts the repair.
INSERT INTO facts VALUES ('B', 2, 'no');
SELECT * FROM next_work WHERE evaluation_id = 'p1'; -- invoke child, hold
INSERT INTO facts VALUES ('B', 3, 'yes');
SELECT * FROM next_work WHERE evaluation_id = 'p1'; -- rebind to c2, hold

-- Append the selected binding and accept it. No parent invocation.
INSERT INTO evaluations VALUES ('p2', 'parent', 'approved');
INSERT INTO witnesses VALUES ('p2', 'guard', 'on');
INSERT INTO children VALUES ('p2', 'c2', 'true');
INSERT INTO acceptances VALUES (2, 'p2');
INSERT INTO facts VALUES ('A', 2, 'no');
SELECT * FROM next_work WHERE evaluation_id = 'p2'; -- clean, no hold
INSERT INTO facts VALUES ('B', 4, 'no');
SELECT * FROM next_work WHERE evaluation_id = 'p2'; -- invoke child, no hold

-- A changed result requires a new parent invocation.
INSERT INTO evaluations VALUES ('c3', 'child', 'false');
INSERT INTO witnesses VALUES ('c3', 'route', 'B'), ('c3', 'B', 'no');
SELECT * FROM next_work WHERE evaluation_id = 'p2'; -- invoke root, no hold
