-- Run with psql -X -v ON_ERROR_STOP=1 in an empty scratch schema.
-- One root reads a guard, calls a child and returns a decision. The child
-- can change its reads and drop a hold while returning the same Boolean.
-- All traces are complete. Text stands for canonical keys and values.

-- Facts have independent version sequences per input key.
CREATE TABLE facts (
    k text NOT NULL,
    seq int NOT NULL,
    val text NOT NULL
);

-- The key identifies the call, the evaluation ID identifies its evidence,
-- and the value ID identifies the answer consumed by its caller.
CREATE TABLE evaluations (
    evaluation_id text NOT NULL,
    node_key text NOT NULL,
    value_id text NOT NULL
);

CREATE TABLE witnesses (
    evaluation_id text NOT NULL,
    k text NOT NULL,
    expected text NOT NULL
);

-- An edge records both the proof used and the answer expected at that call.
CREATE TABLE children (
    evaluation_id text NOT NULL,
    child_evaluation_id text NOT NULL,
    expected_value_id text NOT NULL
);

-- The child declares the resource. Only the accepted parent determines
-- which child's declaration contributes to the standing decision.
CREATE TABLE declarations (
    evaluation_id text NOT NULL,
    resource text NOT NULL
);

CREATE TABLE acceptances (
    seq int NOT NULL,
    evaluation_id text NOT NULL
);

-- A new fact supersedes the previous value for its key without changing
-- the historical evidence recorded by a function.
CREATE VIEW current_inputs AS
SELECT DISTINCT ON (k) k, val
FROM facts
ORDER BY k, seq DESC;

CREATE INDEX inputs_by_key ON current_inputs (k);

-- Every expected value in this fixture is present. The left join makes
-- a missing key a mismatch as well as a key with a different value.
CREATE VIEW direct_mismatches AS
SELECT DISTINCT w.evaluation_id
FROM witnesses w
LEFT JOIN current_inputs i ON i.k = w.k
WHERE w.expected IS DISTINCT FROM i.val;

CREATE INDEX mismatches_by_id ON direct_mismatches (evaluation_id);

-- Propagate a stale read upwards along the exact child edges. Two proofs
-- of the same node can have different validity at the same timestamp.
CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (evaluation_id text) AS (
        SELECT evaluation_id
        FROM direct_mismatches

        UNION

        SELECT c.evaluation_id
        FROM children c
        JOIN bad b ON c.child_evaluation_id = b.evaluation_id
    )
SELECT evaluation_id
FROM bad;

CREATE INDEX invalid_by_id ON invalid_evaluations (evaluation_id);

-- Select a valid answer by call identity. The evaluation ID breaks ties
-- when several stored proofs of the same call remain valid.
CREATE VIEW reusable AS
SELECT DISTINCT ON (e.node_key)
    e.node_key,
    e.evaluation_id,
    e.value_id
FROM evaluations e
LEFT JOIN invalid_evaluations b USING (evaluation_id)
WHERE b.evaluation_id IS NULL
ORDER BY e.node_key, e.evaluation_id;

CREATE INDEX reusable_by_key ON reusable (node_key);

-- There is one parent and one call site. The left join preserves the
-- parent even when the child declares no resource.
CREATE VIEW standing AS
SELECT
    a.evaluation_id,
    e.value_id,
    c.child_evaluation_id,
    c.expected_value_id,
    child.node_key AS child_key,
    d.resource
FROM (
    SELECT *
    FROM acceptances
    ORDER BY seq DESC
    LIMIT 1
) a
JOIN evaluations e USING (evaluation_id)
JOIN children c USING (evaluation_id)
JOIN evaluations child ON child.evaluation_id = c.child_evaluation_id
LEFT JOIN declarations d ON d.evaluation_id = c.child_evaluation_id;

CREATE INDEX standing_by_id ON standing (evaluation_id);

-- The guard is the parent's only local read and precedes the child call.
-- A changed guard can skip the child entirely. With the guard intact, an
-- equal child answer lets SQL replace the proof and keep the parent's value.
CREATE VIEW next_work AS
SELECT
    s.evaluation_id,
    s.value_id,
    s.resource,
    CASE
        WHEN guard.evaluation_id IS NOT NULL THEN 'invoke root'
        WHEN bad.evaluation_id IS NULL THEN 'clean'
        WHEN r.evaluation_id IS NULL THEN 'invoke child'
        WHEN r.value_id = s.expected_value_id THEN 'rebind'
        ELSE 'invoke root'
    END AS work,
    CASE
        WHEN guard.evaluation_id IS NULL
         AND bad.evaluation_id IS NOT NULL
         AND r.value_id = s.expected_value_id
        THEN r.evaluation_id
    END AS replacement
FROM standing s
LEFT JOIN direct_mismatches guard ON guard.evaluation_id = s.evaluation_id
LEFT JOIN invalid_evaluations bad ON bad.evaluation_id = s.child_evaluation_id
LEFT JOIN reusable r ON r.node_key = s.child_key;

CREATE INDEX work_by_id ON next_work (evaluation_id);

-- p1 accepts c1's answer over A and its hold. These inserts represent the
-- verified worker traces and the runtime's acceptance of that decision.
INSERT INTO facts VALUES
    ('guard', 1, 'on'),
    ('route', 1, 'A'),
    ('A', 1, 'yes'),
    ('B', 1, 'yes');

INSERT INTO evaluations VALUES
    ('p1', 'parent', 'approved'),
    ('c1', 'child', 'true');

INSERT INTO witnesses VALUES
    ('p1', 'guard', 'on'),
    ('c1', 'route', 'A'),
    ('c1', 'A', 'yes');

INSERT INTO children VALUES ('p1', 'c1', 'true');
INSERT INTO declarations VALUES ('c1', 'hold');
INSERT INTO acceptances VALUES (1, 'p1');

-- Both reads change. The guard takes priority, so the root is due.
INSERT INTO facts VALUES
    ('guard', 2, 'off'),
    ('route', 2, 'B');

SELECT * FROM next_work WHERE evaluation_id = 'p1';

-- Restoring the guard leaves only the child due. The hold still stands.
INSERT INTO facts VALUES ('guard', 3, 'on');

SELECT * FROM next_work WHERE evaluation_id = 'p1';

-- c2 watches B and returns true without declaring a hold. SQL proposes
-- rebinding to c2. The standing row still shows p1 and its hold.
INSERT INTO evaluations VALUES ('c2', 'child', 'true');

INSERT INTO witnesses VALUES
    ('c2', 'route', 'B'),
    ('c2', 'B', 'yes');

SELECT * FROM next_work WHERE evaluation_id = 'p1';

-- Changing B before acceptance retracts the repair and demands the child.
INSERT INTO facts VALUES ('B', 2, 'no');

SELECT * FROM next_work WHERE evaluation_id = 'p1';

-- Restoring B makes c2 reusable again.
INSERT INTO facts VALUES ('B', 3, 'yes');

SELECT * FROM next_work WHERE evaluation_id = 'p1';

-- p2 keeps p1's result and guard, and binds the call to c2. Accepting p2
-- removes the hold. Changing A leaves p2 clean because only c1 read A.
INSERT INTO evaluations VALUES ('p2', 'parent', 'approved');
INSERT INTO witnesses VALUES ('p2', 'guard', 'on');
INSERT INTO children VALUES ('p2', 'c2', 'true');
INSERT INTO acceptances VALUES (2, 'p2');
INSERT INTO facts VALUES ('A', 2, 'no');

SELECT * FROM next_work WHERE evaluation_id = 'p2';

-- Changing B invalidates c2 and demands a new child answer.
INSERT INTO facts VALUES ('B', 4, 'no');

SELECT * FROM next_work WHERE evaluation_id = 'p2';

-- c3 returns false. The parent now needs to compute its own answer again.
INSERT INTO evaluations VALUES ('c3', 'child', 'false');

INSERT INTO witnesses VALUES
    ('c3', 'route', 'B'),
    ('c3', 'B', 'no');

SELECT * FROM next_work WHERE evaluation_id = 'p2';
