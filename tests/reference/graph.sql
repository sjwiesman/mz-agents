-- Trace fixtures append inputs, evaluations and root decisions independently.
-- Text stands for scoped identities and exact typed values. Each assertion
-- inspects the work and published evidence that follow from those facts.

-- seq orders versions of a key. Freshness can change without a value change.
CREATE TABLE facts (
    k text,
    seq int,
    val text,
    fresh bool
);

-- A node key identifies the call. Each execution has its own eid, evidence
-- and declarations. SQL NULL marks an unfinished result.
CREATE TABLE evaluations (
    eid text,
    node_key text,
    result text
);

-- Reads, calls and waits share the same position space within an evaluation.
-- A read depends on a particular value. A call depends on the exact proof
-- that returned the value the caller consumed.
CREATE TABLE witnesses (
    eid text,
    pos int,
    k text,
    expected text
);

CREATE TABLE children (
    eid text,
    pos int,
    child text
);

-- Multiple requests can share the final position of a suspended trace.
-- A declaration can also stand without a corresponding wait.
CREATE TABLE waits (
    eid text,
    pos int,
    request text
);

CREATE TABLE declarations (
    eid text,
    resource text
);

-- The latest attempt determines where computation resumes. Acceptance
-- selects the proof whose declarations and result belong to the owner.
CREATE TABLE attempts (
    owner text,
    seq int,
    eid text
);

CREATE TABLE acceptances (
    owner text,
    seq int
);

-- Only terminal outcomes count as receipts. An uncertain write stays pending.
CREATE TABLE receipts (
    request text,
    outcome text
);

-- Input versions, root attempts and acceptances advance independently.
-- A late reply with a lower sequence cannot supersede a newer attempt.
CREATE VIEW current_inputs AS
SELECT DISTINCT ON (k) k, val, fresh
FROM facts
ORDER BY k, seq DESC;

CREATE INDEX current_by_key ON current_inputs (k);

CREATE VIEW latest AS
SELECT DISTINCT ON (owner) *
FROM attempts
ORDER BY owner, seq DESC;

CREATE INDEX latest_by_owner ON latest (owner);

-- The last accepted proof stays visible during a replacement or a wait.
CREATE VIEW standing AS
SELECT DISTINCT ON (owner) owner, seq, eid, result
FROM acceptances
JOIN attempts USING (owner, seq)
JOIN evaluations USING (eid)
ORDER BY owner, seq DESC;

CREATE INDEX standing_by_owner ON standing (owner);

-- The left join retains witnesses for missing keys. IS NOT TRUE rejects
-- both a missing input and an expired one, even if its payload still matches.
CREATE VIEW direct_mismatches AS
SELECT w.eid, w.pos
FROM witnesses w
LEFT JOIN current_inputs i ON w.k = i.k
WHERE i.fresh IS NOT TRUE
   OR w.expected IS DISTINCT FROM i.val;

CREATE INDEX mismatch_by_id ON direct_mismatches (eid);

-- Follow child edges upwards to every affected caller. UNION merges paths
-- from multiple stale reads or a descendant shared by several callers.
CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (eid text) AS (
        SELECT eid
        FROM direct_mismatches

        UNION

        SELECT c.eid
        FROM children c
        JOIN bad b ON c.child = b.eid
    )
SELECT *
FROM bad;

CREATE INDEX invalid_by_id ON invalid_evaluations (eid);

-- Choose one complete, valid proof for each exact call. The eid tie-break
-- keeps the choice stable when several proofs answer the same question.
CREATE VIEW reusable AS
SELECT DISTINCT ON (e.node_key)
    e.node_key,
    e.eid,
    e.result
FROM evaluations e
LEFT JOIN invalid_evaluations b USING (eid)
WHERE b.eid IS NULL
  AND e.result IS NOT NULL
ORDER BY e.node_key, e.eid;

CREATE INDEX reuse_by_key ON reusable (node_key);

-- Each receipt removes just its request. The caller can resume the wait
-- position once every request there has a terminal outcome.
CREATE VIEW pending AS
SELECT w.*
FROM waits w
LEFT JOIN receipts r USING (request)
WHERE r.request IS NULL;

CREATE INDEX pending_by_id ON pending (eid);

-- A changed guard can skip a later child or wait. Choose the earliest
-- affected slot across all three kinds of dependency. A completed wait
-- still needs the caller to run and consume its answers.
CREATE VIEW first_issue AS
SELECT eid, min(pos) AS pos
FROM (
    SELECT eid, pos
    FROM direct_mismatches

    UNION ALL

    SELECT c.eid, c.pos
    FROM children c
    JOIN evaluations e ON c.child = e.eid
    LEFT JOIN invalid_evaluations b ON c.child = b.eid
    WHERE b.eid IS NOT NULL
       OR e.result IS NULL

    UNION ALL

    SELECT eid, pos
    FROM waits
)
GROUP BY eid;

-- Only an equal, complete child value permits a change of binding without
-- running the caller. SQL NULL cannot compare equal here. Group pending
-- requests by position so a wait for many results produces one action.
CREATE VIEW next_action AS
SELECT
    f.eid,
    f.pos,
    c.child,
    r.eid AS replacement,
    CASE
        WHEN c.child IS NOT NULL AND r.eid IS NULL THEN 'descend'
        WHEN c.child IS NOT NULL AND e.result = r.result THEN 'repair'
        WHEN p.eid IS NOT NULL THEN 'wait'
        ELSE 'invoke'
    END AS action
FROM first_issue f
LEFT JOIN children c USING (eid, pos)
LEFT JOIN evaluations e ON c.child = e.eid
LEFT JOIN reusable r ON e.node_key = r.node_key
LEFT JOIN (
    SELECT DISTINCT eid, pos
    FROM pending
) p ON f.eid = p.eid AND f.pos = p.pos;

CREATE INDEX action_by_id ON next_action (eid);

-- Demand follows one path per owner from the latest attempt down to the
-- first action. A retained suffix can be invalid without waking the owner.
CREATE VIEW demanded AS
WITH MUTUALLY RECURSIVE
    path (owner text, eid text) AS (
        SELECT owner, eid
        FROM latest

        UNION

        SELECT p.owner, a.child
        FROM path p
        JOIN next_action a USING (eid)
        WHERE a.action = 'descend'
    )
SELECT *
FROM path;

CREATE INDEX demand_by_owner ON demanded (owner, eid);

-- Only an invocation needs Python. Repair supplies a replacement proof at
-- the exact slot where the unchanged caller consumed the child's result.
CREATE VIEW due_nodes AS
SELECT d.owner, e.node_key
FROM demanded d
JOIN next_action a USING (eid)
JOIN evaluations e USING (eid)
WHERE a.action = 'invoke';

CREATE INDEX due_by_owner ON due_nodes (owner);

CREATE VIEW repairable AS
SELECT d.owner, d.eid, a.pos, a.replacement
FROM demanded d
JOIN next_action a USING (eid)
WHERE a.action = 'repair';

CREATE INDEX repairs_by_owner ON repairable (owner);

-- Copy the whole selected path in one batch. A repaired parent may have
-- another stale slot. Binding the partial copy into a new attempt lets SQL
-- advance to that slot without treating the parent as reusable.
CREATE VIEW repair_path AS
SELECT
    d.owner,
    d.eid,
    a.pos,
    d.eid = l.eid AS is_root,
    CASE WHEN a.action = 'repair' THEN a.replacement END AS replacement
FROM demanded d
JOIN next_action a USING (eid)
JOIN latest l ON d.owner = l.owner
JOIN repairable r ON d.owner = r.owner;

CREATE INDEX path_by_owner ON repair_path (owner);

-- Restrict pending requests to the reached wait position. If an earlier read
-- changes, demand for the wait disappears until that path is reached again.
CREATE VIEW requested AS
SELECT d.owner, p.request
FROM demanded d
JOIN next_action a USING (eid)
JOIN pending p USING (eid, pos)
WHERE a.action = 'wait';

CREATE INDEX requests_by_owner ON requested (owner);

-- Publication requires a valid, completed root at the latest sequence.
-- The acceptance join prevents offering the same decision twice.
CREATE VIEW publishable AS
SELECT l.owner, l.seq, l.eid
FROM latest l
JOIN evaluations e USING (eid)
LEFT JOIN invalid_evaluations b USING (eid)
LEFT JOIN acceptances a USING (owner, seq)
WHERE e.result IS NOT NULL
  AND b.eid IS NULL
  AND a.seq IS NULL;

CREATE INDEX publish_by_owner ON publishable (owner);

-- Only accepted roots contribute declarations. Leave the attempt sequence
-- out of recursive membership so shared subtrees retain their identities
-- when a repaired version of the root is accepted.
CREATE VIEW members AS
WITH MUTUALLY RECURSIVE
    used (owner text, eid text) AS (
        SELECT owner, eid
        FROM standing

        UNION

        SELECT u.owner, c.child
        FROM used u
        JOIN children c USING (eid)
    )
SELECT *
FROM used;

CREATE INDEX members_by_owner ON members (owner, eid);

-- Reused children still contribute their local declarations. The ownership
-- fixture checks separately whether the current decision permits action.
CREATE VIEW desired AS
SELECT m.owner, d.resource
FROM members m
JOIN declarations d USING (eid);

CREATE INDEX desired_by_owner ON desired (owner);

-- Compare the accepted read set with a cold execution. Equal return values
-- alone cannot detect a repair that kept watching the wrong input.
CREATE VIEW accepted_reads AS
SELECT DISTINCT m.owner, w.k, w.expected
FROM members m
JOIN witnesses w USING (eid);

CREATE INDEX reads_by_owner ON accepted_reads (owner);
