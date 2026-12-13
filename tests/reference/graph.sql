-- Text identifies exact, scoped keys and typed values. SQL NULL denotes an unfinished call.
CREATE TABLE facts (k text, seq int, val text, fresh bool);
CREATE TABLE evaluations (eid text, node_key text, result text);
CREATE TABLE witnesses (eid text, pos int, k text, expected text);
CREATE TABLE children (eid text, pos int, child text);
CREATE TABLE waits (eid text, pos int, request text);
CREATE TABLE declarations (eid text, resource text);
CREATE TABLE attempts (owner text, seq int, eid text);
CREATE TABLE acceptances (owner text, seq int);
CREATE TABLE receipts (request text, outcome text);

CREATE VIEW current_inputs AS
SELECT DISTINCT ON (k) k, val, fresh FROM facts ORDER BY k, seq DESC;
CREATE INDEX current_by_key ON current_inputs (k);
CREATE VIEW latest AS
SELECT DISTINCT ON (owner) * FROM attempts ORDER BY owner, seq DESC;
CREATE INDEX latest_by_owner ON latest (owner);
CREATE VIEW standing AS
SELECT DISTINCT ON (owner) owner, seq, eid, result
FROM acceptances JOIN attempts USING (owner, seq) JOIN evaluations USING (eid)
ORDER BY owner, seq DESC;
CREATE INDEX standing_by_owner ON standing (owner);

CREATE VIEW direct_mismatches AS
SELECT w.eid, w.pos FROM witnesses w LEFT JOIN current_inputs i ON w.k = i.k
WHERE i.fresh IS NOT TRUE OR w.expected IS DISTINCT FROM i.val;
CREATE INDEX mismatch_by_id ON direct_mismatches (eid);
CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (eid text) AS (
        SELECT eid FROM direct_mismatches
        UNION
        SELECT c.eid FROM children c JOIN bad b ON c.child = b.eid
    )
SELECT * FROM bad;
CREATE INDEX invalid_by_id ON invalid_evaluations (eid);
CREATE VIEW reusable AS
SELECT DISTINCT ON (e.node_key) e.node_key, e.eid, e.result
FROM evaluations e LEFT JOIN invalid_evaluations b USING (eid)
WHERE b.eid IS NULL AND e.result IS NOT NULL
ORDER BY e.node_key, e.eid;
CREATE INDEX reuse_by_key ON reusable (node_key);

-- A wait group resumes only after every member has a terminal receipt.
CREATE VIEW pending AS
SELECT w.* FROM waits w LEFT JOIN receipts r USING (request)
WHERE r.request IS NULL;
CREATE INDEX pending_by_id ON pending (eid);
CREATE VIEW first_issue AS
SELECT eid, min(pos) AS pos FROM (
    SELECT eid, pos FROM direct_mismatches
    UNION ALL SELECT c.eid, c.pos FROM children c
    JOIN evaluations e ON c.child = e.eid
    LEFT JOIN invalid_evaluations b ON c.child = b.eid
    WHERE b.eid IS NOT NULL OR e.result IS NULL
    UNION ALL SELECT eid, pos FROM waits
) GROUP BY eid;

-- Each damaged proof has at most one next action. A replacement is conditional
-- on the exact value the caller consumed, including control tags.
CREATE VIEW next_action AS
SELECT f.eid, f.pos, c.child, r.eid AS replacement,
    CASE WHEN c.child IS NOT NULL AND r.eid IS NULL THEN 'descend'
         WHEN c.child IS NOT NULL AND e.result = r.result THEN 'repair'
         WHEN p.eid IS NOT NULL THEN 'wait'
         ELSE 'invoke' END AS action
FROM first_issue f
LEFT JOIN children c USING (eid, pos)
LEFT JOIN evaluations e ON c.child = e.eid
LEFT JOIN reusable r ON e.node_key = r.node_key
LEFT JOIN (SELECT DISTINCT eid, pos FROM pending) p ON f.eid = p.eid AND f.pos = p.pos;
CREATE INDEX action_by_id ON next_action (eid);
CREATE VIEW demanded AS
WITH MUTUALLY RECURSIVE
    path (owner text, eid text) AS (
        SELECT owner, eid FROM latest
        UNION
        SELECT p.owner, a.child FROM path p JOIN next_action a USING (eid)
        WHERE a.action = 'descend'
    )
SELECT * FROM path;
CREATE INDEX demand_by_owner ON demanded (owner, eid);
CREATE VIEW due_nodes AS
SELECT d.owner, e.node_key FROM demanded d JOIN next_action a USING (eid)
JOIN evaluations e USING (eid) WHERE a.action = 'invoke';
CREATE INDEX due_by_owner ON due_nodes (owner);
CREATE VIEW repairable AS
SELECT d.owner, d.eid, a.pos, a.replacement FROM demanded d JOIN next_action a USING (eid)
WHERE a.action = 'repair';
CREATE INDEX repairs_by_owner ON repairable (owner);
-- Copy the active path in one batch. A repaired parent may have another
-- stale slot, so it cannot necessarily be selected through reusable yet.
CREATE VIEW repair_path AS
SELECT d.owner, d.eid, a.pos, d.eid = l.eid AS is_root,
       CASE WHEN a.action = 'repair' THEN a.replacement END AS replacement
FROM demanded d JOIN next_action a USING (eid)
JOIN latest l ON d.owner = l.owner JOIN repairable r ON d.owner = r.owner;
CREATE INDEX path_by_owner ON repair_path (owner);
CREATE VIEW requested AS
SELECT d.owner, p.request FROM demanded d JOIN next_action a USING (eid)
JOIN pending p USING (eid, pos) WHERE a.action = 'wait';
CREATE INDEX requests_by_owner ON requested (owner);
CREATE VIEW publishable AS
SELECT l.owner, l.seq, l.eid FROM latest l JOIN evaluations e USING (eid)
LEFT JOIN invalid_evaluations b USING (eid) LEFT JOIN acceptances a USING (owner, seq)
WHERE e.result IS NOT NULL AND b.eid IS NULL AND a.seq IS NULL;
CREATE INDEX publish_by_owner ON publishable (owner);

-- A new attempt never changes the previously accepted declaration set.
CREATE VIEW members AS
WITH MUTUALLY RECURSIVE
    used (owner text, eid text) AS (
        SELECT owner, eid FROM standing
        UNION
        SELECT u.owner, c.child FROM used u JOIN children c USING (eid)
    )
SELECT * FROM used;
CREATE INDEX members_by_owner ON members (owner, eid);
CREATE VIEW desired AS
SELECT m.owner, d.resource FROM members m JOIN declarations d USING (eid);
CREATE INDEX desired_by_owner ON desired (owner);
CREATE VIEW accepted_reads AS
SELECT DISTINCT m.owner, w.k, w.expected FROM members m JOIN witnesses w USING (eid);
CREATE INDEX reads_by_owner ON accepted_reads (owner);
