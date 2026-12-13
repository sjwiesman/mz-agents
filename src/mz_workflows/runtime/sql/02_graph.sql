-- Source markers express readiness even when a projection is empty.
CREATE VIEW blocked_sources AS
SELECT DISTINCT source FROM input_rows WHERE k IS NULL AND payload IS NOT NULL;
CREATE INDEX blocked_idx ON blocked_sources (source);
CREATE VIEW grouped_inputs AS
SELECT source, k, min(payload) AS payload, count(*) <> 1 AS invalid
FROM input_rows WHERE k IS NOT NULL GROUP BY source, k;
CREATE VIEW driver_keys AS
SELECT w.workflow, i.k, i.payload, i.invalid OR b.source IS NOT NULL AS invalid
FROM workflows w JOIN grouped_inputs i USING (source) LEFT JOIN blocked_sources b USING (source);
CREATE VIEW driving_keys AS
SELECT workflow || ':' || k AS owner, workflow, k AS row_key, payload
FROM driver_keys WHERE NOT invalid;
CREATE INDEX drivers_idx ON driving_keys (owner);

-- A pending producer and a disappeared producer with an old value are unavailable.
CREATE VIEW inputs AS
SELECT source, k, payload, invalid, NULL::text AS producer FROM grouped_inputs
UNION ALL
SELECT '@' || coalesce(d.workflow, s.workflow), coalesce(d.k,s.row_key), s.encoded,
       d.invalid IS NOT FALSE OR s.eid IS NULL, s.eid
FROM driver_keys d FULL OUTER JOIN (
    SELECT workflow,row_key,encoded,eid FROM workflow_outputs JOIN standing USING (workflow,row_key)
) s ON d.workflow = s.workflow AND d.k = s.row_key;
CREATE VIEW unavailable_sources AS
SELECT source FROM blocked_sources
UNION ALL
SELECT '@' || w.workflow FROM workflows w JOIN blocked_sources b USING (source);
CREATE INDEX unavailable_idx ON unavailable_sources (source);
CREATE VIEW observed AS
SELECT w.eid, w.pos, i.producer, coalesce(i.invalid,false) OR b.source IS NOT NULL AS unavailable,
       w.blocked OR i.payload IS DISTINCT FROM w.expected AS changed
FROM witnesses w LEFT JOIN inputs i ON w.source=i.source AND w.k=i.k
LEFT JOIN unavailable_sources b ON b.source=w.source;
CREATE VIEW direct_mismatches AS
SELECT eid, pos FROM observed WHERE unavailable OR changed;
CREATE INDEX direct_idx ON direct_mismatches (eid);
CREATE VIEW dependencies AS
SELECT eid, child FROM children UNION ALL
SELECT eid, producer FROM observed WHERE producer IS NOT NULL;
CREATE VIEW invalid_evaluations AS
WITH MUTUALLY RECURSIVE
    bad (eid text) AS (
        SELECT eid FROM direct_mismatches
        UNION
        SELECT d.eid FROM dependencies d JOIN bad b ON d.child=b.eid
    )
SELECT * FROM bad;
CREATE INDEX bad_idx ON invalid_evaluations (eid);
CREATE VIEW current_inputs AS
SELECT i.source,i.k,i.payload, i.invalid OR b.eid IS NOT NULL AS invalid
FROM inputs i LEFT JOIN invalid_evaluations b ON i.producer=b.eid;
CREATE INDEX current_idx ON current_inputs (source,k);
CREATE VIEW decision_status AS
SELECT s.workflow,s.row_key, b.eid IS NULL AS valid
FROM standing s LEFT JOIN invalid_evaluations b USING (eid);
CREATE INDEX status_idx ON decision_status (workflow,row_key);
CREATE VIEW reusable AS
SELECT DISTINCT ON (node_key) node_key,eid,result FROM evaluations
LEFT JOIN invalid_evaluations b USING (eid)
WHERE b.eid IS NULL AND result IS NOT NULL
ORDER BY node_key,eid;
CREATE INDEX reuse_idx ON reusable (node_key);

CREATE VIEW issues AS
SELECT o.eid, o.pos, o.unavailable OR b.eid IS NOT NULL AS blocked
FROM observed o LEFT JOIN invalid_evaluations b ON o.producer=b.eid
WHERE o.unavailable OR o.changed OR b.eid IS NOT NULL
UNION ALL
SELECT c.eid,c.pos,false FROM children c JOIN invalid_evaluations b ON c.child=b.eid;
CREATE VIEW first_issue AS
SELECT DISTINCT ON (eid) * FROM issues ORDER BY eid,pos;
CREATE VIEW next_action AS
SELECT f.eid, f.pos, c.child, r.eid AS replacement,
    CASE WHEN f.blocked THEN 'wait'
         WHEN c.child IS NOT NULL AND r.eid IS NULL THEN 'descend'
         WHEN c.child IS NOT NULL AND e.result = r.result THEN 'repair'
         ELSE 'invoke' END AS action
FROM first_issue f
LEFT JOIN children c USING (eid,pos)
LEFT JOIN evaluations e ON c.child=e.eid
LEFT JOIN reusable r ON e.node_key=r.node_key;
CREATE INDEX next_idx ON next_action (eid);
CREATE VIEW demanded AS
WITH MUTUALLY RECURSIVE
    path (owner text,eid text) AS (
        SELECT owner,eid FROM latest JOIN driving_keys USING (owner)
        UNION
        SELECT p.owner,a.child FROM path p JOIN next_action a USING (eid) WHERE a.action='descend'
    )
SELECT * FROM path;
CREATE INDEX path_idx ON demanded (owner);
CREATE VIEW repair_path AS
SELECT d.owner,d.eid,a.pos,d.eid=l.eid AS is_root,
       CASE WHEN a.action='repair' THEN a.replacement END AS replacement
FROM demanded d JOIN next_action a USING (eid) JOIN latest l ON d.owner=l.owner;
CREATE INDEX repair_idx ON repair_path (owner);
CREATE VIEW publishable AS
SELECT l.owner,l.eid FROM latest l JOIN driving_keys d USING (owner)
JOIN evaluations e USING (eid)
LEFT JOIN invalid_evaluations b USING (eid) LEFT JOIN acceptances a USING (owner,seq)
WHERE e.result IS NOT NULL AND b.eid IS NULL AND a.seq IS NULL;
CREATE INDEX publish_idx ON publishable (owner);

-- The driver is the first witness of each root. A changed driver supplies fresh arguments.
CREATE VIEW work AS
SELECT d.owner, d.workflow, d.row_key, coalesce(l.seq,0) AS seq, 'invoke'::text AS action,
       d.workflow AS fn, d.payload AS args, NULL::text AS eid
FROM driving_keys d LEFT JOIN latest l USING (owner) WHERE l.eid IS NULL
UNION ALL
SELECT l.owner,l.workflow,l.row_key,l.seq,'withdraw',l.workflow,w.source,l.eid
FROM latest l JOIN workflows w USING (workflow)
LEFT JOIN grouped_inputs i ON i.source=w.source AND i.k=l.row_key
LEFT JOIN blocked_sources b ON b.source=w.source
WHERE NOT l.departed AND i.k IS NULL AND b.source IS NULL
UNION ALL
SELECT d.owner,d.workflow,d.row_key,l.seq,a.action,e.fn,
       CASE WHEN l.eid=a.eid THEN d.payload ELSE e.args END,a.eid
FROM driving_keys d JOIN latest l USING (owner) JOIN demanded p USING (owner)
JOIN next_action a ON p.eid=a.eid JOIN evaluations e ON a.eid=e.eid
WHERE a.action IN ('invoke','repair')
UNION ALL
SELECT owner,workflow,row_key,seq,'publish',NULL::text,NULL::text,eid
FROM publishable JOIN latest USING (owner,eid);
CREATE INDEX work_idx ON work (owner);
