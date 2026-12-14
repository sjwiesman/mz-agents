-- Keep standing ownership intact during a blocked or failed replacement.
-- The gate belongs on the difference, since filtering desired first could
-- turn invalid evidence into authorization to clear every resource.
CREATE VIEW members AS
WITH MUTUALLY RECURSIVE
    member (owner text, eid text) AS (
        SELECT owner, eid FROM standing

        UNION

        SELECT m.owner, c.child
        FROM member m
        JOIN children c USING (eid)
    )
SELECT * FROM member;

CREATE INDEX members_idx ON members (owner, eid);

CREATE VIEW desired AS
SELECT s.owner, d.*
FROM members s
JOIN declarations d USING (eid);

CREATE VIEW may_diff AS
SELECT l.owner
FROM latest l
JOIN accepted_heads a USING (owner, seq, eid)
LEFT JOIN invalid_evaluations b USING (eid)
WHERE b.eid IS NULL;

-- Compare all actual holdings, including those placed by an early await.
-- An accepted departure has an empty desired set and a negative driver
-- witness. Reappearance invalidates that witness before another clear.
CREATE VIEW to_clear AS
SELECT c.owner, c.resource, c.kind, c.action, c.subkey, c.meter, c.pool, c.reserve
FROM confirmed c
JOIN may_diff m USING (owner)
LEFT JOIN desired d USING (owner, resource)
WHERE c.kind = 'maintain'
  AND c.target IS NOT NULL
  AND d.resource IS NULL;

-- A suspended root has narrow authority over its missing requests only.
-- A sibling's completion removes just that row. A stale witness removes all
-- authority until the new path is known.
CREATE VIEW open_requests AS
SELECT d.owner, p.*
FROM demanded d
JOIN pending p USING (eid)
JOIN latest l ON l.owner = d.owner
LEFT JOIN invalid_evaluations b ON b.eid = l.eid
WHERE b.eid IS NULL;

-- Check only keys that seek early authority. Walk from another declaration
-- of the same resource toward its callers. A collision matters only when
-- both declarations belong to the same latest path.
CREATE VIEW ambiguous_waits AS
WITH MUTUALLY RECURSIVE
    duplicate (owner text, resource text, eid text) AS (
        SELECT p.owner, p.resource, d.eid
        FROM open_requests p
        JOIN declarations d USING (resource)
        WHERE d.eid <> p.eid

        UNION

        SELECT d.owner, d.resource, c.eid
        FROM duplicate d
        JOIN children c ON c.child = d.eid
    )
SELECT owner, resource
FROM duplicate
JOIN latest USING (owner, eid);

CREATE INDEX ambiguous_idx ON ambiguous_waits (owner);

CREATE VIEW await_demand AS
SELECT p.*
FROM open_requests p
LEFT JOIN ambiguous_waits a USING (owner, resource)
WHERE a.owner IS NULL;

CREATE VIEW requested AS
SELECT owner, resource, kind, action, subkey, payload AS target,
       budget, bucket, cost, meter, pool, reserve
FROM desired
JOIN may_diff USING (owner)

UNION ALL

SELECT owner, resource, kind, action, subkey, payload,
       budget, bucket, cost, meter, pool, reserve
FROM await_demand

UNION ALL

SELECT owner, resource, kind, action, subkey, NULL::text,
       NULL::text, '', 0, meter, pool, reserve
FROM to_clear;

CREATE INDEX requested_idx ON requested (resource);

-- A committed payload is immutable. A later request under the same key
-- with different bytes remains visible and cannot consume the first receipt.
CREATE VIEW conflicts AS
SELECT r.owner, r.resource, r.target, h.operation, h.target AS admitted
FROM requested r
JOIN operation_heads h USING (resource)
WHERE r.kind = 'commit' AND r.target <> h.target;

CREATE INDEX conflicts_idx ON conflicts (owner);

-- Only maintain can advance a resource sequence, after a definitive
-- outcome and a change of target. An impossible request gets a durable
-- pre-admission error and cannot consume an operation ID or a charge.
CREATE VIEW differences AS
SELECT
    r.resource,
    coalesce(h.seq, 0) + 1 AS seq,
    r.owner,
    r.kind,
    r.action,
    r.subkey,
    r.target,
    c.target AS previous,
    CASE WHEN c.target IS NOT NULL THEN c.result END AS receipt,
    r.budget, r.bucket, r.cost,
    r.meter, r.pool, r.reserve
FROM requested r
LEFT JOIN operation_heads h USING (resource)
LEFT JOIN confirmed c USING (resource)
LEFT JOIN rejections x ON r.resource = x.resource AND r.target = x.target
WHERE x.resource IS NULL
  AND (
      h.operation IS NULL
      OR (
          r.kind = 'maintain'
          AND h.evidence IS NOT NULL
          AND r.target IS DISTINCT FROM h.target
          AND r.target IS DISTINCT FROM c.target
      )
  );

CREATE INDEX differences_idx ON differences (owner);
