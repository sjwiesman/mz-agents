-- A local result is a copy of an exact, already encoded answer. JSON null
-- is text here. SQL NULL is never a successful copy.
CREATE VIEW local_copies AS
SELECT operation, resource, epoch, authorized,
       CASE kind WHEN 'seal' THEN target WHEN 'promote' THEN receipt END AS value
FROM delivery WHERE kind IN ('seal', 'promote');

CREATE INDEX local_copies_idx ON local_copies (operation);

-- Follow helper, range and current output edges from just the roots with
-- eligible freezes. Each producer key is also recorded on a negative read.
-- Keys for an externally supplied row have no resolver version. The relay
-- must check the live proof again even if all these versions still match.
CREATE VIEW freeze_reads AS
WITH MUTUALLY RECURSIVE
    reach (proof text, eid text) AS (
        SELECT proof, proof FROM ready WHERE kind IN ('seal', 'promote')
        UNION
        SELECT r.proof, d.child FROM reach r JOIN dependencies d USING (eid)
    )
SELECT proof, 'proof'::text AS scope, substring(source FROM 2) || ':' || k AS k
FROM reach JOIN reads_by_node USING (eid) WHERE left(source, 1) = '@'
UNION
SELECT proof, 'resource', resource FROM reach JOIN declarations_by_node USING (eid)
UNION
SELECT proof, 'resource', fingerprint FROM reach JOIN observations_by_node USING (eid);

CREATE INDEX freeze_reads_idx ON freeze_reads (proof);

-- At the relay pin the current batch is still outside the graph. Compare
-- the exact proof, target, operation identity and bytes. Keep the result
-- as a bit on the assignment so future changes cannot retract a winner.
CREATE VIEW freeze_checks AS
SELECT t.ticket, p.ticket IS NULL OR EXISTS (
    SELECT 1 FROM ready r
    WHERE r.kind = p.body->>'kind'
      AND r.owner = p.body->>'owner' AND r.resource = p.body->>'resource'
      AND r.proof = p.body->>'proof' AND r.target = p.body->>'target'
      AND r.receipt_operation IS NOT DISTINCT FROM (p.body->>'receipt_operation')
      AND r.receipt IS NOT DISTINCT FROM (p.body->>'receipt')
) AS authorized
FROM pending_tickets t LEFT JOIN (
    -- Only combined tickets contain both a reservation and its own
    -- settlement. Ordinary reservations retain their later delivery gate.
    SELECT a.ticket, a.val::jsonb AS body
    FROM accesses a JOIN accesses b USING (ticket)
    WHERE a.scope = 'reserve' AND b.scope = 'settle' AND a.k = b.k
) p USING (ticket);

CREATE INDEX freeze_checks_idx ON freeze_checks (ticket);
