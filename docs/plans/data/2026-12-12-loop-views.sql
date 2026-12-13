-- Run with psql -X -v ON_ERROR_STOP=1 in an empty scratch schema.
-- One loop, one tree per range, immutable verified blocks and no nested loops.
-- State and payload strings stand in for exact typed object references.
CREATE TABLE blocks (
    bid int NOT NULL, lo int NOT NULL, hi int NOT NULL,
    incoming text NOT NULL, outgoing text NOT NULL, stopped bool NOT NULL
);
CREATE TABLE edges (parent int NOT NULL, child int NOT NULL);
CREATE TABLE witnesses (bid int NOT NULL, k text NOT NULL, expected text NOT NULL);
CREATE TABLE facts (k text NOT NULL, seq int NOT NULL, val text NOT NULL);
CREATE TABLE declarations (bid int NOT NULL, resource text NOT NULL);
CREATE TABLE covers (seq int NOT NULL, bid int NOT NULL, used bool NOT NULL);

CREATE VIEW current_values AS
SELECT DISTINCT ON (k) k, val FROM facts ORDER BY k, seq DESC;
CREATE INDEX current_by_key ON current_values (k);

-- A result read is just another witness. Missing differs from any expected value here.
CREATE VIEW bad_blocks AS
WITH MUTUALLY RECURSIVE
    bad (bid int) AS (
        SELECT w.bid
        FROM witnesses w LEFT JOIN current_values v ON w.k = v.k
        WHERE w.expected IS DISTINCT FROM v.val
        UNION
        SELECT e.parent FROM edges e JOIN bad b ON e.child = b.bid
    )
SELECT bid FROM bad;
CREATE INDEX bad_by_id ON bad_blocks (bid);

-- Drop the changing evaluation sequence before recursive descent.
CREATE VIEW roots AS
SELECT bid, used FROM covers WHERE seq = (SELECT max(seq) FROM covers);

CREATE VIEW members AS
WITH MUTUALLY RECURSIVE
    reachable (bid int, used bool) AS (
        SELECT bid, used FROM roots
        UNION
        SELECT e.child, r.used FROM reachable r JOIN edges e ON e.parent = r.bid
    )
SELECT bid, used FROM reachable;
CREATE INDEX members_by_id ON members (bid);

-- Used and retained candidate blocks can both be inspected for replay.
CREATE VIEW reusable_at AS
SELECT DISTINCT ON (b.lo, b.incoming) b.lo, b.incoming, b.hi, b.outgoing, b.stopped, b.bid
FROM blocks b JOIN members m ON m.bid = b.bid
WHERE NOT EXISTS (SELECT FROM bad_blocks x WHERE x.bid = b.bid)
ORDER BY b.lo, b.incoming, b.hi DESC, b.bid;
CREATE INDEX by_boundary ON reusable_at (lo, incoming);

-- The longest contiguous clean prefix from a fixed seed.
-- A gap requests Python at i. A stop returns the boundary state to the caller.
CREATE VIEW resume AS
WITH MUTUALLY RECURSIVE
    cursor_at (i int, state_id text, done bool) AS (
        SELECT 0, 's0'::text, false
        UNION
        SELECT b.hi, b.outgoing, b.stopped
        FROM cursor_at c JOIN reusable_at b ON b.lo = c.i AND b.incoming = c.state_id
        WHERE NOT c.done
    )
SELECT i, state_id, done FROM cursor_at c
WHERE done OR NOT EXISTS (
    SELECT FROM reusable_at b WHERE b.lo = c.i AND b.incoming = c.state_id
);
CREATE DEFAULT INDEX ON resume;

-- These are proposed declarations. Admission requires a separate current decision.
CREATE VIEW used_declarations AS
SELECT d.resource FROM members m JOIN declarations d ON m.bid = d.bid WHERE m.used;
CREATE INDEX by_resource ON used_declarations (resource);
CREATE VIEW invalid_used AS
SELECT r.bid FROM roots r JOIN bad_blocks b ON b.bid = r.bid WHERE r.used;
CREATE INDEX invalid_by_root ON invalid_used (bid);

INSERT INTO blocks VALUES
    (1, 0, 1, 's0', 's1', false), (2, 1, 2, 's1', 's2', false),
    (3, 2, 3, 's2', 's3', false), (4, 3, 4, 's3', 's4', true),
    (5, 0, 2, 's0', 's2', false), (6, 2, 4, 's2', 's4', true),
    (7, 0, 4, 's0', 's4', true);
INSERT INTO edges VALUES (7,5), (7,6), (5,1), (5,2), (6,3), (6,4);
INSERT INTO witnesses VALUES (2, 'rule', 'a'), (3, 'result:hold', 'op1:ok');
INSERT INTO declarations VALUES (3, 'hold');
INSERT INTO facts VALUES ('rule', 1, 'a'), ('result:hold', 1, 'op1:ok');
INSERT INTO covers VALUES (1, 7, true);

-- Expect (4,s4,true) and hold, without opening any leaf in Python.
SELECT * FROM resume;
SELECT * FROM used_declarations;

-- Expect (1,s1,false). If Python returns s2, block 6 is still available.
INSERT INTO facts VALUES ('rule', 2, 'b');
SELECT * FROM resume;
SELECT hi, outgoing, stopped FROM reusable_at WHERE lo = 2 AND incoming = 's2';
SELECT hi FROM reusable_at WHERE lo = 2 AND incoming = 'different';

-- The replacement waits at 1. Only the prefix is used. Both queries are empty.
INSERT INTO covers VALUES (2, 1, true), (2, 2, false), (2, 6, false);
SELECT * FROM used_declarations;
SELECT * FROM invalid_used;

-- An old receipt no longer matches. Block 6 becomes unusable, still no wakeup.
INSERT INTO facts VALUES ('result:hold', 2, 'op2:ok');
SELECT hi FROM reusable_at WHERE lo = 2 AND incoming = 's2';
SELECT * FROM invalid_used;

-- Equal continuation after replacing leaf 2. The old receipt forces execution at 2.
INSERT INTO blocks VALUES (8, 1, 2, 's1', 's2', false), (9, 0, 2, 's0', 's2', false);
INSERT INTO edges VALUES (9,1), (9,8);
INSERT INTO witnesses VALUES (8, 'rule', 'b');
INSERT INTO covers VALUES (3, 9, true), (3, 6, false);
SELECT * FROM resume;
EXPLAIN SELECT hi, outgoing, stopped FROM reusable_at WHERE lo = 2 AND incoming = 's2';

-- The unfinished frame at position 2 awaits two requests. The earlier 'hold'
-- declaration belongs to a candidate and must never enter this demand.
-- Covers and waits share a sequence. A real evaluation also checks driver,
-- open reads, ownership, operation conflicts, in-flight attempts and budget.
CREATE TABLE waits (seq int NOT NULL, request_key text NOT NULL);
CREATE VIEW current_waits AS
SELECT w.request_key FROM waits w
WHERE w.seq = (SELECT max(seq) FROM covers);
CREATE VIEW await_demand AS
SELECT w.request_key FROM current_waits w
WHERE NOT EXISTS (SELECT FROM invalid_used)
  AND NOT EXISTS (SELECT FROM current_values v WHERE v.k = w.request_key);
CREATE INDEX by_request ON await_demand (request_key);
-- All waits in this fixture are for effects. A changed premise is a separate
-- reason to run, even if some results have not arrived.
CREATE VIEW ready_to_resume AS
SELECT 'ready'::text AS reason
WHERE EXISTS (SELECT FROM current_waits)
  AND NOT EXISTS (SELECT FROM invalid_used)
  AND NOT EXISTS (SELECT FROM await_demand);
CREATE DEFAULT INDEX ON ready_to_resume;

INSERT INTO waits VALUES (3, 'result:hotel'), (3, 'result:flight');
SELECT * FROM await_demand ORDER BY request_key;
-- Flight confirms first. Only hotel remains pending. No resume yet.
INSERT INTO facts VALUES ('result:flight', 1, 'op3:ok');
SELECT * FROM await_demand;
SELECT * FROM ready_to_resume;
-- Stale evidence blocks hotel. Repair restores only hotel.
INSERT INTO facts VALUES ('rule', 3, 'c');
SELECT * FROM await_demand;
SELECT * FROM ready_to_resume;
INSERT INTO facts VALUES ('rule', 4, 'b');
SELECT * FROM await_demand;
-- The final confirmation retracts demand and makes the evaluation ready.
INSERT INTO facts VALUES ('result:hotel', 1, 'op4:ok');
SELECT * FROM await_demand;
SELECT * FROM ready_to_resume;
SELECT val FROM current_values WHERE k = 'result:hotel';
SELECT val FROM current_values WHERE k = 'result:flight';
