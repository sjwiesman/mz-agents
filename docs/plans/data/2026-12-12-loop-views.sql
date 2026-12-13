-- Run with psql -X -v ON_ERROR_STOP=1 in an empty scratch schema.
-- This fixture models one loop with four transitions. Each verified block
-- covers [lo, hi) and maps an exact incoming state to an outgoing state.
-- A stop at the end of a block ends the loop. Text represents typed values.
CREATE TABLE blocks (
    bid int NOT NULL,
    lo int NOT NULL,
    hi int NOT NULL,
    incoming text NOT NULL,
    outgoing text NOT NULL,
    stopped bool NOT NULL
);

-- An internal block depends on both of its halves. Leaves record the input
-- values and action receipts their transitions consumed.
CREATE TABLE edges (
    parent int NOT NULL,
    child int NOT NULL
);

CREATE TABLE witnesses (
    bid int NOT NULL,
    k text NOT NULL,
    expected text NOT NULL
);

CREATE TABLE facts (
    k text NOT NULL,
    seq int NOT NULL,
    val text NOT NULL
);

-- A reused block carries its declarations without invoking its leaves.
CREATE TABLE declarations (
    bid int NOT NULL,
    resource text NOT NULL
);

-- Each sequence describes a complete cover of the stored ranges. A used
-- range contributes to the current path. A passive range is a candidate
-- for reuse if the loop reaches it with the right incoming state.
CREATE TABLE covers (
    seq int NOT NULL,
    bid int NOT NULL,
    used bool NOT NULL
);

-- Fact versions advance independently for each input and receipt key.
CREATE VIEW current_values AS
SELECT DISTINCT ON (k) k, val
FROM facts
ORDER BY k, seq DESC;

CREATE INDEX current_by_key ON current_values (k);

-- Missing inputs differ from every expected value in this fixture. A bad
-- leaf prevents reuse of each enclosing range. Its siblings can stay valid.
CREATE VIEW bad_blocks AS
WITH MUTUALLY RECURSIVE
    bad (bid int) AS (
        SELECT w.bid
        FROM witnesses w
        LEFT JOIN current_values v ON w.k = v.k
        WHERE w.expected IS DISTINCT FROM v.val

        UNION

        SELECT e.parent
        FROM edges e
        JOIN bad b ON e.child = b.bid
    )
SELECT bid
FROM bad;

CREATE INDEX bad_by_id ON bad_blocks (bid);

-- Take all ranges from the same cover. The sequence selects the roots but
-- stays out of the recursive key.
CREATE VIEW roots AS
SELECT bid, used
FROM covers
WHERE seq = (SELECT max(seq) FROM covers);

-- Descendants inherit the root's role. Changing that role changes every
-- member row in its subtree, even when the blocks themselves are unchanged.
CREATE VIEW members AS
WITH MUTUALLY RECURSIVE
    reachable (bid int, used bool) AS (
        SELECT bid, used
        FROM roots

        UNION

        SELECT e.child, r.used
        FROM reachable r
        JOIN edges e ON e.parent = r.bid
    )
SELECT bid, used
FROM reachable;

CREATE INDEX members_by_id ON members (bid);

-- Find the longest clean range starting at the requested position with the
-- exact incoming state. Both active and passive ranges can answer a lookup.
-- bid breaks ties between equal-length ranges.
CREATE VIEW reusable_at AS
SELECT DISTINCT ON (b.lo, b.incoming)
    b.lo,
    b.incoming,
    b.hi,
    b.outgoing,
    b.stopped,
    b.bid
FROM blocks b
JOIN members m ON m.bid = b.bid
WHERE NOT EXISTS (
    SELECT
    FROM bad_blocks x
    WHERE x.bid = b.bid
)
ORDER BY b.lo, b.incoming, b.hi DESC, b.bid;

CREATE INDEX by_boundary ON reusable_at (lo, incoming);

-- Start at the seed and advance by whole ranges. Each jump uses the previous
-- range's outgoing state and advances to a strictly larger position. Only
-- the terminal boundary remains in the result. A gap calls for a transition
-- at i, while a stop returns state_id to the caller.
CREATE VIEW resume AS
WITH MUTUALLY RECURSIVE
    cursor_at (i int, state_id text, done bool) AS (
        SELECT 0, 's0'::text, false

        UNION

        SELECT b.hi, b.outgoing, b.stopped
        FROM cursor_at c
        JOIN reusable_at b ON b.lo = c.i AND b.incoming = c.state_id
        WHERE NOT c.done
    )
SELECT i, state_id, done
FROM cursor_at c
WHERE done
   OR NOT EXISTS (
       SELECT
       FROM reusable_at b
       WHERE b.lo = c.i AND b.incoming = c.state_id
   );

CREATE DEFAULT INDEX ON resume;

-- Only the used path contributes proposed declarations. A separate decision
-- determines whether those proposals can authorize external operations.
CREATE VIEW used_declarations AS
SELECT d.resource
FROM members m
JOIN declarations d ON m.bid = d.bid
WHERE m.used;

CREATE INDEX by_resource ON used_declarations (resource);

-- Invalidation propagates upwards, so testing the used roots suffices.
-- A stale candidate loses reuse eligibility without waking the active path.
CREATE VIEW invalid_used AS
SELECT r.bid
FROM roots r
JOIN bad_blocks b ON b.bid = r.bid
WHERE r.used;

CREATE INDEX invalid_by_root ON invalid_used (bid);

-- Leaves 1 through 4 form two halves, 5 and 6. Root 7 covers the loop.
-- Leaf 2 reads the rule. Leaf 3 declares the hold and reads its receipt.
INSERT INTO blocks VALUES
    (1, 0, 1, 's0', 's1', false),
    (2, 1, 2, 's1', 's2', false),
    (3, 2, 3, 's2', 's3', false),
    (4, 3, 4, 's3', 's4', true),
    (5, 0, 2, 's0', 's2', false),
    (6, 2, 4, 's2', 's4', true),
    (7, 0, 4, 's0', 's4', true);

INSERT INTO edges VALUES
    (7, 5), (7, 6),
    (5, 1), (5, 2),
    (6, 3), (6, 4);

INSERT INTO witnesses VALUES
    (2, 'rule', 'a'),
    (3, 'result:hold', 'op1:ok');

INSERT INTO declarations VALUES (3, 'hold');

INSERT INTO facts VALUES
    ('rule', 1, 'a'),
    ('result:hold', 1, 'op1:ok');

INSERT INTO covers VALUES (1, 7, true);

-- One jump to (4, s4, true) retains the hold without running any leaf.
SELECT * FROM resume;
SELECT * FROM used_declarations;

-- Changing the rule leaves a gap at (1, s1, false). A transition that
-- returns s2 can reuse block 6. A different continuation misses that lookup.
INSERT INTO facts VALUES ('rule', 2, 'b');

SELECT * FROM resume;

SELECT hi, outgoing, stopped
FROM reusable_at
WHERE lo = 2 AND incoming = 's2';

SELECT hi
FROM reusable_at
WHERE lo = 2 AND incoming = 'different';

-- A wait at position 1 leaves only block 1 in use. Both queries are empty.
INSERT INTO covers VALUES
    (2, 1, true),
    (2, 2, false),
    (2, 6, false);

SELECT * FROM used_declarations;
SELECT * FROM invalid_used;

-- A different receipt invalidates block 6. It is passive, so the used
-- prefix remains valid even though the boundary lookup now misses.
INSERT INTO facts VALUES ('result:hold', 2, 'op2:ok');

SELECT hi
FROM reusable_at
WHERE lo = 2 AND incoming = 's2';

SELECT * FROM invalid_used;

-- Leaf 8 reads the current rule and returns s2. Block 9 carries the repaired
-- prefix. The stale receipt still forces execution at position 2.
INSERT INTO blocks VALUES
    (8, 1, 2, 's1', 's2', false),
    (9, 0, 2, 's0', 's2', false);

INSERT INTO edges VALUES (9, 1), (9, 8);
INSERT INTO witnesses VALUES (8, 'rule', 'b');
INSERT INTO covers VALUES (3, 9, true), (3, 6, false);

SELECT * FROM resume;

EXPLAIN
SELECT hi, outgoing, stopped
FROM reusable_at
WHERE lo = 2 AND incoming = 's2';

-- The unfinished transition at position 2 awaits two bookings. Waits and
-- covers share a sequence. The hold in the passive suffix has no wait here.
CREATE TABLE waits (
    seq int NOT NULL,
    request_key text NOT NULL
);

CREATE VIEW current_waits AS
SELECT w.request_key
FROM waits w
WHERE w.seq = (SELECT max(seq) FROM covers);

-- Only missing receipts on a valid prefix generate demand. This fixture
-- isolates wait selection from ownership, provider admission and budgets.
CREATE VIEW await_demand AS
SELECT w.request_key
FROM current_waits w
WHERE NOT EXISTS (SELECT FROM invalid_used)
  AND NOT EXISTS (
      SELECT
      FROM current_values v
      WHERE v.k = w.request_key
  );

CREATE INDEX by_request ON await_demand (request_key);

-- An empty demand set can mean that the prefix is invalid or that every
-- receipt is present. Resume only in the second case, with an actual wait.
CREATE VIEW ready_to_resume AS
SELECT 'ready'::text AS reason
WHERE EXISTS (SELECT FROM current_waits)
  AND NOT EXISTS (SELECT FROM invalid_used)
  AND NOT EXISTS (SELECT FROM await_demand);

CREATE DEFAULT INDEX ON ready_to_resume;

INSERT INTO waits VALUES
    (3, 'result:hotel'),
    (3, 'result:flight');

SELECT * FROM await_demand ORDER BY request_key;

-- Flight confirms first. Only hotel remains pending and the wait stays open.
INSERT INTO facts VALUES ('result:flight', 1, 'op3:ok');

SELECT * FROM await_demand;
SELECT * FROM ready_to_resume;

-- Stale evidence blocks the hotel request and prevents resumption.
INSERT INTO facts VALUES ('rule', 3, 'c');

SELECT * FROM await_demand;
SELECT * FROM ready_to_resume;

-- Restoring the rule requests only the missing hotel receipt.
INSERT INTO facts VALUES ('rule', 4, 'b');

SELECT * FROM await_demand;

-- The final receipt retracts demand and makes the transition ready.
INSERT INTO facts VALUES ('result:hotel', 1, 'op4:ok');

SELECT * FROM await_demand;
SELECT * FROM ready_to_resume;

SELECT val FROM current_values WHERE k = 'result:hotel';
SELECT val FROM current_values WHERE k = 'result:flight';
