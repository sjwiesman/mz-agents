-- Closed-batch OCC reference. The test gives each of two producers one
-- immutable envelope per epoch, including empty envelopes. Within a producer
-- tx is unique per epoch. Expected NULL denotes an absent key.
CREATE TABLE proposals (
    epoch int,
    producer int,
    tx int,
    k text,
    expected text,
    replacement text,
    writes bool
);

CREATE TABLE seals (epoch int, producer int);

-- Producer lanes close in order from epoch 1. A seal and its rows are
-- inserted in one transaction. The frontier can only advance if both
-- producers have promised never to write in the earlier epochs again.
CREATE VIEW frontier AS
SELECT least(
    coalesce(max(epoch) FILTER (WHERE producer = 1), 0),
    coalesce(max(epoch) FILTER (WHERE producer = 2), 0)
) AS sealed
FROM seals;

CREATE DEFAULT INDEX ON frontier;

-- Resolve the tentative prefix as in McSherry's transaction dataflow.
-- An earlier rollback removes every write from that transaction. The
-- latest surviving predecessor of each read can then change. All edges
-- point toward smaller order keys, so the least unsettled key stabilizes.
CREATE VIEW decisions AS
WITH MUTUALLY RECURSIVE
    surviving (epoch int, producer int, tx int, k text, v text) AS (
        SELECT p.epoch, p.producer, p.tx, p.k, p.replacement
        FROM proposals p
        WHERE p.writes AND NOT EXISTS (
            SELECT 1 FROM rejected r
            WHERE (p.epoch, p.producer, p.tx) = (r.epoch, r.producer, r.tx)
        )
    ),
    observed (epoch int, producer int, tx int, k text, expected text, prior text) AS (
        SELECT DISTINCT ON (p.epoch, p.producer, p.tx, p.k)
            p.epoch, p.producer, p.tx, p.k, p.expected, s.v
        FROM proposals p
        LEFT JOIN surviving s
          ON p.k = s.k AND (s.epoch, s.producer, s.tx) < (p.epoch, p.producer, p.tx)
        ORDER BY p.epoch, p.producer, p.tx, p.k,
                 s.epoch DESC, s.producer DESC, s.tx DESC
    ),
    rejected (epoch int, producer int, tx int) AS (
        SELECT DISTINCT epoch, producer, tx
        FROM observed
        WHERE expected IS DISTINCT FROM prior
    )
SELECT DISTINCT p.epoch, p.producer, p.tx, r.tx IS NULL AS accepted
FROM proposals p
LEFT JOIN rejected r USING (epoch, producer, tx);

CREATE INDEX decision_idx ON decisions (epoch, producer, tx);

-- Only the closed prefix can ever grant an irreversible request.
CREATE VIEW finalized AS
SELECT d.*
FROM decisions d, frontier f
WHERE d.epoch <= f.sealed AND d.accepted;

CREATE INDEX finalized_idx ON finalized (epoch, producer, tx);
