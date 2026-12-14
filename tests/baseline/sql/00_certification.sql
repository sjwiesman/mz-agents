-- Each speculative writer announces its complete set of conflicting keys
-- in a single insert. Ticket IDs are unique per invocation. The same ticket
-- may cover several keys, but each key appears only once within the ticket.
CREATE TABLE intents (
    ticket text NOT NULL,
    scope text NOT NULL,
    k text NOT NULL
);

-- Closing a ticket relinquishes permission to act. Both abort and completion
-- close it. Only the executor that inserted the intent may certify it.
CREATE TABLE closures (ticket text NOT NULL);

CREATE VIEW outstanding AS
SELECT i.*
FROM intents i
WHERE NOT EXISTS (
    SELECT 1 FROM closures c WHERE c.ticket = i.ticket
);

CREATE INDEX outstanding_by_key ON outstanding (scope, k);
CREATE INDEX outstanding_by_ticket ON outstanding (ticket);

-- A conflicting cohort can abort in full. Picking a minimum UUID from an
-- open cohort would allow late arrivals to displace a certified writer.
-- Grouping avoids a quadratic self-join on a contested resource.
CREATE VIEW contested AS
SELECT scope, k
FROM outstanding
GROUP BY scope, k
HAVING count(*) > 1;

CREATE INDEX contested_key ON contested (scope, k);

CREATE VIEW certified AS
SELECT DISTINCT ticket FROM outstanding
EXCEPT
SELECT o.ticket
FROM outstanding o
JOIN contested USING (scope, k);

CREATE INDEX certified_ticket ON certified (ticket);

-- Reclaim intent rows before deleting their closure. Reversing that order
-- could make a retired ticket visible to conflict detection again.
CREATE VIEW retire_intents AS
SELECT DISTINCT i.ticket FROM intents i JOIN closures c USING (ticket);

CREATE VIEW retire_closures AS
SELECT ticket FROM closures
EXCEPT
SELECT ticket FROM intents;

CREATE DEFAULT INDEX ON retire_intents;
CREATE DEFAULT INDEX ON retire_closures;
CREATE INDEX del_intents ON intents (ticket);
CREATE INDEX del_closures ON closures (ticket);

-- A sweep publishes its end cut after the last deletion. An older
-- speculative reader might reference a retired proof and must retry.
-- A new reader after the cut sees every deletion in the batch.
CREATE TABLE sweep_cuts (stamp bigint NOT NULL);

CREATE VIEW last_sweep AS
SELECT max(stamp) AS stamp FROM sweep_cuts;

CREATE DEFAULT INDEX ON last_sweep;

CREATE VIEW retire_sweep_cuts AS
SELECT stamp FROM sweep_cuts
EXCEPT
SELECT stamp FROM last_sweep;

CREATE DEFAULT INDEX ON retire_sweep_cuts;
CREATE INDEX del_sweep_cuts ON sweep_cuts (stamp);
