-- A single writer runs maintenance between complete work items. Each
-- selection is safe to repeat after process loss. Deleting publication
-- references first protects the empty heads that prevent resurrection.
CREATE VIEW retire_acceptances AS
SELECT owner, seq FROM acceptances
EXCEPT
SELECT owner, seq FROM accepted_heads
EXCEPT
SELECT owner, seq FROM published_heads;

CREATE INDEX retire_acceptances_idx ON retire_acceptances (owner, seq);

CREATE VIEW retire_attempts AS
SELECT owner, seq FROM attempts
EXCEPT
SELECT owner, seq FROM latest
EXCEPT
SELECT owner, seq FROM acceptances;

CREATE INDEX retire_attempts_idx ON retire_attempts (owner, seq);

-- Remaining attempts cover latest, accepted and last returned proofs.
-- A freshly recorded helper may also answer a demanded call before any
-- parent binds it. Protect that answer and its complete subtree too.
CREATE VIEW retained AS
WITH MUTUALLY RECURSIVE
    live (eid text) AS (
        SELECT eid FROM attempts

        UNION

        SELECT eid FROM candidates

        UNION

        SELECT a.replacement
        FROM demanded d
        JOIN next_action a USING (eid)
        WHERE a.replacement IS NOT NULL

        UNION

        SELECT c.child
        FROM children c
        JOIN live l ON c.eid = l.eid
    )
SELECT * FROM live;

CREATE INDEX retained_idx ON retained (eid);

-- Remove parents before children. The marker survives an interruption
-- between deleting outgoing edges and deleting the immutable object.
CREATE VIEW retire_nodes AS
SELECT eid FROM evaluations
EXCEPT
SELECT eid FROM retained
EXCEPT
SELECT child FROM children
EXCEPT
SELECT eid FROM pruning;

CREATE INDEX retire_nodes_idx ON retire_nodes (eid);

CREATE VIEW pruning_nodes AS
SELECT * FROM pruning;

CREATE INDEX pruning_idx ON pruning_nodes (eid);

-- Never remove a generation head. Even an expired answer supplies the
-- high-water mark that prevents a late reply from satisfying a new call.
CREATE VIEW retire_answers AS
SELECT answer_id FROM answers
EXCEPT
SELECT answer_id FROM answer_heads;

CREATE INDEX retire_answers_idx ON retire_answers (answer_id);

-- Commit identities and open attempts are permanent roots. Maintain
-- needs both its latest sequence and the most recent successful state.
-- A pending receipt or active business or provider charge also pins it.
CREATE VIEW retire_operations AS
SELECT operation FROM operations WHERE kind = 'maintain'
EXCEPT
SELECT operation FROM operation_heads
EXCEPT
SELECT operation FROM confirmed
EXCEPT
SELECT operation FROM unresolved
EXCEPT
SELECT operation FROM receipt_reads
EXCEPT
SELECT p.job FROM provider_attempts p JOIN active_charges c ON p.attempt = c.charge;

CREATE INDEX retire_operations_idx ON retire_operations (operation);

-- Drop the request before its outcome. Reversing this order would expose
-- a terminal operation as unresolved and could authorize a new attempt.
CREATE VIEW retire_outcomes AS
SELECT operation FROM outcomes
EXCEPT
SELECT operation FROM operations;

CREATE INDEX retire_outcomes_idx ON retire_outcomes (operation);

-- Keep interrupted observation attempts for the open generation. The
-- answer head advances that boundary even when the original reader leaves.
-- Completed writes only need attempt details through their charge windows.
CREATE VIEW retire_reservations AS
SELECT r.attempt
FROM reservations r
LEFT JOIN active_charges c ON c.charge = r.attempt
WHERE c.charge IS NULL
  AND (
      EXISTS (SELECT 1 FROM outcomes o WHERE o.operation = r.job)
      OR EXISTS (
          SELECT 1 FROM answer_heads h
          WHERE h.fingerprint = split_part(r.job, ':', 1)
            AND h.generation >= nullif(split_part(r.job, ':', 2), '')::bigint
      )
      OR (
          split_part(r.job, ':', 2) = ''
          AND NOT EXISTS (SELECT 1 FROM operations o WHERE o.operation = r.job)
      )
  );

CREATE INDEX retire_reservations_idx ON retire_reservations (attempt);

CREATE VIEW retire_settlements AS
SELECT attempt FROM settlements
EXCEPT
SELECT attempt FROM provider_attempts;

CREATE INDEX retire_settlements_idx ON retire_settlements (attempt);

-- Point deletion uses immutable non-null IDs. Runtime reads always use
-- the indexed views above. These arrangements serve the delete predicates.
CREATE INDEX del_acceptances ON acceptances (owner, seq);
CREATE INDEX del_attempts ON attempts (owner, seq);
CREATE INDEX del_nodes ON evaluations (eid);
CREATE INDEX del_spans ON spans (eid);
CREATE INDEX del_children ON children (eid);
CREATE INDEX del_witnesses ON witnesses (eid);
CREATE INDEX del_observations ON observation_reads (eid);
CREATE INDEX del_receipts ON receipt_reads (eid);
CREATE INDEX del_declarations ON declarations (eid);
CREATE INDEX del_proposals ON proposals (eid);
CREATE INDEX del_timers ON timers (eid);
CREATE INDEX del_pruning ON pruning (eid);
CREATE INDEX del_answers ON answers (answer_id);
CREATE INDEX del_operations ON operations (operation);
CREATE INDEX del_outcomes ON outcomes (operation);
CREATE INDEX del_reservations ON reservations (attempt);
CREATE INDEX del_settlements ON settlements (attempt);
