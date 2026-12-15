-- These fixtures inspect reachability between completed insert batches.
-- There are no in-flight readers or writers in the measured snapshots.

-- The latest attempt pins the active path, including a suspended child.
-- The standing decision pins the proof behind the accepted result. Keeping
-- both roots protects the accepted suffix while a replacement waits.
CREATE VIEW retained AS
WITH MUTUALLY RECURSIVE
    live (eid text) AS (
        SELECT eid
        FROM latest

        UNION

        SELECT eid
        FROM standing

        UNION

        -- Reachability depends only on the evaluation ID. An evaluation
        -- shared by both roots contributes one row regardless of its role.
        SELECT c.child
        FROM live l
        JOIN children c USING (eid)
    )
SELECT *
FROM live;

CREATE INDEX retained_by_id ON retained (eid);

-- Measure exactly which evaluation IDs fall outside both closures. This
-- view reports candidates for the experiment and performs no deletion.
CREATE VIEW retirement_candidates AS
SELECT e.eid
FROM evaluations e
LEFT JOIN retained r USING (eid)
WHERE r.eid IS NULL;

CREATE INDEX candidate_by_id ON retirement_candidates (eid);
