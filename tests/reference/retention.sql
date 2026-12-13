-- This experiment has no in-flight writers. Take snapshots at batch boundaries.
-- The accepted version remains pinned when an attempt suspends.
CREATE VIEW retained AS
WITH MUTUALLY RECURSIVE
    live (eid text) AS (
        SELECT eid FROM latest
        UNION
        SELECT eid FROM standing
        UNION
        SELECT c.child FROM live l JOIN children c USING (eid)
    )
SELECT * FROM live;
CREATE INDEX retained_by_id ON retained (eid);
CREATE VIEW retirement_candidates AS
SELECT e.eid FROM evaluations e LEFT JOIN retained r USING (eid)
WHERE r.eid IS NULL;
CREATE INDEX candidate_by_id ON retirement_candidates (eid);
