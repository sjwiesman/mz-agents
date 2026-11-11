-- mz-agents engine: maintenance deletes. Run on a timer, at any moment. Each
-- deletes rows no view can see (by the insert-only write discipline), or rows
-- past their retention period.

-- Superseded runs. Intents first: stale_runs is computed from runs.
DELETE FROM intents WHERE run_id IN (SELECT run_id FROM stale_runs);
DELETE FROM runs    WHERE run_id IN (SELECT run_id FROM stale_runs);

-- Results replaced by a newer result for the same call.
DELETE FROM results WHERE (fingerprint, at) IN (
    SELECT r.fingerprint, r.at
    FROM results r
    WHERE EXISTS (SELECT FROM results n WHERE n.fingerprint = r.fingerprint AND n.at > r.at));

-- Reads of finished cases' latest runs, and their children once case-sealed,
-- after every effect they declare has its key claimed. Effect intents stay:
-- `orphans` tells an effect the case still declares from one nothing declares
-- by them. A child not yet case-sealed is owned by the finished case, and runs
-- to its end. Reads of `sealed:` and `checkpoint:` keys stay: they are what
-- reaches the steps and iterations whose effects the case owns.
DELETE FROM intents
WHERE run_id IN (SELECT run_id FROM retired_runs)
  AND ((kind = 'read' AND key NOT LIKE 'sealed:%' AND key NOT LIKE 'checkpoint:%')
       OR (kind = 'child' AND (val ->> 'workflow', val ->> 'case_id') IN (SELECT workflow, case_id FROM finished)));

-- Retention: the requests and results, logs and event facts of cases finished over 7 days ago. Logs
-- of superseded runs are kept until then: they are the audit trail.
DELETE FROM requests WHERE fingerprint IN (
    SELECT c.fingerprint
    FROM requests c
    JOIN finished f ON f.workflow = c.workflow AND f.case_id = c.request ->> 'case'
    WHERE f.at < now() - INTERVAL '7 days');

-- Results of requests deleted above.
DELETE FROM results r
WHERE NOT EXISTS (SELECT FROM requests c WHERE c.fingerprint = r.fingerprint);

DELETE FROM logs WHERE (workflow, case_id) IN (
    SELECT workflow, case_id FROM finished WHERE at < now() - INTERVAL '7 days');

DELETE FROM facts WHERE kind = 'event' AND (workflow, case_id) IN (
    SELECT workflow, case_id FROM finished WHERE at < now() - INTERVAL '7 days');
