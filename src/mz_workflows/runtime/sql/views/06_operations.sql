-- Views for operators and maintenance: orphaned and stuck effects, notices,
-- open calls, the approval queue, superseded and retired runs, and each
-- case's outcome and result.

-- Effects past the gate that no live case declares or holds anymore. An effect
-- that compensates another, that is committed, or that maintenance retired,
-- is never an orphan. An orphan whose action declares an undo leaves once its
-- undo confirms.
CREATE VIEW orphans AS
SELECT s.*
FROM effect_state s
WHERE s.state IN ('admitted', 'attempting', 'confirmed') AND s.compensates IS NULL AND s.retired IS NOT TRUE
  AND NOT EXISTS (SELECT FROM committed m WHERE m.effect_id = s.effect_id)
  AND NOT EXISTS (SELECT FROM owned o WHERE o.kind = 'effect' AND o.ref = s.effect_id);

-- Committed effects a live run declares again with other args than the ones
-- sent: the args it declares, or the args it asked for when it declares an
-- effect already recorded for its obligation. Nothing is sent for them: a
-- commit is once per obligation. Usually
-- the author meant a new case, which a cases view whose rows leave gives.
-- Args that differ only in the action's detail fields are the same effect, and
-- no notice.
CREATE VIEW notices AS
WITH asked AS (
    SELECT i.workflow, i.case_id, i.ref, coalesce(i.val -> 'asked', i.val -> 'args') AS args
    FROM live_intents i
    WHERE i.kind = 'effect' AND i.val ->> 'mode' = 'commit' AND i.val ->> 'compensates' IS NULL
)
SELECT DISTINCT i.workflow, i.case_id, s.action, s.key, s.effect_id, s.args AS sent, i.args AS declared
FROM asked i
JOIN effect_state s ON s.effect_id = i.ref
WHERE s.state NOT IN ('released', 'compensated') AND s.args <> i.args
  AND (EXISTS (SELECT FROM jsonb_each(s.args) a
               WHERE NOT EXISTS (SELECT FROM detail_fields f WHERE f.action = s.action AND f.field = a.key)
                 AND (i.args -> a.key) IS DISTINCT FROM a.value)
       OR EXISTS (SELECT FROM jsonb_each(i.args) b
                  WHERE NOT EXISTS (SELECT FROM detail_fields f WHERE f.action = s.action AND f.field = b.key)
                    AND (s.args -> b.key) IS NULL));

-- Compensating effects that ended failed or unknown. The effect each one
-- compensates stays confirmed and keeps its key, and nothing retries it.
CREATE VIEW stuck_compensations AS
SELECT effect_id, workflow, action, key, compensates, state, error, at
FROM effect_state
WHERE compensates IS NOT NULL AND state IN ('failed', 'unknown');

-- The runtime sweep's work: effects whose latest outbox row has been
-- admitted or attempting for five minutes, with what the sweep needs to adopt
-- them. An `unknown` effect is never here: only an operator's decision moves it.
CREATE VIEW resumable_effects AS
SELECT effect_id, workflow, action, key, args, compensates, state, owner, at
FROM effect_state
WHERE state IN ('admitted', 'attempting')
  AND mz_now() >= at::timestamptz + INTERVAL '5 minutes';

-- Indexed so the sweep, which reads it every minute, reads an index instead of
-- building a dataflow.
CREATE INDEX resumable_effects_effect_id ON resumable_effects (effect_id);

-- The operators' view of effects that need a look: those the sweep resumes,
-- and every `unknown` effect, decided or not, with the decision and who made
-- it. `case_id` is a case that declared the effect (others may own it too),
-- `issue` its issue, and `error` the last error recorded for it.
CREATE VIEW stuck_effects AS
SELECT s.effect_id, s.workflow, x.case_id, s.action, s.key, s.args, s.compensates, s.state, s.owner,
       coalesce(x.issue, 0) AS issue, s.error, d.choice AS decision, d.decided_by, s.at
FROM effect_state s
LEFT JOIN (SELECT DISTINCT ON (i.ref) i.ref, r.case_id, (i.val ->> 'issue')::int AS issue
           FROM intents i JOIN runs r USING (run_id)
           WHERE i.kind = 'effect'
           ORDER BY i.ref, r.case_id) x ON x.ref = s.effect_id
LEFT JOIN (SELECT DISTINCT ON (effect_id) * FROM decisions ORDER BY effect_id, at, choice) d
       ON d.effect_id = s.effect_id
WHERE s.state = 'unknown'
   OR (s.state IN ('admitted', 'attempting') AND mz_now() >= s.at::timestamptz + INTERVAL '5 minutes');

-- Observable requests a live run awaits that have no result, or whose
-- result has expired. `awaited_results` is the `result:` keys live runs await:
-- read directly, or raced by a timeout that has not resolved.
CREATE VIEW open_calls AS
WITH awaited_results AS (
    SELECT DISTINCT key
    FROM live_intents
    WHERE kind = 'read' AND key LIKE 'result:%'
    UNION
    SELECT DISTINCT i.ref
    FROM live_intents i
    WHERE i.kind = 'read' AND i.key LIKE 'race:%' AND i.ref LIKE 'result:%'
      AND NOT EXISTS (SELECT FROM current c WHERE c.key = i.key)
)
SELECT DISTINCT c.workflow, c.fingerprint, c.kind, c.request::text AS request, c.code_version
FROM requests c
WHERE c.kind = 'observe'
  AND NOT EXISTS (SELECT FROM results r WHERE r.fingerprint = c.fingerprint)
  AND EXISTS (SELECT FROM awaited_results a WHERE a.key = 'result:' || c.fingerprint)
UNION
SELECT DISTINCT c.workflow, c.fingerprint, c.kind, c.request::text, c.code_version
FROM requests c
JOIN latest_results r USING (fingerprint)
WHERE c.kind = 'observe'
  AND r.expires_at IS NOT NULL
  AND mz_now() >= r.expires_at
  AND EXISTS (SELECT FROM awaited_results a WHERE a.key = 'result:' || c.fingerprint);

-- Requests to a person that are still asked, answered or not: a live read of
-- a run that is not rolled back, of a settled case, names the request, directly
-- or through a timeout race that has not timed out. An answer is accepted only
-- for one of these (`Client.respond`): a request whose material changed, whose
-- case moved on or ended, or that timed out is no longer asked. `answered`
-- says whether an answer is already read. `scope` is the step or iteration
-- that asks it, NULL for the body itself.
CREATE VIEW asked_approvals AS
SELECT DISTINCT i.workflow, i.case_id, q.request ->> 'scope' AS scope,
       q.request ->> 'name' AS name,
       q.request ->> 'queue' AS queue,
       q.fingerprint,
       q.request -> 'show' AS show,
       q.request -> 'material' AS material,
       EXISTS (SELECT FROM current c WHERE c.key = i.awaited) AS answered
FROM (SELECT DISTINCT ON (fingerprint) * FROM requests WHERE kind = 'person'
      ORDER BY fingerprint, at DESC) q
JOIN (SELECT run_id, workflow, case_id, key, key AS awaited
      FROM live_intents WHERE kind = 'read' AND key LIKE 'result:%'
      UNION ALL
      SELECT run_id, workflow, case_id, key, ref
      FROM live_intents WHERE kind = 'read' AND key LIKE 'race:%') i
  ON i.awaited = 'result:' || q.fingerprint AND i.workflow = q.workflow AND i.case_id = q.request ->> 'case'
WHERE NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = i.run_id)
  AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = i.workflow AND u.case_id = i.case_id)
  AND NOT EXISTS (SELECT FROM current c WHERE c.key = i.key AND i.key LIKE 'race:%'
                    AND c.val = '{"timed_out": true}'::jsonb);

-- The reviewers' queue: the requests still asked that have no answer. A
-- request leaves it the moment its run is rolled back or its case becomes
-- unsettled, not when the re-run lands.
CREATE VIEW approvals AS
SELECT workflow, case_id, scope, name, queue, fingerprint, show, material
FROM asked_approvals
WHERE NOT answered;

-- Superseded runs, which maintenance.sql deletes. It keeps the latest run per
-- case, the latest done run, whose output is the case's outcome, and the base
-- run (`base_runs`), which `declarations` reads. It keeps a run newer than the
-- base run that declares an effect or child, or reads a step or iteration's
-- seal or a loop's checkpoint, that no newer run does: `declarations` holds it. It keeps a run that sealed a step or iteration:
-- what the scope declared, and the seals it read, are that run's intents.
CREATE VIEW stale_runs AS
SELECT r.run_id
FROM runs r
WHERE EXISTS (SELECT FROM runs n
              WHERE n.workflow = r.workflow AND n.case_id = r.case_id
                AND n.version > r.version)
  AND (r.status <> 'done' OR EXISTS (
          SELECT FROM runs n
          WHERE n.workflow = r.workflow AND n.case_id = r.case_id
            AND n.version > r.version AND n.status = 'done'))
  AND (EXISTS (SELECT FROM runs n
               WHERE n.workflow = r.workflow AND n.case_id = r.case_id
                 AND n.version > r.version
                 AND (n.status = 'done' OR n.run_id IN (SELECT run_id FROM accepted WHERE scope = '')))
       OR (NOT EXISTS (
              SELECT FROM intents i
              WHERE i.run_id = r.run_id
                AND (i.kind IN ('effect', 'child')
                     OR (i.kind = 'read' AND (i.key LIKE 'sealed:%' OR i.key LIKE 'checkpoint:%')))
                AND NOT EXISTS (SELECT FROM runs n
                                JOIN intents j ON j.run_id = n.run_id
                                WHERE n.workflow = r.workflow AND n.case_id = r.case_id
                                  AND n.version > r.version AND j.kind = i.kind AND j.key = i.key))
           AND NOT EXISTS (SELECT FROM base_runs b WHERE b.run_id = r.run_id)))
  AND NOT EXISTS (SELECT FROM seal_state s
                  WHERE s.run_id = r.run_id AND s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%');

CREATE DEFAULT INDEX ON stale_runs;

-- Latest runs of finished cases with nothing left to admit: every effect they
-- declare has its key claimed, stays as an ended case's, or was compensated.
CREATE VIEW retired_runs AS
SELECT l.run_id
FROM latest l
JOIN finished f USING (workflow, case_id)
WHERE NOT EXISTS (
    SELECT FROM intents e
    WHERE e.run_id = l.run_id AND e.kind = 'effect'
      AND NOT EXISTS (SELECT FROM claims k WHERE k.action = e.val ->> 'action' AND k.key = e.val ->> 'key')
      AND NOT EXISTS (SELECT FROM ended_effects x WHERE x.effect_id = e.ref)
      AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = e.ref AND s.state = 'compensated'));

CREATE DEFAULT INDEX ON retired_runs;

-- How each case ended: the output of the run that ended it with `ctx.end`,
-- which its case seal holds, or the error of its latest failed run while it
-- has not ended.
CREATE VIEW case_results AS
SELECT workflow, case_id, 'done' AS status, output, NULL::text AS error
FROM finished
UNION ALL
SELECT workflow, case_id, 'failed', NULL::jsonb, error
FROM (SELECT DISTINCT ON (workflow, case_id) * FROM latest WHERE status = 'failed'
      ORDER BY workflow, case_id, at DESC) x
WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = x.workflow AND f.case_id = x.case_id);

-- Each live case's current outcome: the output of its newest done run that
-- still holds, until a newer run is done. A case that ended keeps the output
-- it ended with.
CREATE VIEW case_outputs AS
SELECT DISTINCT ON (workflow, case_id) workflow, case_id, output, ended
FROM (SELECT workflow, case_id, output, true AS ended, 1 AS rank FROM finished
      UNION ALL
      SELECT d.workflow, d.case_id, d.output, false, 2
      FROM latest_done d
      JOIN cases c ON c.workflow = d.workflow AND c.case_id = d.case_id
      WHERE NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = d.run_id)) x
ORDER BY workflow, case_id, rank;

-- The peeks of each live case's latest run (`Rows.peek`): what the run used
-- and does not react to, with the scope it peeked in, the value it saw and the
-- value now, and whether it changed since. A peeked row takes effect on
-- whatever change next runs the case, so a changed peek is a decision that
-- lags. `since_run` is the run that first saw the value: a run that continues
-- another holds its peeks, and records the run it held them from in `ref`.
-- `now` is SQL NULL when the row is absent.
CREATE VIEW peeked AS
SELECT l.workflow, l.case_id, l.run_id, i.key, i.scope, i.val AS seen, w.val AS now,
       i.val IS DISTINCT FROM w.val AS changed, COALESCE(i.ref, l.run_id) AS since_run
FROM latest l
JOIN intents i ON i.run_id = l.run_id AND i.kind = 'peek'
LEFT JOIN world_rows w ON w.key = i.key;

-- The current deployed set: the newest row of `deployed_sets`.
CREATE VIEW deployed_set AS
SELECT hashes, at FROM deployed_sets ORDER BY at DESC, hashes::text DESC LIMIT 1;

-- The manifests of the current deployed set.
CREATE VIEW deployed AS
SELECT DISTINCT ON (m.hash) m.hash, m.code_version, m.manifest, m.at
FROM deployed_manifests m
JOIN deployed_set s ON s.hashes ? m.hash
ORDER BY m.hash, m.at;

-- Deployed sets maintenance may delete: every set but the current one.
CREATE VIEW stale_deployed_sets AS
SELECT d.hashes, d.at
FROM deployed_sets d
WHERE EXISTS (SELECT FROM deployed_set s WHERE s.at > d.at OR (s.at = d.at AND s.hashes::text > d.hashes::text));

-- Manifests maintenance may delete: in no current set, with a code version no
-- kept run or request names.
CREATE VIEW stale_deployed_manifests AS
SELECT m.hash, m.code_version, m.at
FROM deployed_manifests m
WHERE NOT EXISTS (SELECT FROM deployed d WHERE d.hash = m.hash)
  AND NOT EXISTS (SELECT FROM runs r WHERE r.code_version = m.code_version)
  AND NOT EXISTS (SELECT FROM requests c WHERE c.code_version = m.code_version);

-- What stops a code version being retired: the rollouts that name it live or
-- canary, the unsealed cases assigned to it, and the effects in flight and open
-- calls that recorded it.
CREATE VIEW version_uses AS
SELECT r.live AS code_version, 'rollout' AS what, r.workflow AS ref FROM rollouts r
UNION ALL
SELECT r.canary, 'rollout', r.workflow FROM rollouts r WHERE r.canary IS NOT NULL
UNION ALL
SELECT a.version, 'case', a.workflow || '/' || a.case_id
FROM assigned_version a
WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = a.workflow AND f.case_id = a.case_id)
UNION ALL
SELECT o.code_version, 'effect', s.effect_id
FROM effect_state s
JOIN outbox o ON o.effect_id = s.effect_id AND o.code_version IS NOT NULL
WHERE s.state IN ('admitted', 'attempting')
UNION ALL
SELECT c.code_version, 'call', c.fingerprint FROM open_calls c;

-- The owners whose object roots maintenance keeps: every run and archived run,
-- every run a seal or archived seal names (a seal serves its run's scope
-- outputs after the run itself is deleted), and every request.
CREATE VIEW kept_object_owners AS
SELECT run_id AS owner FROM runs
UNION SELECT run_id FROM archive_runs
UNION SELECT run_id FROM seals WHERE run_id IS NOT NULL
UNION SELECT run_id FROM archive_seals WHERE run_id IS NOT NULL
UNION SELECT fingerprint FROM requests;

-- Objects maintenance may delete: those no root of a kept owner reaches
-- through `object_edges`.
CREATE VIEW stale_objects AS
WITH MUTUALLY RECURSIVE
    reach (oid text) AS (
        SELECT r.oid FROM object_roots r JOIN kept_object_owners k ON k.owner = r.owner
        UNION
        SELECT e.child FROM object_edges e JOIN reach p ON p.oid = e.parent
    )
SELECT DISTINCT o.oid
FROM objects o
WHERE NOT EXISTS (SELECT FROM reach r WHERE r.oid = o.oid);
