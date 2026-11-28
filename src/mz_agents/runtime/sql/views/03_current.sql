-- What a run sees and whether it still holds: the world as keys, effect claims,
-- every key's current value, and the runs whose reads no longer match it
-- (rollback).

-- Every row of every user relation a workflow may read, as `row:` keys. The
-- generated arms read one column of one relation each, and a SQL NULL column is
-- present as JSON null. Nothing indexes it: the runtime reads a key here when no
-- live run reads it yet, so `current` does not hold it.
CREATE VIEW world_rows AS
/*@WORLD_ROWS@*/;

-- The world as keys for live reads: the `row:` keys of the user relation rows
-- some live run reads, directly or through a race, as `world_rows` has them,
-- and every live case's `input:` key. A row no live run reads has no key here,
-- so `current` grows with the live cases and not with the user relations. An
-- `input:` key is JSON null when the case was given no input, so an absent one
-- means the case does not exist yet.
CREATE VIEW world AS
WITH read_rows AS (
    SELECT DISTINCT m[1] AS relation, replace(replace(replace(m[2], '%2F', '/'), '%7C', '|'), '%25', '%') AS row_id
    FROM (SELECT regexp_match(k, '^row:([^/]*)/([^/]*)/') AS m
          FROM (SELECT key AS k FROM live_intents WHERE kind = 'read' AND key LIKE 'row:%'
                UNION ALL
                SELECT ref FROM live_intents WHERE kind = 'read' AND key LIKE 'race:%' AND ref LIKE 'row:%') r) p
    WHERE m IS NOT NULL
)/*@WORLD_ARMS@*/
          SELECT 'input:' || ESC(workflow) || '/' || ESC(case_id) AS key, coalesce(input, 'null'::jsonb) AS val
          FROM cases;

-- Effects of ended cases that stay: confirmed or failed, committed or declared
-- by a case that ended with `ctx.end`, and declared by no live case that has
-- not ended. They no longer claim their key, so business-key conflicts are
-- enforced among live cases only: the next case of the same row may act on
-- the same key again.
CREATE VIEW ended_now AS
SELECT s.effect_id, s.action, s.key
FROM effect_state s
WHERE s.state IN ('confirmed', 'failed') AND s.compensates IS NULL
  AND (EXISTS (SELECT FROM committed m WHERE m.effect_id = s.effect_id)
       OR EXISTS (SELECT FROM declarations d
                  JOIN finished f ON f.workflow = d.workflow AND f.case_id = d.case_id
                  WHERE d.kind = 'effect' AND d.ref = s.effect_id))
  AND NOT EXISTS (SELECT FROM owned o
                  WHERE o.kind = 'effect' AND o.ref = s.effect_id
                    AND NOT EXISTS (SELECT FROM finished f WHERE f.workflow = o.workflow AND f.case_id = o.case_id));

CREATE INDEX ended_now_action_key ON ended_now (action, key);

-- The ended effects an admission of their (action, key) passed, as its first
-- `attempting` row records them. A recorded effect stays ended whatever the
-- cases declare later, so it never holds its key again.
CREATE VIEW ended_recorded AS
SELECT DISTINCT jsonb_array_elements_text(ended) AS effect_id
FROM outbox
WHERE ended IS NOT NULL;

CREATE VIEW ended_effects AS
SELECT effect_id FROM ended_now
UNION
SELECT effect_id FROM ended_recorded;

-- Confirmed maintained effects no live case declares, of an action that
-- declares an update, that a live run replaces with other args under the same
-- key: the replacing effect (`effect_id`) runs the update action and takes the
-- key, and once it confirms the replaced one is compensated. An effect whose
-- undo is admitted or in flight is not updated: it is taken back once.
CREATE VIEW updates AS
SELECT DISTINCT i.ref AS effect_id, s.effect_id AS replaces, u.update
FROM live_intents i
JOIN update_actions u ON u.action = i.val ->> 'action'
JOIN effect_state s ON s.action = i.val ->> 'action' AND s.key = i.val ->> 'key' AND s.effect_id <> i.ref
WHERE i.kind = 'effect' AND i.val ->> 'compensates' IS NULL
  AND s.state = 'confirmed' AND s.compensates IS NULL
  AND NOT EXISTS (SELECT FROM committed m WHERE m.effect_id = s.effect_id)
  AND NOT EXISTS (SELECT FROM owned o WHERE o.kind = 'effect' AND o.ref = s.effect_id)
  AND NOT EXISTS (SELECT FROM kept_by_parent k WHERE k.effect_id = s.effect_id)
  AND NOT EXISTS (SELECT FROM effect_state c
                  WHERE c.compensates = s.effect_id AND c.state IN ('admitted', 'attempting', 'unknown'));

-- (action, key) pairs held by an effect whose reservation was not released,
-- that was not compensated, and that is not an ended case's (maintenance's
-- retired rows included) or being updated. Only one effect
-- can hold a key, and it keeps it until an effect that compensates it
-- confirms, or its case ends.
-- `claim_holders` names the effect that holds each.
CREATE VIEW claim_holders AS
SELECT DISTINCT action, key, effect_id
FROM effect_state s
WHERE state NOT IN ('released', 'compensated') AND retired IS NOT TRUE
  AND NOT EXISTS (SELECT FROM ended_effects x WHERE x.effect_id = s.effect_id)
  AND NOT EXISTS (SELECT FROM updates x WHERE x.replaces = s.effect_id)
  AND NOT EXISTS (SELECT FROM update_admitted x WHERE x.replaces = s.effect_id);

CREATE VIEW claims AS
SELECT DISTINCT action, key FROM claim_holders;

-- A `failed` effect, and an `unknown` effect an operator chose to reissue
-- (`decisions`), yield their key to their reissue, the effect a live run
-- declares with `reissue_of` naming them under the same action and key, and
-- to nothing else. Each row is (the reissue, the holder that yields to it).
CREATE VIEW reissue_yields AS
SELECT DISTINCT i.ref AS effect_id, h.effect_id AS holder
FROM live_intents i
JOIN effect_state h ON h.effect_id = i.val ->> 'reissue_of'
                   AND h.action = i.val ->> 'action' AND h.key = i.val ->> 'key'
WHERE i.kind = 'effect'
  AND (h.state = 'failed'
       OR (h.state = 'unknown'
           AND EXISTS (SELECT FROM decisions d WHERE d.effect_id = h.effect_id AND d.choice = 'reissue')));

-- The effects whose key a holder claims against them: every effect of a
-- claimed key, less the reissue its only holders yield to.
CREATE VIEW claimed_against AS
SELECT DISTINCT i.ref AS effect_id
FROM live_intents i
JOIN claim_holders k ON k.action = i.val ->> 'action' AND k.key = i.val ->> 'key'
WHERE i.kind = 'effect'
  AND NOT EXISTS (SELECT FROM reissue_yields y WHERE y.effect_id = i.ref AND y.holder = k.effect_id);

-- Every runtime that reserves or holds each (action, key): its head for an
-- effect, unless that head is `released`, the effect was compensated, or it
-- is an ended case's or being updated. The admission recheck reads it: a reservation stands
-- only when no other effect, and no other runtime, appears here for its key.
CREATE VIEW key_holders AS
SELECT h.action, h.key, h.effect_id, h.owner, h.state, h.at
FROM outbox_heads h
WHERE h.state NOT IN ('released', 'compensated') AND h.retired IS NOT TRUE
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = h.effect_id AND s.state = 'compensated')
  AND NOT EXISTS (SELECT FROM ended_effects x WHERE x.effect_id = h.effect_id)
  AND NOT EXISTS (SELECT FROM updates x WHERE x.replaces = h.effect_id)
  AND NOT EXISTS (SELECT FROM update_admitted x WHERE x.replaces = h.effect_id);

CREATE INDEX key_holders_action_key ON key_holders (action, key);

-- An emitted version that never got its key, because another version holds
-- it, is superseded, unless the holder is being compensated (`compensating`: a
-- live run declares an effect that compensates it, which has not failed, or one
-- is in flight), or the case that declares the version owns the holder too: its
-- own waiting or failed run holds it. Then it waits for the key. A released
-- effect has no status: it never ran.
CREATE VIEW effect_status AS
WITH compensating AS (
    SELECT DISTINCT i.val ->> 'compensates' AS effect_id
    FROM live_intents i
    WHERE i.kind = 'effect' AND i.val ->> 'compensates' IS NOT NULL
      AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref AND s.state IN ('failed', 'unknown'))
    UNION
    SELECT compensates
    FROM effect_state
    WHERE compensates IS NOT NULL AND state IN ('admitted', 'attempting')
)
SELECT effect_id, state
FROM effect_state
WHERE state <> 'released'
UNION ALL
SELECT DISTINCT i.ref, 'superseded'
FROM live_intents i
WHERE i.kind = 'effect'
  AND NOT EXISTS (SELECT FROM effect_state s WHERE s.effect_id = i.ref AND s.state <> 'released')
  AND EXISTS (SELECT FROM claimed_against c WHERE c.effect_id = i.ref)
  AND NOT EXISTS (SELECT FROM effect_state h
                  JOIN compensating x ON x.effect_id = h.effect_id
                  WHERE h.action = i.val ->> 'action' AND h.key = i.val ->> 'key'
                    AND h.state NOT IN ('released', 'compensated'))
  AND NOT EXISTS (SELECT FROM owned o
                  JOIN claim_holders h ON h.effect_id = o.ref
                  WHERE o.workflow = i.workflow AND o.case_id = i.case_id AND o.kind = 'effect'
                    AND o.ref <> i.ref AND h.action = i.val ->> 'action' AND h.key = i.val ->> 'key');

-- The newest rollout row of each workflow.
CREATE VIEW rollouts AS
SELECT DISTINCT ON (workflow) *
FROM rollout
ORDER BY workflow, at DESC;

-- The code version each case runs, for cases whose workflow has a rollout row
-- or belongs to one that does. A case of a draining rollout keeps the version
-- of its newest run. Otherwise canary_percent of cases, chosen by a hash of
-- the case ID, run the canary, and the rest run live. An `undo:<action>` or `hold:<action>`
-- case the live version of the workflow whose case declared the effect (the
-- first by name when several did). Canary and drain do not apply to them.
CREATE VIEW assigned_version AS
SELECT c.workflow, c.case_id,
       CASE WHEN r.drain AND l.code_version IS NOT NULL THEN l.code_version
            WHEN r.canary IS NOT NULL AND crc32(c.case_id) % 100 < r.canary_percent THEN r.canary
            ELSE r.live
       END AS version
FROM cases c
JOIN rollouts r ON r.workflow = c.workflow
LEFT JOIN (SELECT DISTINCT ON (workflow, case_id) workflow, case_id, code_version
           FROM latest
           ORDER BY workflow, case_id, at DESC) l ON l.workflow = c.workflow AND l.case_id = c.case_id
UNION ALL
SELECT workflow, case_id, version
FROM (SELECT DISTINCT ON (c.workflow, c.case_id) c.workflow, c.case_id, r.live AS version
      FROM cases c
      JOIN effect_declarers e ON e.effect_id = c.case_id
      JOIN rollouts r ON r.workflow = e.workflow
      WHERE c.workflow LIKE 'undo:%' OR c.workflow LIKE 'hold:%'
      ORDER BY c.workflow, c.case_id, e.workflow) y;

-- Every key's recorded value, except race: keys. `since` is when the value
-- appeared, and is NULL for values with no such time. An `events:` key appeared
-- with its first event, so a race on it is won by the first event alone. Only a value with a `since`
-- before the deadline can win a race in `current`. The after: arm is a temporal
-- filter on the read's fire_at.
CREATE VIEW current_base AS
WITH events AS (
    SELECT 'events:' || ESC(workflow) || '/' || ESC(case_id) || '/' || ESC(name) AS key,
           jsonb_agg(payload ORDER BY at) AS val, min(at) AS since
    FROM facts
    WHERE kind = 'event'
    GROUP BY workflow, case_id, name
)
          SELECT w.key, w.val, NULL::mz_timestamp AS since
          FROM world w
UNION ALL SELECT key, val, since
          FROM events
-- `events_since:<wf>/<case>/<name>/<n>`, the events after the first n, for the
-- keys live runs read: the runtime slices a key no run read yet from its
-- `events:` key, and this arm keeps it current. An empty tail is absent.
UNION ALL SELECT t.key, jsonb_agg(e.value ORDER BY e.n), NULL::mz_timestamp
          FROM (SELECT DISTINCT key, m[1] AS events, m[2]::int AS skip
                FROM (SELECT key, regexp_match(key, '^events_since:(.*)/([0-9]+)$') AS m
                      FROM live_intents
                      WHERE kind = 'read' AND key LIKE 'events_since:%') r) t
          JOIN events v ON v.key = 'events:' || t.events,
               jsonb_array_elements(v.val) WITH ORDINALITY AS e(value, n)
          WHERE e.n > t.skip
          GROUP BY t.key
-- `checkpoint:<wf>/<case>/<loop>`: the newest sealed iteration of a loop,
-- `{status, index, output, input}`, with status `voided` once an automatic
-- undo voided one of its iterations.
UNION ALL SELECT c.key,
                 jsonb_build_object('status', CASE WHEN c.loop_voided THEN 'voided' ELSE 'done' END,
                                    'index', c.idx, 'output', c.output, 'input', c.input), c.at
          FROM (SELECT DISTINCT ON (key) key, idx, output, input, at, loop_voided
                FROM loop_seals
                ORDER BY key, idx DESC) c
-- An observation's answer.
UNION ALL SELECT 'result:' || r.fingerprint, jsonb_build_object('result', r.result, 'error', r.error), r.at
          FROM latest_results r
-- An approval's answer: the newest of each approver's latest answers. The
-- fingerprint covers the material fields, so an answer binds to exactly what
-- the reviewer approved, and a request whose material changes is a new request
-- with no answer.
UNION ALL SELECT 'result:' || r.fingerprint,
                 jsonb_build_object('result', jsonb_build_object('outcome', r.outcome, 'note', r.note,
                                                                 'approver', r.approver, 'edited', r.edited),
                                    'error', NULL),
                 r.at
          FROM (SELECT DISTINCT ON (fingerprint) *
                FROM (SELECT DISTINCT ON (fingerprint, approver) * FROM approval_responses
                      ORDER BY fingerprint, approver, at DESC) v
                ORDER BY fingerprint, at DESC) r
UNION ALL SELECT DISTINCT i.key, jsonb_build_object('fired_at', i.fire_at), i.fire_at
          FROM live_intents i
          WHERE i.kind = 'read' AND i.key LIKE 'after:%' AND mz_now() >= i.fire_at
-- A `compensated` outcome carries `auto`: whether the engine undid it (an
-- `undo:` case) or replaced it with an update, not the owning case. A body
-- that declares an effect whose issue was undone that way declares the next
-- issue.
UNION ALL SELECT 'outcome:' || s.effect_id,
                 jsonb_build_object('state', s.state, 'result', es.result, 'error', es.error)
                 || CASE WHEN s.state = 'compensated'
                         THEN jsonb_build_object('auto', EXISTS (
                             SELECT FROM effect_state u
                             WHERE u.compensates = s.effect_id AND u.state = 'confirmed'
                               AND u.workflow LIKE 'undo:%')
                             OR es.workflow LIKE 'update:%')
                         ELSE '{}'::jsonb END,
                 es.at
          FROM effect_status s
          LEFT JOIN effect_state es USING (effect_id)
          WHERE s.state IN ('confirmed', 'failed', 'unknown', 'superseded', 'compensated')
-- `released:<effect>`: an effect the engine released, so a declaration of it
-- names its next issue: compensated by an undo case (`undo`) or replaced by an
-- update (`update`), or `unknown` with an operator's decision `reissue`
-- (`decision`). A declaration reads this key and not the outcome.
UNION ALL SELECT 'released:' || s.effect_id,
                 jsonb_build_object('by', CASE WHEN s.state = 'unknown' THEN 'decision'
                                               WHEN EXISTS (SELECT FROM effect_state u
                                                            WHERE u.compensates = s.effect_id
                                                              AND u.state = 'confirmed'
                                                              AND u.workflow LIKE 'undo:%') THEN 'undo'
                                               ELSE 'update' END),
                 s.at
          FROM effect_state s
          WHERE (s.state = 'compensated'
                 AND (s.workflow LIKE 'update:%'
                      OR EXISTS (SELECT FROM effect_state u
                                 WHERE u.compensates = s.effect_id AND u.state = 'confirmed'
                                   AND u.workflow LIKE 'undo:%')))
             OR (s.state = 'unknown'
                 AND EXISTS (SELECT FROM decisions d WHERE d.effect_id = s.effect_id AND d.choice = 'reissue'))
-- A child's result: `done` with the output and input its seal holds, until
-- the seal's `expires_at`, or `failed` with the error of a latest run that
-- failed and the case's input.
UNION ALL SELECT 'result:case:' || ESC(f.workflow) || '/' || ESC(f.case_id),
                 jsonb_build_object('status', 'done', 'output', f.output, 'error', NULL, 'input', f.input), f.at
          FROM finished f
          WHERE mz_now() < coalesce(f.expires_at, 18446744073709551615::mz_timestamp)
UNION ALL SELECT 'result:case:' || ESC(x.workflow) || '/' || ESC(x.case_id),
                 jsonb_build_object('status', 'failed', 'output', NULL, 'error', x.error, 'input', c.input), x.at
          FROM (SELECT DISTINCT ON (workflow, case_id) * FROM latest WHERE status = 'failed'
                ORDER BY workflow, case_id, at DESC) x
          JOIN cases c ON c.workflow = x.workflow AND c.case_id = x.case_id
          WHERE NOT EXISTS (SELECT FROM finished f WHERE f.workflow = x.workflow AND f.case_id = x.case_id)
UNION ALL SELECT 'version:' || ESC(workflow) || '/' || ESC(case_id), to_jsonb(version), NULL::mz_timestamp
          FROM assigned_version
-- A step or iteration's seal: `done` with the output and input of the run
-- that ended it, or `voided` once an automatic undo voided it.
UNION ALL SELECT 'sealed:' || ESC(s.workflow) || '/' || ESC(s.case_id) || '/' || ESC(s.scope),
                 jsonb_build_object('status', CASE WHEN v.scope IS NULL THEN 'done' ELSE 'voided' END,
                                    'output', s.output, 'input', s.input), s.at
          FROM seal_state s
          LEFT JOIN voided v ON v.workflow = s.workflow AND v.case_id = s.case_id AND v.scope = s.scope
          WHERE s.state = 'sealed' AND s.scope <> '' AND s.scope NOT LIKE 'timer:%'
-- The effects `commitments` records for each commit obligation, oldest issue
-- first, each with the args it was sent with and its own issue.
UNION ALL SELECT 'obligation:' || ESC(c.obligation),
                 jsonb_agg(jsonb_build_object('issue', c.issue, 'effect_id', c.effect_id, 'args', s.args,
                                              'effect_issue', c.effect_issue) ORDER BY c.issue, c.effect_id),
                 min(c.at)
          FROM (SELECT DISTINCT ON (effect_id) * FROM commitments WHERE obligation IS NOT NULL
                ORDER BY effect_id, at) c
          JOIN effect_state s ON s.effect_id = c.effect_id
          GROUP BY c.obligation
-- An operator's decision on an `unknown` effect (`Client.decide`): the first
-- one recorded, as only the first is ever written.
UNION ALL SELECT 'decision:' || ESC(d.effect_id),
                 jsonb_build_object('choice', d.choice, 'result', d.result, 'decided_by', d.decided_by,
                                    'note', d.note), d.at
          FROM (SELECT DISTINCT ON (effect_id) * FROM decisions ORDER BY effect_id, at, choice) d
-- What `ctx.undo()` reads for a case. `open`: the effects the case owns that
-- compensate nothing and have no final state, each with the scopes it was
-- declared in and its state: `unsent` (no outbox row, or a reservation, which
-- the gate may still release), `in_flight` (an `attempting` row, which no
-- recheck releases), or `unknown` with no decision. A reservation does not change the key: the
-- run that read it would be rolled back by its own effect's admission, which
-- releases the reservation. `undoable`: the confirmed effects whose action
-- declares an undo that the case owns and that are not committed, those of
-- the steps and iterations it still reaches included, newest confirmed
-- first. Compensating effects are never listed. Absent while both are empty.
UNION ALL SELECT 'undoable:' || ESC(y.workflow) || '/' || ESC(y.case_id),
                 jsonb_build_object('open', y.open, 'undoable', y.undoable), NULL::mz_timestamp
          FROM (
          SELECT coalesce(o.workflow, u.workflow) AS workflow, coalesce(o.case_id, u.case_id) AS case_id,
                 coalesce(o.open, '[]'::jsonb) AS open, coalesce(u.undoable, '[]'::jsonb) AS undoable
          FROM (SELECT x.workflow, x.case_id,
                       jsonb_agg(jsonb_build_object('effect_id', x.ref, 'state', x.state, 'scopes', x.scopes)
                                 ORDER BY x.ref) AS open
                FROM (SELECT DISTINCT d.workflow, d.case_id, d.ref,
                             CASE s.state WHEN 'attempting' THEN 'in_flight' WHEN 'unknown' THEN 'unknown'
                                          ELSE 'unsent' END AS state,
                             CASE WHEN i.scope IS NULL THEN '[]'::jsonb ELSE jsonb_build_array(i.scope) END AS scopes
                      FROM owned d
                      JOIN intents i ON i.run_id = d.run_id AND i.kind = 'effect' AND i.ref = d.ref
                      LEFT JOIN effect_state s ON s.effect_id = d.ref
                      WHERE d.kind = 'effect' AND (d.val ->> 'compensates') IS NULL
                        AND (s.state IS NULL OR s.state IN ('admitted', 'released', 'attempting')
                             OR (s.state = 'unknown'
                                 AND NOT EXISTS (SELECT FROM decisions k WHERE k.effect_id = d.ref)))) x
                GROUP BY x.workflow, x.case_id) o
          FULL OUTER JOIN
               (SELECT x.workflow, x.case_id,
                       jsonb_agg(jsonb_build_object('effect_id', s.effect_id, 'action', s.action, 'args', s.args,
                                                    'result', s.result) ORDER BY s.at DESC, s.effect_id) AS undoable
                FROM (SELECT DISTINCT workflow, case_id, ref FROM owned WHERE kind = 'effect') x
                JOIN effect_state s ON s.effect_id = x.ref
                JOIN undo_actions ua ON ua.action = s.action
                WHERE s.state = 'confirmed' AND s.compensates IS NULL
                  AND NOT EXISTS (SELECT FROM committed m WHERE m.effect_id = s.effect_id)
                GROUP BY x.workflow, x.case_id) u
            ON u.workflow = o.workflow AND u.case_id = o.case_id) y
-- What a live case last decided (`ctx.standing()`): the output of its newest
-- done run, and the effects its base run (that run, or a newer timed wait the
-- Sealer accepted) declared in the body, each as the run
-- declared it with the final state it has reached, NULL until it has one.
-- Once it has one, its args are the args it was sent with: a run may since
-- have declared it with other detail fields, which changed nothing.
-- A state on the way there (`admitted`, `attempting`) is not reported: the run
-- that reads this key would be rolled back by its own effect's admission,
-- which releases the admission, and the case would never settle.
-- Effects declared in a step or iteration are the scope's, and compensating
-- effects are no decision of the case: neither is listed.
UNION ALL SELECT 'standing:' || ESC(b.workflow) || '/' || ESC(b.case_id),
                 jsonb_build_object(
                     'output', d.output,
                     'effects', coalesce((
                         SELECT jsonb_agg(i.val || jsonb_build_object('effect_id', i.ref, 'state', s.state,
                                                                      'args', coalesce(s.args, i.val -> 'args'))
                                          ORDER BY i.val ->> 'action', i.val ->> 'key', i.ref)
                         FROM intents i
                         LEFT JOIN effect_state s ON s.effect_id = i.ref
                              AND s.state IN ('confirmed', 'failed', 'unknown', 'compensated')
                         WHERE i.run_id = b.run_id AND i.kind = 'effect' AND i.scope IS NULL
                           AND i.val ->> 'compensates' IS NULL), '[]'::jsonb)),
                 NULL::mz_timestamp
          FROM base_runs b
          JOIN cases c ON c.workflow = b.workflow AND c.case_id = b.case_id
          LEFT JOIN latest_done d ON d.workflow = b.workflow AND d.case_id = b.case_id;

-- current_base plus race: keys. A race takes the raced key's value if it appeared
-- before fire_at, else {"timed_out": true} once mz_now() reaches fire_at. A late
-- answer therefore never replaces a timeout.
CREATE VIEW current AS
SELECT key, val
FROM current_base
UNION ALL
SELECT DISTINCT i.key, c.val
FROM live_intents i
JOIN current_base c ON c.key = i.ref
WHERE i.kind = 'read' AND i.key LIKE 'race:%' AND c.since < i.fire_at
UNION ALL
SELECT DISTINCT i.key, '{"timed_out": true}'::jsonb
FROM live_intents i
WHERE i.kind = 'read' AND i.key LIKE 'race:%' AND mz_now() >= i.fire_at
  AND NOT EXISTS (SELECT FROM current_base c WHERE c.key = i.ref AND c.since < i.fire_at);

CREATE INDEX current_key ON current (key);

-- Runs whose reads no longer hold: a read whose value differs from `current`.
-- Reads made in a sealed step or iteration are not live, so they never count.
CREATE VIEW rollback AS
SELECT DISTINCT rd.run_id
FROM live_intents rd
LEFT JOIN current cur ON cur.key = rd.key
WHERE rd.kind = 'read' AND cur.val IS DISTINCT FROM rd.val;

CREATE DEFAULT INDEX ON rollback;

-- Live intents of runs that still hold. The effects of a sealed scope hold
-- whatever happened to the run that sealed it.
CREATE VIEW valid_intents AS
SELECT i.*
FROM live_intents i
WHERE i.fixed OR NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = i.run_id);

-- Cases whose producer is not settled: children no settled owner declares.
-- They may run, but nothing of theirs is admitted: their effects wait, their
-- approvals leave the queue and they do not seal. A child is settled by a
-- declaration that is not held, of a run that is not rolled back, of a settled
-- case. Root cases and case-sealed cases are settled.
CREATE VIEW unsettled AS
WITH MUTUALLY RECURSIVE
    settled (workflow text, case_id text) AS (
        SELECT workflow, case_id FROM cases WHERE parent_case IS NULL
        UNION
        SELECT workflow, case_id FROM finished
        UNION
        SELECT o.val ->> 'workflow', o.val ->> 'case_id'
        FROM owned o
        JOIN settled s ON s.workflow = o.workflow AND s.case_id = o.case_id
        WHERE o.kind = 'child' AND NOT o.held
          AND NOT EXISTS (SELECT FROM rollback r WHERE r.run_id = o.run_id)
    )
SELECT c.workflow, c.case_id
FROM cases c
WHERE NOT EXISTS (SELECT FROM settled x WHERE x.workflow = c.workflow AND x.case_id = c.case_id);

CREATE DEFAULT INDEX ON unsettled;

-- Effects to record in `commitments`, which the runtime writes for each row.
-- A conversion: an effect past the gate that the latest run of a settled case
-- declares with `ctx.commit`, as `valid_intents` has it, with the obligation
-- and issue of that commit. A commit time: a
-- maintained effect, `attempting` or `confirmed`, that an owning done or
-- pending run of a live case declares with a `commit_at_ms` that passed, or a
-- `commit_after_ms` that passed since it confirmed. Neither is due once an
-- undo or an update that replaces the effect has started, or once it is
-- recorded. Only the runtime reads this view, so no write statement reads its
-- temporal filters.
CREATE VIEW commit_due AS
WITH owned_times AS (
    SELECT s.effect_id, s.action, s.key, s.state, s.at,
           i.val ->> 'commit_at_ms' AS commit_at_ms, i.val ->> 'commit_after_ms' AS commit_after_ms
    FROM effect_state s
    JOIN intents i ON i.kind = 'effect' AND i.ref = s.effect_id
    JOIN owning_runs o ON o.run_id = i.run_id
    JOIN cases c ON c.workflow = o.workflow AND c.case_id = o.case_id
    JOIN runs r ON r.run_id = i.run_id AND r.status IN ('done', 'pending')
    WHERE s.state IN ('attempting', 'confirmed') AND s.compensates IS NULL
)
SELECT DISTINCT ON (d.effect_id) d.effect_id, d.action, d.key, d.obligation, d.issue
FROM (SELECT s.effect_id, s.action, s.key, i.val ->> 'obligation' AS obligation, (i.val ->> 'issue')::int AS issue
      FROM effect_state s
      JOIN valid_intents i ON i.kind = 'effect' AND i.ref = s.effect_id AND i.val ->> 'mode' = 'commit'
      WHERE s.state IN ('attempting', 'confirmed', 'failed', 'unknown') AND s.compensates IS NULL
        AND NOT EXISTS (SELECT FROM unsettled u WHERE u.workflow = i.workflow AND u.case_id = i.case_id)
      UNION ALL
      SELECT effect_id, action, key, NULL::text, NULL::int
      FROM owned_times
      WHERE commit_at_ms IS NOT NULL AND mz_now() >= commit_at_ms::mz_timestamp
      UNION ALL
      SELECT effect_id, action, key, NULL::text, NULL::int
      FROM owned_times
      WHERE state = 'confirmed' AND commit_after_ms IS NOT NULL
        AND mz_now() >= at::timestamptz + commit_after_ms::bigint * INTERVAL '1 millisecond') d
WHERE NOT EXISTS (SELECT FROM commitments c WHERE c.effect_id = d.effect_id)
  AND NOT EXISTS (SELECT FROM effect_state u WHERE u.compensates = d.effect_id AND u.state <> 'released')
  AND NOT EXISTS (SELECT FROM update_admitted x WHERE x.replaces = d.effect_id)
  AND NOT EXISTS (SELECT FROM updates x
                  JOIN effect_state a ON a.effect_id = x.effect_id AND a.state = 'admitted'
                  WHERE x.replaces = d.effect_id)
ORDER BY d.effect_id, d.obligation NULLS LAST, d.issue;

CREATE INDEX commit_due_effect_id ON commit_due (effect_id);
