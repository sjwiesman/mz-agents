-- A proposal is one atomic insert with one row per touched key. The caller
-- uses a fresh ticket and reads both the current prefix and the keys at one
-- pin. All writes are conditional on the versions at that pin. Read-only
-- dependencies can invalidate the proposal without advancing their keys.
CREATE TABLE accesses (
    ticket text NOT NULL,
    seen bigint NOT NULL,
    scope text NOT NULL,
    k text NOT NULL,
    writes bool NOT NULL,
    val text
);

-- Only the identity needs to cross the subscription. A multi-key proposal
-- generates one positive update. Cleanup of a loser generates a negative one.
CREATE VIEW submitted AS
SELECT DISTINCT ticket FROM accesses;

CREATE DEFAULT INDEX ON submitted;
CREATE INDEX access_delete ON accesses (ticket);

-- A single live relay records the native mz_timestamp for every ticket
-- strictly below a progress frontier. One NULL ticket records the greatest
-- closed timestamp in the insert. This survives removal of an all-loser
-- batch. The relay never chooses an order within a timestamp or a winner.
CREATE TABLE assignments (ticket text, epoch bigint NOT NULL);

CREATE VIEW closed_prefix AS
SELECT coalesce(max(epoch), 0) AS epoch
FROM assignments WHERE ticket IS NULL;

CREATE DEFAULT INDEX ON closed_prefix;
CREATE INDEX assignment_delete ON assignments (ticket);
CREATE INDEX stamp_delete ON assignments (epoch);

CREATE VIEW pending_tickets AS
SELECT ticket FROM submitted
EXCEPT
SELECT ticket FROM assignments;

CREATE DEFAULT INDEX ON pending_tickets;

-- One maintenance statement installs a complete image at a closed
-- timestamp. Keep original write epochs. Stamping every key with the
-- checkpoint time would reject old reads of unrelated unchanged keys.
CREATE TABLE checkpoints (
    cut bigint NOT NULL, ticket text, epoch bigint, scope text, k text, val text
);

CREATE INDEX checkpoint_delete ON checkpoints (cut);

CREATE VIEW checkpoint_cut AS
SELECT coalesce(max(cut), 0) AS cut FROM checkpoints;

CREATE DEFAULT INDEX ON checkpoint_cut;

CREATE VIEW frozen AS
SELECT ticket, epoch, scope, k, val FROM checkpoints
JOIN checkpoint_cut USING (cut)
WHERE ticket IS NOT NULL;

CREATE INDEX frozen_idx ON frozen (scope, k);

-- The image replaces whole timestamps. The tail may include proposals
-- pinned long before the cut, even ones still in flight during the copy.
CREATE VIEW ordered_accesses AS
SELECT ticket, epoch, seen, scope, k, writes, val
FROM accesses JOIN assignments USING (ticket)
CROSS JOIN checkpoint_cut
WHERE epoch > cut;

CREATE INDEX ordered_key ON ordered_accesses (scope, k);

-- Each quota write carries [units, ceiling]. Provider quotes use a
-- conservative cumulative ceiling. Local allocations count signed units against
-- the current unit ceiling. Final decisions can credit a partition from a backed transfer.
CREATE VIEW debits AS
SELECT ticket, epoch, k, (val::jsonb->>0)::numeric AS units,
       (val::jsonb->>1)::numeric AS ceiling
FROM ordered_accesses WHERE scope = 'quota';

CREATE VIEW frozen_totals AS
SELECT k, (val::jsonb->>0)::numeric AS total FROM frozen WHERE scope = 'quota';

-- A local action proposes its own settlement. Both outcomes bind the
-- action and its receipt. Only success spends or restores units. Remote
-- provider settlements refer to a different reservation ticket.
CREATE VIEW local_tickets AS
SELECT ticket FROM ordered_accesses WHERE scope = 'settle' AND k = ticket;

-- Only earlier surviving writes can invalidate a candidate. Stale work
-- writes nothing. A provider shortage waits. A local shortage publishes
-- a refusal on its action keys and contributes no changes on any lane.
-- A guarded final return similarly binds its declared shortage value.
CREATE VIEW validations AS
WITH MUTUALLY RECURSIVE
    committed (ticket text, epoch bigint, scope text, k text) AS (
        SELECT a.ticket, a.epoch, a.scope, a.k
        FROM ordered_accesses a
        WHERE a.writes
          AND NOT EXISTS (SELECT 1 FROM stale s WHERE s.ticket = a.ticket)
          AND ((a.scope IN ('reserve', 'settle', 'resource') AND a.ticket IN (SELECT ticket FROM local_tickets))
               OR a.scope = 'final'
               OR NOT EXISTS (SELECT 1 FROM short h WHERE h.ticket = a.ticket))
    ),
    applied (ticket text, epoch bigint, k text, units numeric) AS (
        SELECT d.ticket, d.epoch, d.k, d.units
        FROM debits d JOIN committed c USING (ticket, epoch, k)
        WHERE c.scope = 'quota'
    ),
    stale (ticket text) AS (
        SELECT ticket FROM ordered_accesses WHERE seen < 0 OR seen >= epoch

        UNION

        -- A final key must be absent, even for a fresh pin. One
        -- collision rejects every member of the proposed group.
        -- Answers signal a revision on each affected lane. These writes
        -- do not read the version, so independent answers never compete.
        -- Quotes read that version and lose to any intervening answer.
        SELECT a.ticket
        FROM ordered_accesses a JOIN frozen f USING (scope, k)
        WHERE a.scope <> 'quota' AND NOT (a.scope = 'revision' AND a.writes)
          AND (a.seen < f.epoch OR (a.scope IN ('final','answer') AND a.writes))

        UNION

        SELECT a.ticket
        FROM ordered_accesses a JOIN committed c USING (scope, k)
        WHERE a.scope <> 'quota' AND NOT (a.scope = 'revision' AND a.writes)
          AND (a.seen < c.epoch OR (a.scope IN ('final','answer') AND a.writes))
          AND (c.epoch, c.ticket) < (a.epoch, a.ticket)
    ),
    short (ticket text) AS (
        -- A NULL ceiling denotes an unconditional signed adjustment.
        -- The candidate's own credits cannot fund its prerequisites.
        SELECT d.ticket
        FROM debits d
        LEFT JOIN frozen_totals f USING (k)
        LEFT JOIN applied p ON d.k = p.k AND (p.epoch, p.ticket) < (d.epoch, d.ticket)
        WHERE d.ceiling IS NOT NULL
        GROUP BY d.ticket, d.k, d.units, d.ceiling, f.total
        HAVING coalesce(f.total, 0) + coalesce(sum(p.units), 0) + d.units > d.ceiling
    )
SELECT DISTINCT a.ticket, a.epoch,
    CASE WHEN EXISTS (SELECT 1 FROM stale s WHERE s.ticket = a.ticket) THEN 'retry'
         WHEN NOT EXISTS (SELECT 1 FROM short h WHERE h.ticket = a.ticket) THEN 'accept'
         WHEN EXISTS (SELECT 1 FROM committed c WHERE c.ticket = a.ticket) THEN 'deny'
         ELSE 'wait' END AS verdict
FROM ordered_accesses a;

CREATE INDEX validations_key ON validations (ticket);

CREATE VIEW survivors AS
SELECT ticket, epoch FROM validations WHERE verdict IN ('accept', 'deny');

CREATE INDEX survivors_idx ON survivors (ticket);

CREATE VIEW decisions AS
SELECT ticket, epoch, verdict IN ('accept', 'deny') AS accepted FROM validations;

CREATE INDEX decisions_idx ON decisions (ticket);

-- The checkpoint stores the chosen body. Freezing both alternatives would
-- allow an unrelated capacity change to reopen an old decision.
CREATE VIEW committed_writes AS
SELECT ticket, epoch, scope, k, val FROM frozen
UNION ALL
SELECT a.ticket, a.epoch, a.scope, a.k,
       CASE WHEN v.verdict = 'deny' AND a.scope = 'final'
            THEN (CASE WHEN a.scope = 'final' THEN a.val END)::jsonb->>'denial'
            WHEN v.verdict = 'deny' AND a.scope = 'settle'
            THEN '{"status":"refusal","refusal":"insufficient capacity","units":0}'
            ELSE a.val END
FROM ordered_accesses a JOIN validations v USING (ticket, epoch)
WHERE a.writes AND (
    v.verdict = 'accept'
    OR (v.verdict = 'deny' AND a.scope IN ('resource', 'reserve', 'settle', 'final'))
);

-- Provider charges remain monotone across refunds. A capacity lane stores
-- the signed sum of acquisitions and releases. Both compact to one total.
CREATE VIEW admitted_totals AS
SELECT k, sum((val::jsonb->>0)::numeric) AS total
FROM committed_writes WHERE scope = 'quota' GROUP BY k;

CREATE INDEX total_idx ON admitted_totals (k);

CREATE VIEW heads AS
SELECT DISTINCT ON (scope, k) scope, k, val, ticket, epoch
FROM committed_writes
ORDER BY scope, k, epoch DESC, ticket DESC;

CREATE INDEX heads_idx ON heads (scope, k);

-- Admission is permanent even while the result awaits review. A
-- shortage stores only its terminal fallback. The admission ticket
-- identifies exactly one review, independent of driver withdrawal.
-- Materialize this boundary so the temporal filter sees only decoded
-- business records. Other log scopes can contain arbitrary text.
CREATE MATERIALIZED VIEW final_bindings AS
SELECT f.ticket, f.epoch, f.body, f.body->>'workflow' AS workflow,
       f.body->>'key' AS row_key, f.deadline, a.ticket AS answer_ticket,
       a.epoch AS answered_at, (CASE WHEN a.scope = 'answer' THEN a.val END)::jsonb->>'reviewer' AS reviewer,
       CASE WHEN f.deadline IS NULL THEN 'direct'
            WHEN a.k IS NULL THEN 'pending'
            WHEN a.epoch >= f.deadline THEN 'expired'
            WHEN (CASE WHEN a.scope = 'answer' THEN a.val END)::jsonb->>'approved' = 'true' THEN 'approved'
            ELSE 'rejected' END AS status
FROM (
    SELECT ticket, epoch, body, epoch + (body->>'within_ms')::numeric AS deadline
    FROM (
        SELECT ticket, epoch, (CASE WHEN scope = 'final' THEN val END)::jsonb AS body
        FROM heads WHERE scope = 'final'
    ) decisions
) f
LEFT JOIN heads a ON a.scope = 'answer' AND a.k = f.ticket AND f.deadline IS NOT NULL;

CREATE INDEX binding_by_workflow ON final_bindings (workflow, row_key);

-- Deadline and vote both use original native timestamps. The immutable
-- input is available to the trusted reviewer even after withdrawal.
CREATE VIEW approvals AS
SELECT ticket AS approval_id, workflow, row_key, (body->>'request')::jsonb AS request,
       (body->>'encoded')::jsonb AS proposed, epoch AS admitted_at, deadline,
       status, answered_at, reviewer, answer_ticket
FROM final_bindings WHERE deadline IS NOT NULL;

CREATE INDEX approvals_idx ON approvals (workflow, row_key);

CREATE VIEW pending_approvals AS
SELECT ticket AS approval_id, workflow, row_key, deadline, body->'changes' AS changes
FROM final_bindings WHERE status = 'pending';

CREATE INDEX pending_approval_idx ON pending_approvals (approval_id);

-- Time creates demand for a blind answer. It cannot decide the outcome
-- because a timely vote may still be in the ordering subscription.
CREATE VIEW due_approvals AS
SELECT * FROM pending_approvals WHERE mz_now() >= deadline::mz_timestamp;

CREATE INDEX due_approval_idx ON due_approvals (approval_id);

CREATE MATERIALIZED VIEW final_outputs AS
SELECT workflow, row_key, encoded, encoded::jsonb AS value, ticket, epoch
FROM (
    SELECT workflow, row_key, coalesce(answer_ticket, ticket) AS ticket,
           coalesce(answered_at, epoch) AS epoch,
           CASE WHEN status IN ('rejected','expired') THEN body->>status
                ELSE body->>'encoded' END AS encoded
    FROM final_bindings WHERE status <> 'pending'
) terminal;

CREATE INDEX final_outputs_idx ON final_outputs (workflow, row_key);

-- Rejected tickets can leave as soon as their timestamp closes. A
-- checkpoint covers every assigned ticket through its cut. Unassigned
-- proposals have no verdict and must remain available to the relay.
CREATE VIEW losers AS
SELECT ticket FROM decisions WHERE NOT accepted;

CREATE DEFAULT INDEX ON losers;

CREATE VIEW retire_assignments AS
SELECT ticket FROM assignments WHERE ticket IS NOT NULL
EXCEPT
SELECT ticket FROM submitted;

CREATE DEFAULT INDEX ON retire_assignments;

CREATE VIEW retire_stamps AS
SELECT a.epoch FROM assignments a, closed_prefix p
WHERE a.ticket IS NULL AND a.epoch < p.epoch;

CREATE DEFAULT INDEX ON retire_stamps;

CREATE VIEW retire_tickets AS
SELECT ticket FROM losers
UNION ALL
SELECT ticket FROM assignments JOIN submitted USING (ticket)
CROSS JOIN checkpoint_cut WHERE epoch <= cut;

CREATE DEFAULT INDEX ON retire_tickets;

CREATE VIEW retire_images AS
SELECT DISTINCT c.cut FROM checkpoints c, checkpoint_cut h WHERE c.cut < h.cut;

CREATE DEFAULT INDEX ON retire_images;

-- The maintainer reads exact physical rows. Group keys keep all accesses
-- of a ticket together, including its read-only conflicts. The assignment
-- shares that group. Disjoint prefixes separate ticket IDs from timestamps.
CREATE VIEW retire_rows AS
SELECT
    't:' || a.ticket AS batch_key,
    'accesses' AS kind,
    a.ticket, a.seen AS ts, a.scope, a.k, a.writes, a.val,
    NULL::bigint AS cut
FROM retire_tickets JOIN accesses a USING (ticket)

UNION ALL

-- An assignment can also be left alone after a DELETE removes the payload.
-- These cases are disjoint because retire_tickets requires a submitted row.
SELECT
    't:' || a.ticket, 'assignments',
    a.ticket, a.epoch, NULL, NULL, NULL::bool, NULL, NULL::bigint
FROM assignments a
JOIN (
    SELECT ticket FROM retire_tickets
    UNION ALL
    SELECT ticket FROM retire_assignments
) r USING (ticket)

UNION ALL

-- Markers use a NULL ticket and are unique by epoch.
SELECT
    's:' || epoch::text, 'assignments',
    NULL, epoch, NULL, NULL, NULL::bool, NULL, NULL::bigint
FROM retire_stamps

UNION ALL

-- A retired image includes its all-NULL marker as well as the data rows.
SELECT
    'i:' || c.cut::text, 'checkpoints',
    c.ticket, c.epoch, c.scope, c.k, NULL::bool, c.val, c.cut
FROM checkpoints c JOIN retire_images USING (cut);

CREATE INDEX retire_rows_idx ON retire_rows (batch_key);

-- Limit groups before fetching their rows. Once eligible, an immutable
-- group stays eligible until the sole maintainer removes it.
CREATE VIEW retire_groups AS
SELECT DISTINCT batch_key FROM retire_rows;

CREATE DEFAULT INDEX ON retire_groups;
