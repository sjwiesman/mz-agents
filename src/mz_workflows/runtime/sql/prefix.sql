-- A proposal is one atomic insert with one row per touched key. The caller
-- reads one snapshot. Each ordinary access specifies the greatest prior
-- version it permits. The snapshot pin protects reads and replacements,
-- zero requires absence, and a pending transition uses its admission epoch.
-- A non-null on_short supplies the value to publish if any lane is short.
CREATE TABLE accesses (
    ticket text NOT NULL,
    seen bigint NOT NULL,
    scope text NOT NULL,
    k text NOT NULL,
    writes bool NOT NULL,
    val text,
    on_short text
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
SELECT ticket, epoch, seen, scope, k, writes, val, on_short
FROM accesses JOIN assignments USING (ticket)
CROSS JOIN checkpoint_cut
WHERE epoch > cut;

CREATE INDEX ordered_key ON ordered_accesses (scope, k);

-- A lane accumulates two signed quantities, live units and fixed holds.
-- Quotes carry [unit delta, maximum value after this change, hold delta,
-- price]. Unit-priced lanes without holds need only the first two fields.
-- A NULL ceiling authorizes an unconditional adjustment such as a release.
CREATE VIEW debits AS
SELECT ticket, epoch, k, (val::jsonb->>0)::numeric AS units,
       (val::jsonb->>1)::numeric AS ceiling,
       coalesce((val::jsonb->>2)::numeric, 0) AS held,
       coalesce((val::jsonb->>3)::numeric, 1) AS price
FROM ordered_accesses WHERE scope = 'quota';

CREATE VIEW frozen_totals AS
SELECT k, (val::jsonb->>0)::numeric AS total,
       coalesce((val::jsonb->>2)::numeric, 0) AS held
FROM frozen WHERE scope = 'quota';

-- Only earlier surviving writes can invalidate a candidate. A fresh
-- shortage publishes exactly the alternate writes, which never charge a
-- lane. With no alternatives the request waits. Staleness cancels both.
CREATE VIEW validations AS
WITH MUTUALLY RECURSIVE
    committed (ticket text, epoch bigint, scope text, k text) AS (
        SELECT a.ticket, a.epoch, a.scope, a.k
        FROM ordered_accesses a
        WHERE a.writes
          AND NOT EXISTS (SELECT 1 FROM stale s WHERE s.ticket = a.ticket)
          AND (a.on_short IS NOT NULL OR NOT EXISTS (SELECT 1 FROM short h WHERE h.ticket = a.ticket))
    ),
    applied (ticket text, epoch bigint, k text, units numeric, held numeric) AS (
        SELECT d.ticket, d.epoch, d.k, d.units, d.held
        FROM debits d JOIN committed c USING (ticket, epoch, k)
        WHERE c.scope = 'quota'
    ),
    stale (ticket text) AS (
        SELECT ticket FROM ordered_accesses WHERE seen < 0 OR seen >= epoch

        UNION

        -- The same per-key bound applies on both sides of the checkpoint.
        -- Concurrent adjustments compose through the prefix sum below.
        SELECT a.ticket
        FROM ordered_accesses a JOIN frozen f USING (scope, k)
        WHERE a.scope <> 'quota' AND a.seen < f.epoch

        UNION

        SELECT a.ticket
        FROM ordered_accesses a JOIN committed c USING (scope, k)
        WHERE a.scope <> 'quota' AND a.seen < c.epoch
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
        GROUP BY d.ticket, d.k, d.units, d.held, d.price, d.ceiling, f.total, f.held
        HAVING (coalesce(f.total, 0) + coalesce(sum(p.units), 0) + d.units) * d.price
             + coalesce(f.held, 0) + coalesce(sum(p.held), 0) + d.held > d.ceiling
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
       CASE WHEN v.verdict = 'deny' THEN a.on_short ELSE a.val END
FROM ordered_accesses a JOIN validations v USING (ticket, epoch)
WHERE a.writes AND (v.verdict = 'accept' OR (v.verdict = 'deny' AND a.on_short IS NOT NULL));

-- Both coordinates compact by addition. No historical decision join is
-- needed to price open holds, accepted transfers or released reservations.
CREATE VIEW admitted_totals AS
SELECT k, sum((val::jsonb->>0)::numeric) AS total,
       sum(coalesce((val::jsonb->>2)::numeric, 0)) AS held
FROM committed_writes WHERE scope = 'quota' GROUP BY k;

CREATE INDEX total_idx ON admitted_totals (k);

CREATE VIEW heads AS
SELECT DISTINCT ON (scope, k) scope, k, val, ticket, epoch
FROM committed_writes
ORDER BY scope, k, epoch DESC, ticket DESC;

CREATE INDEX heads_idx ON heads (scope, k);

-- Each business key has one current record. A direct result is terminal.
-- An admitted condition can advance once, preserving the original ticket
-- and time in its terminal body. Keep opaque IDs out of the JSON cast.
CREATE MATERIALIZED VIEW final_bindings AS
SELECT k, coalesce(body->>'admission_id', current_ticket) AS ticket,
       coalesce((body->>'admitted_at')::bigint, current_epoch) AS epoch,
       current_ticket, current_epoch, body, body->>'workflow' AS workflow,
       body->>'key' AS row_key, body->>'source' AS source,
       body->'resolution' AS resolution, coalesce(body->>'status', 'direct') AS status
FROM (
    SELECT k, ticket AS current_ticket, epoch AS current_epoch, val::jsonb AS body
    FROM heads WHERE scope = 'final'
) records;

CREATE INDEX binding_by_workflow ON final_bindings (workflow, row_key);

-- Application views can derive eligible outcomes from the immutable
-- admission even after the driver changes or disappears. Only single
-- decisions can wait, so the ticket identifies one request.
CREATE VIEW pending_decisions AS
SELECT ticket AS admission_id, workflow, row_key, epoch AS admitted_at,
       (body->>'request')::jsonb AS request, (body->>'encoded')::jsonb AS proposed
FROM final_bindings WHERE status = 'pending';

CREATE INDEX pending_decision_idx ON pending_decisions (admission_id);

CREATE MATERIALIZED VIEW final_outputs AS
SELECT workflow, row_key, body->>'encoded' AS encoded, (body->>'encoded')::jsonb AS value,
       current_ticket AS ticket, current_epoch AS epoch
FROM final_bindings WHERE status <> 'pending';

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
    a.ticket, a.seen AS ts, a.scope, a.k, a.writes, a.val, a.on_short,
    NULL::bigint AS cut
FROM retire_tickets JOIN accesses a USING (ticket)

UNION ALL

-- An assignment can also be left alone after a DELETE removes the payload.
-- These cases are disjoint because retire_tickets requires a submitted row.
SELECT
    't:' || a.ticket, 'assignments',
    a.ticket, a.epoch, NULL, NULL, NULL::bool, NULL, NULL, NULL::bigint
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
    NULL, epoch, NULL, NULL, NULL::bool, NULL, NULL, NULL::bigint
FROM retire_stamps

UNION ALL

-- A retired image includes its all-NULL marker as well as the data rows.
SELECT
    'i:' || c.cut::text, 'checkpoints',
    c.ticket, c.epoch, c.scope, c.k, NULL::bool, c.val, NULL, c.cut
FROM checkpoints c JOIN retire_images USING (cut);

CREATE INDEX retire_rows_idx ON retire_rows (batch_key);

-- Limit groups before fetching their rows. Once eligible, an immutable
-- group stays eligible until the sole maintainer removes it.
CREATE VIEW retire_groups AS
SELECT DISTINCT batch_key FROM retire_rows;

CREATE DEFAULT INDEX ON retire_groups;
