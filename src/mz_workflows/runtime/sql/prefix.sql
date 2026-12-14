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

-- A quota write carries [units, ceiling]. The ceiling is the cumulative
-- admitted amount at the pin plus available capacity then. Refunds and
-- time expiry can only create room. Never subtract them from this counter.
CREATE VIEW debits AS
SELECT ticket, epoch, k, (val::jsonb->>0)::numeric AS units,
       (val::jsonb->>1)::numeric AS ceiling
FROM ordered_accesses WHERE scope = 'quota';

CREATE VIEW frozen_totals AS
SELECT k, (val::jsonb->>0)::numeric AS total FROM frozen WHERE scope = 'quota';

-- Edges only point backwards in (epoch, ticket) order. Reject a proposal
-- when a surviving predecessor changed any accessed key since its pin.
-- A rejected writer contributes no changes to ANY key. For example, with
-- A(x), B(x,y), C(y) at the same prefix, losing B to A lets C survive.
-- Taking the first writer per key independently would discard C.
CREATE VIEW survivors AS
WITH MUTUALLY RECURSIVE
    committed (ticket text, epoch bigint, scope text, k text) AS (
        SELECT a.ticket, a.epoch, a.scope, a.k
        FROM ordered_accesses a
        WHERE a.writes AND a.seen >= 0 AND a.seen < a.epoch
          AND NOT EXISTS (
            SELECT 1 FROM aborted b WHERE a.ticket = b.ticket
        )
    ),
    admitted (ticket text, epoch bigint, k text, units numeric) AS (
        SELECT d.ticket, d.epoch, d.k, d.units
        FROM debits d JOIN committed c USING (ticket, epoch, k)
        WHERE c.scope = 'quota'
    ),
    aborted (ticket text) AS (
        -- A frozen predecessor cannot itself lose to a tail proposal.
        SELECT a.ticket
        FROM ordered_accesses a JOIN frozen f USING (scope, k)
        WHERE a.scope <> 'quota' AND a.seen < f.epoch

        UNION

        SELECT a.ticket
        FROM ordered_accesses a
        JOIN committed c USING (scope, k)
        WHERE a.scope <> 'quota' AND a.seen < c.epoch
          AND (c.epoch, c.ticket) < (a.epoch, a.ticket)

        UNION

        -- Only earlier survivors spend capacity. Failure in either lane
        -- removes this entire request from every lane and resource.
        SELECT d.ticket
        FROM debits d
        LEFT JOIN frozen_totals f USING (k)
        LEFT JOIN admitted p ON d.k = p.k AND (p.epoch, p.ticket) < (d.epoch, d.ticket)
        GROUP BY d.ticket, d.k, d.units, d.ceiling, f.total
        HAVING coalesce(f.total, 0) + coalesce(sum(p.units), 0) + d.units > d.ceiling
    )
SELECT DISTINCT ticket, epoch FROM committed;

CREATE INDEX survivors_idx ON survivors (ticket);

-- A pending proposal has no decision. Only a closed winner can change
-- a published value or expose an immutable request to an external caller.
CREATE VIEW decisions AS
SELECT DISTINCT a.ticket, a.epoch, s.ticket IS NOT NULL AS accepted
FROM ordered_accesses a LEFT JOIN survivors s USING (ticket);

CREATE INDEX decisions_idx ON decisions (ticket);

CREATE VIEW committed_writes AS
SELECT ticket, epoch, scope, k, val FROM frozen
UNION ALL
SELECT a.ticket, a.epoch, a.scope, a.k, a.val
FROM ordered_accesses a JOIN survivors s USING (ticket, epoch)
WHERE a.writes;

-- This counter is monotone even when usage drops. The checkpoint replaces
-- its entire prefix with one amount, preserving all outstanding quotes.
CREATE VIEW admitted_totals AS
SELECT k, sum((val::jsonb->>0)::numeric) AS total
FROM committed_writes WHERE scope = 'quota' GROUP BY k;

CREATE INDEX total_idx ON admitted_totals (k);

CREATE VIEW heads AS
SELECT DISTINCT ON (scope, k) scope, k, val, ticket, epoch
FROM committed_writes
ORDER BY scope, k, epoch DESC, ticket DESC;

CREATE INDEX heads_idx ON heads (scope, k);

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
