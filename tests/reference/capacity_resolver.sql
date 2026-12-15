-- A terminal shortage binds only the declared fallback. A stale proposal
-- has no authority to bind either result. Provider reservations have no
-- fallback, so a shortage leaves them eligible to try again.
-- A local action proposes its own settlement. Both outcomes bind the
-- action and its receipt. Only success spends or restores units. Remote
-- provider settlements refer to a different reservation ticket.
CREATE VIEW local_tickets AS
SELECT ticket FROM ordered_accesses WHERE scope = 'settle' AND k = ticket;

CREATE VIEW validations AS
WITH MUTUALLY RECURSIVE
    committed (ticket text, epoch bigint, scope text, k text) AS (
        SELECT a.ticket, a.epoch, a.scope, a.k
        FROM ordered_accesses a
        WHERE a.writes
          AND NOT EXISTS (SELECT 1 FROM stale s WHERE s.ticket = a.ticket)
          AND (a.scope = 'choice'
               OR (a.scope <> 'quota' AND a.ticket IN (SELECT ticket FROM local_tickets))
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
       CASE WHEN a.scope = 'choice' THEN a.val::jsonb->>v.verdict
            WHEN v.verdict = 'deny' AND a.scope = 'settle' THEN a.val::jsonb->>'denial'
            ELSE a.val END
FROM ordered_accesses a JOIN validations v USING (ticket, epoch)
WHERE a.writes AND (
    v.verdict = 'accept'
    OR (v.verdict = 'deny' AND (
        a.scope = 'choice'
        OR (a.scope <> 'quota' AND a.ticket IN (SELECT ticket FROM local_tickets))
    ))
);
