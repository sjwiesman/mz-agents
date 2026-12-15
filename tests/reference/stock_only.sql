-- This interpretation requires an exclusive pool. Every falling edge
-- must represent a debit of earlier accepted purchases. Updates must
-- separate purchases from restocks for exact accounting.
--
-- A checkpoint retains the last observed quantity. Include that head
-- when finding the predecessor of the first change in the suffix.
CREATE VIEW stock_edges AS
SELECT ticket, epoch, k, amount,
       lag(amount) OVER (PARTITION BY k ORDER BY epoch, ticket) AS previous
FROM (
    SELECT ticket, epoch, k, ((CASE WHEN scope = 'limit' THEN val END)::jsonb->>0)::numeric AS amount
    FROM frozen WHERE scope = 'limit'
    UNION ALL
    SELECT ticket, epoch, k, ((CASE WHEN scope = 'limit' THEN val END)::jsonb->>0)::numeric
    FROM raw_accesses WHERE scope = 'limit' AND writes
) reports;

-- Attach a signed adjustment to the same ordered input revision. Read
-- guards and proposals never create edges. The frozen report is only
-- an anchor, so compaction cannot apply its decrease a second time.
CREATE VIEW ordered_accesses AS
SELECT * FROM raw_accesses
UNION ALL
SELECT ticket, epoch, epoch - 1, 'quota', k, true,
       jsonb_build_array(amount - previous, NULL::numeric)::text, NULL::text
FROM stock_edges CROSS JOIN checkpoint_cut
WHERE epoch > cut AND amount < previous;
