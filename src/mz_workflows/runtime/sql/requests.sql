-- Only the current graph can publish or authorize actions. An ambiguous
-- declaration blocks the owner, including release of prior holdings.
CREATE VIEW live AS
SELECT l.owner, l.eid AS proof, l.departed, e.result
FROM latest l JOIN evaluations e USING (eid)
WHERE NOT EXISTS (SELECT 1 FROM invalid_evaluations i WHERE i.eid = l.eid)
  AND NOT EXISTS (SELECT 1 FROM collisions c WHERE c.owner = l.owner);

CREATE INDEX live_idx ON live (owner);

CREATE MATERIALIZED VIEW workflow_outputs AS
SELECT l.owner, a.workflow, a.row_key, l.result AS encoded, l.result::jsonb AS value
FROM live l JOIN latest a USING (owner)
WHERE l.result IS NOT NULL;

CREATE INDEX output_key_idx ON workflow_outputs (workflow, row_key);

-- A suspended or invalidated owner can still have a previous return.
-- This is the opt-in diagnostic projection for last known values.
CREATE VIEW decision_status AS
SELECT s.workflow, s.row_key, s.result::jsonb AS last_value, o.owner IS NOT NULL AS valid
FROM standing s LEFT JOIN workflow_outputs o USING (owner)
WHERE s.result IS NOT NULL;

CREATE INDEX status_idx ON decision_status (workflow, row_key);

CREATE INDEX outputs_idx ON workflow_outputs (owner);

-- A completed decision, confirmed withdrawal or future sleep establishes
-- the full desired set. Other suspensions authorize only explicit awaits.
CREATE VIEW decided AS
SELECT l.* FROM live l
WHERE result IS NOT NULL OR departed OR EXISTS (
    SELECT 1 FROM demanded d JOIN timers_by_node USING (eid) WHERE d.owner = l.owner
);

CREATE VIEW desired AS
SELECT m.owner, d.* FROM members m JOIN declarations_by_node d USING (eid);

CREATE VIEW authorized_actions AS
SELECT d.*, l.proof
FROM desired d JOIN live l USING (owner)
WHERE d.awaited OR EXISTS (SELECT 1 FROM decided x WHERE x.owner = l.owner);

-- Promotion needs a live matching declaration and an exact current hold.
-- Only declarations with a transfer delay can adopt a hold. Zero is immediate.
-- The temporal filter schedules the deadline without a Python timer.
CREATE VIEW promotable AS
SELECT d.owner, d.proof, d.resource, d.action, d.subkey, d.payload, a.allocation,
       a.since_ms + d.promote_ms AS due_ms
FROM authorized_actions d JOIN confirmed a USING (owner, resource)
WHERE a.kind = 'maintain' AND a.target = d.payload
  AND d.promote_ms IS NOT NULL;

CREATE VIEW wanted AS
SELECT d.owner, d.proof, d.resource, d.kind, d.action, d.subkey, d.payload AS target,
       d.quotes, d.can_update, d.allocation
FROM authorized_actions d

UNION ALL

-- Local receipt transfer has no provider or business charge.
SELECT owner, proof, resource, 'promote', action, subkey, payload,
       '{}'::jsonb, false, allocation
FROM promotable WHERE mz_now() >= due_ms::mz_timestamp

UNION ALL

-- Another owner's blocked request must never suppress our cleanup.
SELECT a.owner, l.proof, a.resource, a.kind, a.action, a.subkey, NULL::text,
       CASE WHEN a.quotes->'provider' IS NULL THEN '{}'::jsonb
            ELSE jsonb_build_object('cleanup', a.quotes->'provider') END, false,
       CASE WHEN a.allocation IS NOT NULL THEN '{}'::jsonb END
FROM confirmed a JOIN decided l USING (owner)
WHERE a.kind = 'maintain' AND a.target IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM desired d WHERE d.owner = a.owner AND d.resource = a.resource)

UNION ALL

-- Expired answers invalidate their callers. The shared graph selects
-- the first demanded question whose earlier guards are still valid.
SELECT n.owner, l.eid, n.fingerprint, 'observe', n.provider, '', n.args,
       n.quotes, false, NULL::jsonb
FROM needed_calls n JOIN latest l USING (owner)

UNION ALL

-- A step passes the same fresh dispatch check as a remote operation.
-- The executor copies the proposed answer locally and charges nothing.
SELECT s.owner, l.proof, s.step_key, 'seal', '', '', s.result,
       '{}'::jsonb, false, NULL::jsonb
FROM sealable s JOIN live l USING (owner);

CREATE INDEX wanted_idx ON wanted (owner, resource);

-- Each resource admits one operation at a time. Only its owner can
-- change a hold. Permanent results and definitive commit refusals are
-- terminal. A failed replacement leaves the previous receipt available.
CREATE VIEW differences AS
SELECT w.*, a.target AS previous, CASE WHEN a.target IS NOT NULL THEN a.result END AS receipt,
       a.since_ms AS held_since,
       CASE WHEN w.kind = 'promote' THEN a.operation END AS receipt_operation,
       a.allocation AS prior_allocation
FROM wanted w
LEFT JOIN resource_heads h USING (resource)
LEFT JOIN confirmed a USING (resource)
WHERE h.operation IS NULL OR (
    h.settlement IS NOT NULL AND (
        w.kind IN ('observe', 'promote')
        OR (
            w.kind IN ('maintain', 'commit') AND h.kind = 'maintain'
            AND NOT EXISTS (
                SELECT 1 FROM current_refusals f
                WHERE (w.allocation IS NULL OR w.kind <> 'maintain')
                  AND f.resource = w.resource AND f.kind = w.kind AND f.owner = w.owner
                  AND f.target IS NOT DISTINCT FROM w.target
            )
            AND (
                a.target IS NULL
                OR (a.kind = 'maintain' AND w.kind = 'maintain' AND w.owner = a.owner
                    AND w.target IS DISTINCT FROM a.target AND (w.target IS NULL OR w.can_update))
            )
        )
    )
);

-- Expand a request into independently metered lanes. A lane has one
-- budget, one partition and one maximum charge. The key includes the lane
-- even when both kinds of work use the same named budget.
CREATE VIEW requested_charges AS
SELECT d.owner, d.resource, q.key AS lane,
       q.value->>0 AS budget, q.value->>1 AS bucket, (q.value->>2)::bigint AS units,
       jsonb_build_array(q.key, q.value->>0, q.value->>1)::text AS k
FROM differences d, jsonb_each(d.quotes) q;

-- Quote the absolute ceiling at this pin. Missing limits fail closed.
-- Cumulative totals stay monotone across expiry, refunds and checkpoints.
CREATE VIEW capacity_checks AS
SELECT c.owner, c.resource,
       bool_and(l.capacity IS NOT NULL AND coalesce(u.used, 0) + c.units <= l.capacity) AS fits,
       jsonb_object_agg(c.k, jsonb_build_array(
           c.units, coalesce(t.total, 0) + l.capacity - coalesce(u.used, 0)
       )) AS debits
FROM requested_charges c
LEFT JOIN limits l USING (budget)
LEFT JOIN budget_usage u USING (lane, budget, bucket)
LEFT JOIN admitted_totals t USING (k)
GROUP BY c.owner, c.resource;

-- Capacity fields are registered against the same keyed projections as
-- workflow reads. Nulls, ambiguous rows, invalid limits and unavailable
-- sources cannot authorize either an increase or a terminal refusal.
CREATE VIEW capacity_inputs AS
SELECT c.prefix || i.k AS k,
       jsonb_build_array(i.payload::jsonb->c.field,
           CASE WHEN c.price_field IS NULL THEN '1'::jsonb
                ELSE i.payload::jsonb->c.price_field END)::text AS supply
FROM grouped_inputs i JOIN capacities c USING (source)
WHERE c.field IS NOT NULL AND NOT i.invalid AND i.k <> ''
  AND NOT EXISTS (SELECT 1 FROM blocked_sources b WHERE b.source = i.source)
  AND jsonb_typeof(i.payload::jsonb->c.field) = 'number'
  AND (i.payload::jsonb->>c.field) ~ '^[0-9]+$'
  AND (c.price_field IS NULL OR (
      jsonb_typeof(i.payload::jsonb->c.price_field) = 'number'
      AND (i.payload::jsonb->>c.price_field) ~ '^[1-9][0-9]*$'
  ));

-- An application projects at most one eligible row per admission. Capture
-- the exact payload, including any application provenance. Unknown labels,
-- duplicate keys and unavailable views cannot authorize a transition.
CREATE VIEW eligible_resolutions AS
SELECT f.ticket, f.k, f.epoch, f.body, i.payload::jsonb AS resolution,
       i.payload::jsonb->>'outcome' = f.body->>'accept' AS accepted
FROM final_bindings f JOIN grouped_inputs i
    ON i.source = f.source AND i.k = f.ticket
WHERE f.status = 'pending' AND NOT i.invalid
  AND NOT EXISTS (SELECT 1 FROM blocked_sources b WHERE b.source = i.source)
  AND jsonb_typeof(i.payload::jsonb->'outcome') = 'string'
  AND (i.payload::jsonb->>'outcome' = f.body->>'accept'
       OR f.body->'release'->>(i.payload::jsonb->>'outcome') IS NOT NULL);

-- A resolution carries the complete replacement and its signed changes.
-- The registered condition freezes all the authority needed to settle.
-- No live price check is needed to honor an already admitted hold.
CREATE VIEW resolution_adjustments AS
SELECT r.ticket, jsonb_object_agg(leg.key, jsonb_build_array(
           CASE WHEN r.accepted THEN (leg.value->>0)::numeric ELSE 0 END,
           NULL::numeric, -(leg.value->>1)::numeric
       )) AS adjustments
FROM eligible_resolutions r, jsonb_each(r.body->'changes') leg
GROUP BY r.ticket;

-- One progress frontier orders the raw inputs and proposals. Each
-- synthetic ticket starts with ! so that relaying a version cannot
-- generate another input. The value witnesses changes, including ABA.
CREATE VIEW native_inputs AS
SELECT 'ticket'::text AS kind, ticket AS k, NULL::text AS val
FROM submitted WHERE left(ticket, 1) <> '!'
UNION ALL
SELECT 'limit', k, supply FROM capacity_inputs
UNION ALL
-- Length framing keeps even absent guards reproducible by the runtime.
SELECT 'input', length(i.source)::text || ':' || i.source || i.k,
       CASE WHEN i.invalid THEN 'invalid' ELSE i.payload END
FROM grouped_inputs i JOIN guarded_sources USING (source)
UNION ALL
SELECT 'blocked', source, 'blocked'
FROM blocked_sources JOIN guarded_sources USING (source)
UNION ALL
-- A trusted positive projection can only replace its own pending version.
-- Preserve the admission identity and provenance, dropping unused outcomes.
SELECT 'resolution', r.ticket, jsonb_build_object(
    'key', r.k, 'version', r.epoch, 'adjustments', coalesce(a.adjustments, '{}'::jsonb),
    'body', jsonb_build_object(
        'owner', r.body->>'owner', 'workflow', r.body->>'workflow', 'key', r.body->>'key',
        'request', r.body->>'request', 'source', r.body->>'source',
        'admission_id', r.ticket, 'admitted_at', r.epoch, 'resolution', r.resolution,
        'status', CASE WHEN r.accepted THEN 'accepted' ELSE 'released' END,
        'encoded', CASE WHEN r.accepted THEN r.body->>'encoded'
                        ELSE r.body->'release'->>(r.resolution->>'outcome') END
    )::text
)::text
FROM eligible_resolutions r LEFT JOIN resolution_adjustments a USING (ticket);

CREATE DEFAULT INDEX ON native_inputs;

-- A purchase may start only after a matching, permanent acquisition.
-- Its immutable target and subkey are shared with exactly one policy.
-- A promotion retains the underlying receipt but has its own commit time.
CREATE VIEW acquisitions AS
SELECT b.provider, a.subkey, a.target, a.allocation, a.settled_at
FROM applications b JOIN confirmed a ON a.action = b.allocation
WHERE a.kind IN ('commit', 'promote');

-- The sample head stores the start pin of the last successful read.
-- A settlement after that pin may have overlapped the observation.
-- Keep its charge until a read starts after the settlement. A definitive
-- refusal also retires the allocation once the balance is refreshed.
-- Skips never reached the provider and authorize no release.
CREATE VIEW pending_applications AS
SELECT i.key AS k, sum(i.value::numeric) AS units,
       bool_or(p.settlement IS NULL) AS busy,
       bool_or(p.epoch <= coalesce(h.epoch, 0)) AS overlap
FROM acquisitions a
JOIN operations p ON p.action = a.provider AND p.kind = 'commit'
    AND p.subkey = a.subkey AND p.target = a.target AND p.epoch > a.settled_at
CROSS JOIN LATERAL jsonb_each(a.allocation) i
LEFT JOIN heads h ON h.scope = 'sample' AND h.k = i.key
WHERE p.status IS DISTINCT FROM 'skipped'
  AND (p.settlement IS NULL OR p.settled_at >
       coalesce((CASE WHEN h.scope = 'sample' THEN h.val END)::bigint, 0))
GROUP BY i.key;

CREATE INDEX pending_applications_key ON pending_applications (k);

-- Every sample writes the ordinary limit key. A stale allocation quote
-- therefore loses even across equal quantities and checkpoint replacement.
-- A failed read stores an unavailable limit and leaves the sample pin alone.
CREATE VIEW reported_limits AS
SELECT h.k, h.epoch, c.source, c.field, c.price_field, o.ttl_ms,
       CASE WHEN h.scope = 'limit' THEN nullif(h.val, 'null') END AS amount
FROM heads h JOIN capacities c ON left(h.k, length(c.prefix)) = c.prefix
LEFT JOIN observation_limits o ON c.field IS NULL AND o.provider = c.source
WHERE h.scope = 'limit';

-- If delivery could have started before the sample was published, the
-- observation might already include that debit. Withhold both admission
-- and permanent denial until a clean read. Unrelated keys remain usable.
CREATE VIEW usable_limits AS
SELECT k, amount FROM reported_limits WHERE field IS NOT NULL
UNION ALL
SELECT r.k, r.amount FROM reported_limits r
LEFT JOIN pending_applications p USING (k)
WHERE r.field IS NULL AND p.overlap IS NOT TRUE
  AND mz_now() < (r.epoch + r.ttl_ms)::mz_timestamp;

-- Only live units reprice. Fixed holds keep their admission value until
-- resolution. Missing supply blocks increases but never a release.
CREATE VIEW capacity_balances AS
WITH inputs AS (
    SELECT r.k, (u.amount::jsonb->>0)::numeric AS supply,
           CASE WHEN r.price_field IS NULL THEN 1
                ELSE (u.amount::jsonb->>1)::numeric END AS price,
           coalesce(t.total, 0) AS total, coalesce(t.held, 0) AS held
    FROM reported_limits r LEFT JOIN usable_limits u USING (k)
    LEFT JOIN admitted_totals t USING (k)
), valued AS (
    SELECT *, held + CASE WHEN total = 0 THEN 0 ELSE total * price END AS used
    FROM inputs
)
SELECT *, supply - used AS available FROM valued;

CREATE INDEX capacity_balance_key ON capacity_balances (k);

CREATE VIEW capacity_usage AS
SELECT c.source, c.field, substring(b.k FROM length(c.prefix) + 1) AS partition_key,
       b.supply, b.used, b.available
FROM capacity_balances b JOIN capacities c ON left(b.k, length(c.prefix)) = c.prefix;

CREATE INDEX capacity_usage_key ON capacity_usage (source, field, partition_key);

-- A local action has no later provider gate. Protect the whole current
-- proof, including driver withdrawal, absent reads, readiness, helpers,
-- active loop members and the receipts used in the decision. A sibling
-- still awaiting a receipt need not invalidate an independent action.
CREATE VIEW allocation_guards AS
WITH local_owners AS (
    SELECT DISTINCT owner FROM differences WHERE allocation IS NOT NULL
), evidence AS (
    SELECT m.owner, m.eid FROM members m JOIN local_owners USING (owner)
), inputs_used AS (
    SELECT l.owner, d.source, l.row_key AS k
    FROM latest l JOIN local_owners USING (owner) JOIN drivers d USING (workflow)
    UNION
    SELECT e.owner, r.source, r.k
    FROM evidence e JOIN reads_by_node r USING (eid)
), guards AS (
    SELECT owner, 'input'::text AS scope, length(source)::text || ':' || source || k AS k
    FROM inputs_used WHERE left(source, 1) <> '@'
    UNION
    SELECT owner, 'blocked', source FROM inputs_used WHERE left(source, 1) <> '@'
    UNION
    -- Final outputs have a stable business key even before publication.
    SELECT owner, 'final', substring(source FROM 2) || ':' || k
    FROM inputs_used WHERE left(source, 1) = '@'
    UNION
    SELECT e.owner, 'resource', r.resource
    FROM evidence e JOIN receipts_by_node w USING (eid)
    JOIN effect_results r USING (operation)
    UNION
    SELECT e.owner, 'resource', o.fingerprint
    FROM evidence e JOIN observations_by_node o USING (eid)
    WHERE o.expected IS NOT NULL
)
SELECT owner, jsonb_agg(jsonb_build_array(scope, k)) AS guards
FROM guards GROUP BY owner;

-- Only trusted positive requirements are stored on a declaration.
-- Subtract the confirmed target on replacement or cleanup. A promotion
-- has zero net change. A saga can reverse only its own exact acquisition,
-- through a separately keyed, permanent compensation.
CREATE VIEW allocation_legs AS
SELECT owner, resource, k, sum(delta) AS delta
FROM (
    SELECT d.owner, d.resource, i.key AS k, i.value::numeric AS delta
    FROM differences d, jsonb_each(d.allocation) i
    UNION ALL
    SELECT d.owner, d.resource, i.key, -i.value::numeric
    FROM differences d, jsonb_each(d.prior_allocation) i
    WHERE d.allocation IS NOT NULL
    UNION ALL
    SELECT d.owner, d.resource, i.key, -i.value::numeric
    FROM differences d JOIN confirmed a
      ON a.operation = d.subkey AND a.owner = d.owner,
      jsonb_each(a.allocation) i
    WHERE d.allocation = '{}'::jsonb AND d.action = a.action || '$compensate'
      AND a.kind = 'commit' AND d.target::jsonb->>'target' = a.target
      AND d.target::jsonb->>'receipt' = a.result
) legs GROUP BY owner, resource, k;

-- A positive request discovers its own partition. A settled purchase
-- keeps the refresh alive even after withdrawal of the workflow driver.
-- No polling of idle partitions is needed. Waiting holds retry at expiry.
CREATE VIEW sample_due AS
WITH needed AS (
    SELECT k FROM allocation_legs WHERE delta > 0
    UNION
    SELECT k FROM pending_applications
)
SELECT n.k, c.source AS provider, substring(n.k FROM length(c.prefix)+1) AS partition_key,
       coalesce(p.units, 0) AS units, r.epoch AS generation,
       CASE WHEN r.epoch IS NULL THEN 0
            WHEN p.k IS NOT NULL AND r.amount IS NOT NULL THEN 0
            ELSE r.epoch + r.ttl_ms END AS due
FROM needed n JOIN capacities c ON left(n.k, length(c.prefix)) = c.prefix
LEFT JOIN pending_applications p USING (k)
LEFT JOIN reported_limits r USING (k)
WHERE c.field IS NULL AND p.busy IS NOT TRUE;

CREATE VIEW samples AS
SELECT * FROM sample_due WHERE mz_now() >= due::mz_timestamp;

CREATE INDEX samples_key ON samples (k);

-- On first demand publish a shortage explicitly. A refused hold wakes
-- only if all positive increases fit. Another writer can still win at
-- the same timestamp. The recursive resolver makes that final decision.
CREATE VIEW allocation_checks AS
SELECT owner, resource,
       bool_and(delta <= 0 OR supply IS NOT NULL) AS known,
       bool_and(delta <= 0 OR coalesce(delta * price <= available, false)) AS fits,
       jsonb_object_agg(k, jsonb_build_array(delta,
           CASE WHEN delta > 0 THEN supply END, 0, price)) AS debits
FROM allocation_legs LEFT JOIN capacity_balances USING (k)
GROUP BY owner, resource;

-- Local and remote actions share ownership, dispatch and receipt lookup.
-- A local reservation includes the authorization guards at this exact pin.
CREATE VIEW ready AS
SELECT d.*, c.debits, g.guards
FROM differences d
JOIN allocation_checks c USING (owner, resource)
JOIN allocation_guards g USING (owner)
WHERE c.known AND (
    c.fits OR NOT EXISTS (
        SELECT 1 FROM current_refusals f
        WHERE f.resource = d.resource AND f.owner = d.owner
          AND f.kind = d.kind AND f.target = d.target
    )
)
UNION ALL
SELECT d.*, coalesce(c.debits, '{}'::jsonb), NULL::jsonb
FROM differences d LEFT JOIN capacity_checks c USING (owner, resource)
WHERE d.allocation IS NULL AND (c.fits OR d.quotes = '{}'::jsonb)
  AND (d.kind <> 'commit'
       OR NOT EXISTS (SELECT 1 FROM applications b WHERE b.provider = d.action)
       OR EXISTS (
           SELECT 1 FROM acquisitions a WHERE a.provider = d.action
             AND a.subkey = d.subkey AND a.target = d.target
       ));

CREATE INDEX ready_idx ON ready (owner, resource);

-- One positive outbox update per closed reservation. The dispatcher reads
-- the exact operation again immediately before sending. Stale authority
-- produces a skipped settlement, including when an external TTL expires.
-- SQL NULL means a provider is required. Even a sealed JSON null is text.
-- At most one lane measures the actual usage reported by that provider.
CREATE VIEW delivery AS
SELECT o.*,
       CASE o.kind WHEN 'seal' THEN o.target WHEN 'promote' THEN o.receipt END AS local_value,
       (coalesce(o.quotes->'provider', o.quotes->'cleanup')->>2)::bigint AS max_usage,
       EXISTS (
           SELECT 1 FROM wanted w
           WHERE w.proof = o.proof AND w.resource = o.resource
             AND w.owner = o.owner AND w.kind = o.kind
             AND w.target IS NOT DISTINCT FROM o.target
       ) AS authorized
FROM operations o WHERE o.settlement IS NULL;

CREATE INDEX delivery_idx ON delivery (operation);

CREATE VIEW hints AS
SELECT 'evaluate'::text AS kind, owner, ''::text AS resource FROM work
UNION ALL
SELECT 'reserve', owner, resource FROM ready;

CREATE INDEX hints_idx ON hints (owner, resource);

-- An eligibility row can remain unchanged after a loss, a stale proof,
-- or a detached child repair. Change its subscription identity on closure
-- so a worker never has to wait for a verdict or hold an owner lock.
-- Dropping a historical token can cause a harmless extra indexed probe.
CREATE VIEW attempts_by_hint AS
SELECT DISTINCT ON (kind, owner, resource) kind, owner, resource, ticket
FROM (
    SELECT 'evaluate'::text AS kind, val::jsonb->0->>'owner' AS owner,
           ''::text AS resource, ticket, epoch
    FROM ordered_accesses WHERE scope = 'nodes'
    UNION ALL
    -- Direct publication writes no nodes. Losing a page must renew
    -- the same owner's hint even if its driver has not changed.
    SELECT 'evaluate', (CASE WHEN scope = 'final' THEN val END)::jsonb->>'owner', '', ticket, epoch
    FROM ordered_accesses WHERE scope = 'final' AND writes AND left(ticket, 1) <> '!'
    UNION ALL
    SELECT 'reserve', val::jsonb->>'owner', val::jsonb->>'resource', ticket, epoch
    FROM ordered_accesses WHERE scope = 'reserve'
) issued
ORDER BY kind, owner, resource, epoch DESC, ticket DESC;

-- An open operation enters exactly once. Authorization can change while
-- queued but cannot produce a second delivery notification. Never join a
-- provider notification to the changing attempt token.
CREATE VIEW dispatch AS
SELECT kind, owner, resource, ticket
FROM hints LEFT JOIN attempts_by_hint USING (kind, owner, resource)
UNION ALL
SELECT 'deliver', owner, resource, operation
FROM operations WHERE settlement IS NULL
UNION ALL
-- A changed generation can require another read even when the first
-- response published during a delivery interval.
SELECT 'sample', provider, k, generation::text FROM samples;

CREATE INDEX dispatch_idx ON dispatch (owner);

CREATE VIEW operation_history AS
SELECT *, epoch AS started_ms FROM operations WHERE kind IN ('commit', 'maintain', 'promote');

CREATE INDEX history_idx ON operation_history (owner);
