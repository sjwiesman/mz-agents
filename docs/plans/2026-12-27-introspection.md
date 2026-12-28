# Introspection for Materialized agents

**Proposal for the DDIR branch.** The [current reference](../introspection.md) describes what exists. This design assumes a fresh alpha installation. It changes the SQL contract and keeps scheduling, correctness and policy in DDIR.

**Implementation status.** The first release publishes capacity, progress, slots, queues and assignment lifecycles. The [reference](../introspection.md#worker-capacity-and-progress) describes the installed schema. Service facts carry the chosen resource, owner, handler and verb directly until stable request identities exist. Processes derive from registered slots. The remaining owner, ledger and business projections and external controller are design proposals.

## Recommendation

Publish the scheduler's **unassigned eligible jobs**, the **assignments occupying slots**, the **slots and processes that can accept work**, and **how far the publication is complete**. Those four facts support a first scaler. Add bounded assignment history to distinguish useful throughput from churn. Explain blocked work separately. Let Materialize join the facts into operator views.

For example, at a desk with eight workers, an operator sees 100 unfilled orders. If 99 are waiting for stock and one is running, adding workers buys nothing. If 92 distinct evaluations are queued behind eight busy workers, add capacity. If 99 owners want the same service resource, only one service job can run. If the listener stopped a minute ago, freeze scaling and alert. Each case should produce a different SQL result.

## Audit before the first release

I ran the [quote workflow](../../tests/ddir/test_quote.py) in a scratch Materialize database with one worker. Before starting it I added B and C beside A17, then held the first worker job before evaluation. All three drivers were ready. During the hold there were **zero** rows in each of `waiting_requests`, `failures` and `workflow_outputs`. After release the answers were 12, 8 and 4. Before maintenance the mirror contained one worker count and **six** answer rows, matching live and standing text for each key. This is a visibility and storage example, not a throughput measurement.

| Existing signal | What is missing or duplicated | Decision this affects |
| --- | --- | --- |
| `sessions`, latest `mirror.epoch` | First worker claim and last change give no proof of progress. Idle and dead look alike. A later activation can be visible before DDIR consumes it | Freeze a controller on stale data, diagnose source or runtime lag |
| `builds.workers` | Slots share sockets. No process, cap, draining, busy, isolation or join rejection information | Count usable capacity, choose a build to grow, explain failed scale-out |
| `waiting_requests` | Fans out by reason and rival owner. Omits evaluations and lookups. Place can include deferral. Worker waits overlap scheduler demand | Count exactly the jobs an extra worker could run and their age |
| `workflow_outputs`, `decision_status` | Same value often crosses twice. Last completed and valid are distinct facts. Neither covers first execution, timers, blocked reads or repair causes | Separate stale answers from missing drivers, find what will unblock an owner |
| `failures`, `retries` | Only current representative failures and operator requests. Missing transient losses, backoff, isolation, rejected replies and build attribution | Investigate bad releases and retry storms before parking |
| `delivery_log`, `operation_history`, `confirmed`, `answer_heads`, `unknown_outcomes` | `epoch = started_ms`. Repeated identity and targets on resolution. No general assignment link, authorization time, settlement path, next inquiry, usage or expiry. Local outcomes look like network activity | Diagnose slow providers, expired observations, unknowns and rate limits |
| `final_bindings`, `review_releases`, `pending_decisions`, `final_outputs` | Admission facts repeated by member and repacked into JSON. Direct shortage indistinguishable from success without application semantics. Timeout inferred from missing proof | Audit one decision across many keys, route overdue reviews, distinguish declines from errors |
| `balances`, `pool_balances`, `counter_values` | Account strings, partial inventory, missing prices and sampled limits hide rows. No way to identify who holds capacity or when it may return | Decide whether to raise supply, wait for a window, repair an input or settle a review |
| Catalog, input projections and `obsolete` | Already expose declarations, source contents, control requests and cleanup debt. Cannot reliably reconstruct the engine's last cut or decode every relevant declaration from SQL | Retain these, expose only additional dimensions that consumers actually join |

Views of one fact are usually valuable. The four delivery projections do not imply four writes. Likewise, an indexed JSON projection can justify its storage if reads need it. Remove duplicate **publications** first. Keep an exact application encoding once and parse it for SQL consumers. Split keys, control enums, measures and times into typed columns. No generic metrics map, free-text reason parsing or required joins on concatenated strings.

## Row conventions

Use `mw` for application contracts and commands, `mw_introspection` for supported operational relations and `mw_internal` for version storage and input plumbing. The signatures below describe logical rows. Bold columns form the key in the operational tables. All operational keys implicitly start with `session` unless already shown. Include it in every join and history reference. A single database scopes deployments and authoritative business keys. IDs are opaque. Names, business keys and opaque IDs are text. Slot and process numbers, counts, ordinals and logical times are bigint, flags boolean. Timestamps ending in `_at` or `_through` below are source milliseconds. Nullable values mean inapplicable or unknown. Never encode absence with zero, empty text or a fabricated owner.

* An owner is a pair of workflow and driver key. A business key is workflow and result key. Keep both even when they usually agree. A page can bind multiple business keys.
* A scheduler job is exactly `Evaluate(owner)` or `Service(resource)`. A service can change its chosen owner without losing its queue age. A request is one applicant for admission. One request can have several blockers. A job can have many attempts.
* An assignment is `(slot, assigned_at)`, the existing [wire identity](../protocol.md). A receipt operation is a logical action. Multiple assignments may investigate it. A local operation may have none. Never equate operation, assignment, admission and request IDs.
* Publish changes at the cut that caused them. Keep an explicit start for continuous states. A new reason does not reset a request's arrival time. Consumers derive elapsed time from a common watermark. Avoid updating every row on each tick.

## First release — safe scaling inputs

### Liveness and capacity

| Relation and key | Other columns | Producer and use |
| --- | --- | --- |
| `runtimes` (**session**) | `slot_limit` | Listener boot, before any worker. Hard ceiling per build from `--workers`. Keep the existing first-worker claim separate so a cold start is observable |
| `progress` (**session**) | `sample_no, received_through, published_through, activation_n` | Latest ordered progress sample. Compare closed subscription time with publication to locate lag. Compare the applied activation ordinal with the requested one to avoid scaling across a rollout |
| `processes` (**process**) | `connected_at` | One live shared connection, runtime process number, not OS PID. Group slots for failure and removal. Use age to identify churn |
| `slots` (**slot**) | `process, fingerprint, joined_at, draining_at` | One admitted worker until final departure. Nullable drain time immediately removes it from new work. Count by build and process. Join age reveals replacement loops inside a stable process |
| `isolation` (**process**) | `phase` | Scheduler reserves a process for a lone job or runs one there. Exclude its otherwise free siblings from ordinary capacity |
| `worker_events` (**event_id**) | `at_ms, process, slot, fingerprint, cause` | Bounded lifecycle exceptions and exits. One row per rejected hello, individual exit or whole connection loss, never one crash per sibling. Nullable slot/build for early rejects or shared loss. Distinguish full, undeployed, incompatible, timed out, graceful and disconnected |

Use the slot's fingerprint because the listener admits individual hellos. Avoid assuming every process contains one build. Preserve lifecycle intervals internally for the history window so past assignments still resolve to their process and build. For a rejected hello use the claimed fingerprint only when it is a known deployment. Expose finite cause codes, never raw frames.

The progress sample needs an ordered barrier **after** the last publication through a cut, even with no deltas. Emit at a bounded cadence, initially every five seconds of source progress, and immediately at bootstrap and activation. Use `F - 1` for a subscription frontier F. Record only the closed input actually observed at the barrier. Commit the marker through the same ordered writer. Advance `published_through` only when all advertised rows are visible. The result is a lower bound. If exposing newer changes between samples, also move that bound with each complete publication so ages cannot run backward. A new activation and the queue it affects must become visible together. Carry the activation ordinal over the subscription, including rollback to an earlier fingerprint.

Compare the bound against database time even if no sample ever changes. A stopped writer cannot publish its own outage. A stale sample proves stale visibility, not the failing component. If both bounds stop advancing, check subscription progress and the writer independently. A growing received-to-published gap points at backlog after ingestion. Use listener logs and independent process health for finer diagnosis. Keep sampling outside application inputs and avoid generating an unbounded write/progress loop. A boot ID without a closed initial snapshot has no usable sample. With no unique fresh runtime or an unexpected session change, stop acting until the deployment controller confirms the intended session.

### Eligible work and attempts

| Relation and key | Other columns | Producer and use |
| --- | --- | --- |
| `evaluation_queue` (**workflow, driver_key**) | `function, eligible_at, alone` | One unassigned evaluation per owner. Identify the root or helper to diagnose a hotspot, measure continuous queue age and separate isolated demand |
| `service_queue` (**resource**) | `request_id, eligible_at, alone` | One unassigned service, including sampling, lookup and resend. Join the current chosen applicant for handler and owner. Count resources before joining |
| `assignments` (**slot, assigned_at**) | `eligible_at, alone` | One start per placement including immediate matches. Pin, occupied slot time, queue delay and whether the assignment needs a process to itself |
| `evaluation_attempts` (**slot, assigned_at**) | `workflow, driver_key, function` | Which owner and computation occupied the slot. Distinguish helper repair from root load |
| `service_attempts` (**slot, assigned_at**) | `request_id` | Chosen service at assignment, fixed even when the offer changes. Identify a provider hotspot without copying targets |
| `authorizations` (**slot, assigned_at**) | `checked_at, disposition, event_id` | Separate waiting for a fresh fence from permission to send, skip or transfer. Link lookup/resend to the original operation. No operation for a skip |
| `finishes` (**slot, assigned_at**) | `ended_at, outcome` | Release time and one terminal assignment disposition. Separate useful service from failed attempts and compute recent rates |

Source the two queues from [assignment.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) at **line minus matched**, with age from line and isolation from [blame](../../packages/runtime/src/mz_workflows_runtime/ddp/program/blame.ddp). Use [ready_calls](../../packages/runtime/src/mz_workflows_runtime/ddp/program/calls.ddp) for the winning applicant. Pre-match demand includes jobs already assigned in this cut. Feedback variables alone describe the previous cut. Stamp starts from selected joined to line. Use held plus new assignments for occupancy checks. A job that loses eligibility leaves, even without starting. A retry re-enters at a new time. Record starts that never reached a worker as well as normal ones.

An assignment has exactly one subtype and at most one finish. `running` is starts anti-joined to finishes on the full key. Derive phases by joining [dispatch](../../packages/runtime/src/mz_workflows_runtime/ddp/program/dispatch.ddp) and lease facts. Expose `leases(slot, assigned_at, lease_due_at)` keyed by assignment so operators can locate the oldest pin and distinguish an overdue worker from a service still waiting for authorization. Evaluation leases begin at assignment, service leases at command authorization. A grant does not prove network delivery.

Use finite outcomes. Evaluations distinguish accepted, invalid stream, lost, timed out and raised. Accepted can include suspension or a proposal later rejected. Track that distinction on the owner or admission. Services distinguish result, refusal, unknown, retryable, no answer, skipped, transferred and unsent. Classify sample failures explicitly. Preserve the actual fate separately in worker events when a connection loss leaves an unknown action. A later manual settlement never extends the original slot occupancy.

### One row for the controller

This example uses the **proposed** relations. Run it with `mw_introspection` on the search path. `mw.activations` retains its current columns. Aggregate demand and capacity independently to avoid multiplying jobs by workers. Start from progress so an empty queue and zero workers still produce a row. An empty result is **unknown**. A controller must also check freshness, runtime identity and the latest requested activation.

```sql
WITH active AS (
    SELECT p.session, p.sample_no, p.published_through, p.received_through,
           p.activation_n, a.fingerprint, r.slot_limit
    FROM progress p JOIN runtimes r USING (session)
    JOIN mw.activations a ON a.n = p.activation_n
    WHERE a.n = (SELECT max(n) FROM mw.activations)
), jobs AS (
    SELECT session, eligible_at, alone FROM evaluation_queue
    UNION ALL
    SELECT session, eligible_at, alone FROM service_queue
), backlog AS (
    SELECT session, count(*) FILTER (WHERE NOT alone) AS queued,
           min(eligible_at) FILTER (WHERE NOT alone) AS oldest,
           count(*) FILTER (WHERE alone) AS isolated_queue
    FROM jobs GROUP BY session
), running AS (
    SELECT a.session, a.slot
    FROM assignments a LEFT JOIN finishes f USING (session, slot, assigned_at)
    WHERE f.ended_at IS NULL
), capacity AS (
    SELECT s.session, s.fingerprint, count(*) AS admitted,
           count(*) FILTER (WHERE i.process IS NULL AND b.slot IS NULL) AS free,
           count(*) FILTER (WHERE i.process IS NULL AND b.slot IS NOT NULL) AS busy
    FROM slots s
    LEFT JOIN isolation i USING (session, process)
    LEFT JOIN running b USING (session, slot)
    WHERE s.draining_at IS NULL
    GROUP BY s.session, s.fingerprint
)
SELECT a.*, coalesce(c.admitted, 0) AS admitted, coalesce(c.free, 0) AS free,
       coalesce(c.busy, 0) AS busy, coalesce(q.queued, 0) AS queued,
       a.published_through - q.oldest AS oldest_wait_ms,
       coalesce(q.isolated_queue, 0) AS isolated_queue
FROM active a LEFT JOIN capacity c USING (session, fingerprint)
LEFT JOIN backlog q USING (session);
```

`admitted` counts open active slots against the build cap. `busy + free` counts ordinary capacity. The difference is withheld for isolation. Monitor drains and inactive slots separately. A process being reserved may still be finishing ordinary work. Use **all** running assignments when deciding if a particular process is safe to remove.

I checked this query against synthetic rows in a scratch Materialize database. With no slots it returned a row both for an empty queue and for three ordinary jobs plus one isolated job. With a drain, a reserved process, a reused slot and a standby build it returned three admitted slots, one free and one busy for ordinary work. A pending activation suppressed the row. Applying the activation counted only the new build's slot. This checks the SQL shape. The installed capacity view uses the same calculation. Exercising a real controller remains implementation work.

### Scaling policy outside the runtime

1. **Gate on evidence.** Read a single snapshot. Reject missing, stale, regressing, conflicting or unconfirmed samples and pending switches. For example, poll every five seconds, freeze and alert after three missed intervals or comparable source lag. Use database time for freshness and distinct samples for persistence. Keep previous desired size on a query error. Never treat missing data as zero. Keep the listener running even with zero worker processes.
2. **Start from zero.** If a fresh queue is nonempty and the active build has no usable process, request one immediately, respecting the cap and pending starts. Activation itself normally requires a connected worker. Prewarm the next build separately. Do not scale it from the old queue.
3. **Grow on sustained eligible pressure.** An initial rule is two fresh samples with ordinary backlog, no ordinary free slots and oldest wait above the chosen SLO. Add at most one process per provisioning interval while learning throughput. Track launch requests outside Materialize to avoid doubling a slow rollout. A queue with persistent free slots calls for investigation of matching, isolation or stalled progress.
4. **Size from measured work when available.** For each comparable class (build, evaluation function or service handler), estimate mean occupied seconds per completed assignment from recent starts joined to finishes. Estimate offered jobs/s as starts plus change in queued jobs divided by elapsed seconds, i.e. net of withdrawals. Clip negative rates to zero. Use a longer window than typical service time and discard windows crossing activation. Sum `(rate + queued / drain_seconds) × mean_seconds` over ordinary classes and divide by target utilization. Round up to slots. Count retries as work but gate growth on error and skip rates. When samples are sparse, service is stalled or duration is censored by long running jobs, fall back to the bounded age rule and alert. A final decision count is a business throughput metric, never the service rate.
5. **Convert slots to processes.** For 12 jobs/s, 24 queued, a 12 s drain target, 0.4 s per job and 70% utilization, the estimate is eight ordinary slots. At four effective slots per process that is two ordinary processes. Account separately for processes running or reserved for isolation. A lone job needs a process, however many slots it has. Honor the scheduler's shared-work isolation limit and the per-build slot cap, including withheld slots. Use measured concurrency for CPU-bound handlers. Bound growth by operator cost limits and pause on rising provider throttling, mass losses or a saturated publication path. A balance wait, timer, review or unresolved action alone adds zero demand.
6. **Shrink slowly.** Require a sustained surplus, for example five minutes of fresh samples with no queued jobs, no pending starts and enough remaining capacity for recent load. Pick one wholly idle, unreserved process at a time. Respect other builds on that connection, deadlines and the minimum warm pool. Ask it to drain gracefully, allow for races with new assignments, and wait for departure. Never kill a busy process to hit a target. Scale to zero only with a verified wake path and an acceptable cold-start delay. A controller needs an external mapping from its replicas to connections for targeted removal. Without it, use graceful replica-count changes only. Add a stable deployment-provided replica ID at handshake only if targeted draining is required.

A surge in service wait with most time **before** authorization suggests slow source fences. A surge after grant could include worker, network, provider or reply fencing time. SQL cannot establish provider latency from these stamps. Use independent client tracing for that question. Similarly, do not resize Materialize clusters or DDIR threads based on worker queue depth alone.

## Explaining work and decisions

These relations answer operator questions that a queue cannot. Ship them in groups with the corresponding producers. Keep current facts available for as long as the condition holds. Preserve the command and application contracts that actually feed the runtime. Use SQL views for the former convenience shapes where still useful.

### Why hasn't this owner produced an answer?

| Relation and key | Other columns | Practical need |
| --- | --- | --- |
| `owners` (**workflow, driver_key**) | `present_since` | Inventory known drivers even before the first answer. Count outstanding owners without scanning payloads or joining a newer application snapshot |
| `source_blocks` (**source, cause**) | `since` | Distinguish a readiness outage from a NULL key. Split the current input marker so both causes can co-exist |
| `duplicate_keys` (**source, key**) | `copies, since` | Identify the rows to repair when one key is ambiguous, including identical duplicates |
| `dependencies` (**blocker_id**) | `workflow, driver_key, function, cause, since` | Identify the current obstructing site, including first-result waits, collisions, stale dependencies, child repair, sleep and receipt waits. Keep independent blockers separately |
| `blocked_reads` (**blocker_id**) | `source, key` | Join a blocked read to an input issue or upstream workflow key |
| `blocked_calls` (**blocker_id**) | `resource` | Trace a missing receipt to contention, a running service or an unknown action even when another owner won the resource |
| `wakeups` (**blocker_id**) | `due_at` | Show a deliberate sleep and when to have warm capacity. No per-tick countdown |
| `evaluation_retries` (**workflow, driver_key**) and `service_retries` (**resource**) | `own_losses, process_losses, next_at` | Distinguish transient retry backoff from exhausted attempts and explain isolation. |
| `failures` (**failure_id**) | `workflow, driver_key, kind, name, since, reason_code, resource, slot, assigned_at` | Each current failure independently addressable, even two calls of one function with different arguments. Link to a resource or causative assignment when known |
| `failure_details` (**failure_id**) | `args, reason` | Preserve existing restricted troubleshooting detail for an operator. Do not expose it to a scaler |

Derive owner presence from [inputs](../../packages/runtime/src/mz_workflows_runtime/ddp/program/inputs.ddp), preserve ambiguity and the engine's withdrawal rules. Unknown keys during a source outage cannot be enumerated. Report that outage even with no owners. Use [graph](../../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) and receipt evidence to publish the **current blocking edges**, excluding successful reads, full proofs and node arguments. For a child edge add the child's function or upstream owner key when required to follow it. Give each blocker a session-unique ID stable for the continuous obstruction. A service or undo can outlive its driver. Do not require a matching current owner to show a failure or operation.

Expose an owner detail view by joining queues, running assignments, current value validity, dependencies, waits, failures and open reviews. Aggregate each one-to-many side first or return separate reason rows. Never force an owner to have one status. A valid answer can coexist with a refused undo, and one owner can have several provider calls. Alert on sustained absence of a first result or invalidity beyond an application deadline, grouping by blocker. Compare loss and invalid-stream rates by assignment build. Do not count expected business refusals as runtime faults.

### What can change a request's fate?

| Relation and key | Other columns | Practical need |
| --- | --- | --- |
| `requests` (**request_id**) | `kind, workflow, driver_key, arrived_at, priority_at, deadline_at` | One application for a decision, allocation or service. Separate actual age, ordering and expiration. Optional owner for internal sampling |
| `resource_requests` (**request_id**) | `resource, verb, handler, action_key, prior_operation` | Resolve a service or allocation to its contended resource and handler. Explicit observe, maintain, undo, commit, promote, sample, lookup or resend. Identify which unknown prompted a follow-up |
| `request_blocks` (**request_id, subject_id**) | `reason, since` | One subject ID per distinct (reason, subject) within a request, including a constant condition. Preserve balance, field, missing and constant failures. Derive worker pressure from queues. Show resource contention separately from admission limits |
| `account_blocks` (**request_id, subject_id**) | `account_id, needs` | Which balance failed and how much was requested, including a zero-quantity probe |
| `field_blocks` (**request_id, subject_id**) | `source, key, field` | Identify a missing or failing live field without splitting a string. Use account references for missing sampled counts |
| `accounts` (**account_id**) | `name, key, undo` | Unique tuple for represented partitions, including waiting-only keys. Separate undo room from ordinary supply |
| `account_measures` (**account_id, measure**) | `amount` | Retain the current sparse used, held, dynamic limit and price facts. A single changing price must not rewrite every wait |
| `review_holds` (**admission_id, account_id**) and `call_holds` (**slot, assigned_at, account_id**) | `amount` | Attribute positive temporary ledger holds to a review or running assignment. Explain why room is consumed without double counting held in used |
| `expirations` (**account_id, expires_at, rate_ref**) | `units` | Windowed postings due to age out, so a controller can wait for supply instead of adding workers. Group by rate so distinct prices remain separate |
| `stock_state` (**account_id**) | `state, measured_at, expires_at` | Distinguish failed, overlapping, expired, awaiting count and usable sampled stock. Read quantity from the limit measure |

Assign request IDs to continuous applicants. A change to a target can preserve ledger place. Give distinct versions of mutable terms immutable references for past attempts. A proposal ID groups page members. A service queue can switch applicants as the ledger changes. Neither switch creates two service jobs. Keep a typed reference to the selected request on each attempt. Expose a map of rivals by resource for explaining contention. Avoid exporting every pair of rivals. The scheduler alone decides who qualifies.

For example, join `request_blocks` to `account_blocks` on both request and subject, then to `accounts` and the SQL balance view by account. Join the largest blocked account to the union of review and call holds and then to the holder's review or running assignment. An account with no holders can still have committed usage. Window expirations describe scheduled unit changes, not a guarantee of future room. If a name or key changes price, value its units at query time. Publish no permanent per-entry ledger dump solely to reconcile aggregates.

Keep `mw.deployment`, `mw.activations`, typed build declarations, `mw.settlements` and `mw.retries`. Preserve the installed-artifact and operator validation paths. Add build-scoped mappings from workflow to driver and output source for dependency joins, and pool to limit source, price field or sampler for diagnosing missing supply. Use the **applied** build for runtime joins and expose the requested build separately. Avoid replicating payloads from `input_rows`. Classify a command as effective from a later transition. An inserted settlement alone is no proof of acceptance.

### Which answer, admission or operation did the business get?

Keep result values and review evidence in the application schema. Offer narrow metadata views without values for monitoring.

| Replace | Normalized facts | Use |
| --- | --- | --- |
| Live plus standing payloads | `reactive_values(workflow, driver_key, encoded, completed_at)` keyed by owner and `reactive_validity(workflow, driver_key, valid, changed_at)` keyed by owner | One last value, independent validity transitions. Derive live and status by joining. Preserve JSON null and equal-value revalidation without resending bytes |
| Binding JSON, ticket strings and repeated review terms | `admissions(admission_id, workflow, driver_key, admitted_at, verdict)`, `members(workflow, business_key, admission_id, encoded)` | One admission per proposal, one member per bound business key. Distinguish immediate grant, decline, deadline and review without inspecting results |
| Embedded alternatives and proof | `reviews(admission_id, source, accept_label, request, due_at)`, `alternatives(admission_id, label, encoded)`, `resolutions(admission_id, label, resolved_at, proof)` | One review, one row per release label, at most one resolution. Identify review age, deadline, winning vote or expiry. Join to derive inbox and terminal results |
| Repeated operation fields in the log | `operations(event_id, operation_id, resource, workflow, driver_key, verb, handler, action_key, origin, started_at)`, `operation_values(event_id, target, previous)` | One event identity per logical operation or promotion. Preserve the underlying receipt ID independently. Distinguish local, policy and external origins. Keep private values apart |
| Result and reason columns on each copy | `outcomes(event_id, recorded_at, status, via)`, `outcome_details(event_id, recorded_at, result, reason)` | One row per event and outcome time. Unknown then definitive is legal. Distinguish direct, manual, lookup and resend resolution. Derive open unknowns and latest successes |
| Implicit reuse or retry behavior | `observation_expiry(event_id, expires_at)`, `inquiries(event_id, mode, next_at)` | Explain refreshes and identify unknowns requiring manual investigation. No expiry row means no time limit. Do not assume the last observation is usable |
| Missing usage attribution | `call_usage(slot, assigned_at, estimate, reported)` | Reconcile metered provider work with a charged window. Distinguish absent report from explicit zero. Join the account through the applicable posting when linking usage to a particular budget |

For reactive values, publish completion time only on a real completion or replacement. Keep the prior value through invalidation and suspension. Clear both rows on authoritative withdrawal. Test that a live answer always equals the standing candidate at that cut before dropping the second payload. If this invariant fails, store distinct answer versions once and reference them by ID.

For reviewed decisions keep the proposed value on the member. An accepted result uses that value, a release uses the selected alternative. A timeout is an explicit expired resolution. Preserve the unique terminal value for each page member. Store a review's shared fields once. The original admission remains the join key after resolution. Keep historical proof and business outcomes for the application's required lifetime.

For operations, join authorizations on **event ID**. Preserve the provider's original idempotency identity on the event. Several inquiries can point to one event. A local promotion can share the receipt identity of the original hold. Never synthesize provider calls for a promotion, refusal by a rule or local allocation. Derive confirmed state by resource and successful start order, unresolved actions by event, and operation history by excluding observations. Preserve the [activation checks](../../packages/runtime/src/mz_workflows_runtime/upgrade.py) and the manual settlement join. Model calls and observations made by agents through the same machinery. Treat prompts, tool payloads and final `Run` values as application data. A generic workflow invocation does not reliably identify a model turn. Add a dedicated agent projection only when a consumer needs a typed stop reason or model usage unavailable from the application result or metered call.

## Publication cost, retention and rollout

**Write the minimum at each transition.** Keep [the existing ordered writer](../../packages/runtime/src/mz_workflows_runtime/listener.py) and append immutable typed versions behind current views. Use a session, natural key, cut and explicit deletion marker. For events with several occurrences at a cut add a deterministic ordinal. Coalesce replacement and withdrawal per key per cut. For a state that begins and ends in one cut, publish its event only. Maintain latest versions before filtering deletions. Never infer a withdrawal from a missing batch. Publish all changes for one stamp atomically, including the matching business outcomes, charges and progress. Keep telemetry out of source adapters and idle detection so an idle heartbeat cannot prevent quiescence. Preserve replay by sourcing facts from DDIR and ordered input, with external time used only by readers.

**Budget for the hot path.** Every immediate job costs a start, a subtype and a finish, plus authorization for a checked service. A queued job adds entry and exit. Do not write the queue rank, per-key ages, per-worker heartbeats, busy counters, percentiles, utilization, alert thresholds or desired replica counts. Derive them. If the subtypes cost too many writes, use two typed start tables and a union view for assignments. Start with indexes on assignment identity, owner, resource, build and event time only where a consumer uses them. Grant the scaler aggregate capacity and queue views plus progress. Keep raw owners, requests, commands, review evidence and provider data behind separate privileges.

**Retention has three policies.**

* Current state lasts until superseded or retracted. Reclaim superseded rows with one bounded maintainer. Reclaim a tombstone only after all older versions have gone and no earlier write can land. Remove obsolete session rows only after the session is fenced out. Keep the restart guard.
* Start with one hour of completed assignments, lifecycle events and their referenced dimensions for a five-minute controller window and incident drill-down. Keep open work, active leases, unresolved outcomes, reviews and referenced rows regardless of age. Expire complete groups together so a retired finish cannot resurrect a start. At 1,000 assignments/s even one hour means 3.6 million starts. Measure it, expose cleanup debt by relation and oldest retained time, and shorten the window or retain time buckets for longer trends. Keep a window long enough for the configured controller or mark the estimate unavailable.
* Preserve business commitments, confirmed state, retained observations required by consumers, permanent decisions and audit records independently of diagnostic cleanup. Apply explicit application retention to sensitive detail. Do not silently turn the existing delivery history into a short-lived sample. SQL remains insufficient for engine recovery.

**Delivery order and checks**

1. Publish progress, applied activation, slot/process lifecycle, isolation, the two queues and assignment starts/finishes. Keep business views intact. Run the controller read-only. Compare SQL at every published cut with the [simulator](../simulation.md) and DDIR. Require disjoint queued and running job sets, at most one open assignment per slot and job, correct same-cut reuse and zero rows for withdrawn demand. Test no workers before first claim, active and standby builds, rollback, graceful drains, shared crashes, solo retries and stale publication.
2. Add attempt dispositions, request identities, block reasons and owner dependencies. Use injected delays before authorization and after command dispatch, bad replies, simultaneous rivals, edits during backoff and action uncertainty. Compare ready-job counts with the scheduler, independent of how many reasons or applicants are present. Validate retries and lookup outcomes against the journal. Explicitly cover unknown then manual settlement and three provider attempts for one operation.
3. Replace the wide mirror and duplicated business payloads with typed sources. Verify current consumer queries on repair, withdrawal, equal answers, JSON null, pending pages, timeout, refusal, undo, local promotion, sampling and upgrade. Check that maintenance changes no current result. Reinstall in a new database for alpha. Never reset a live session with outstanding commitments to switch schemas.
4. Measure bytes and rows per assignment, commit latency, oldest publication lag, retained keys after cleanup and throughput with and without publication under burst, steady, idle and hot-key loads. In particular test whether publishing a large queue delays the very assignments it measures. If that is material, start with grouped count and minimum eligible time per class and isolation mode computed in DDIR, and make per-key detail an explicit diagnostic option. Do not publish both by default. Enable automated scaling only after a shadow run shows the controller stays quiet on policy waits, avoids stale decisions and drains real backlogs within the chosen budget.
