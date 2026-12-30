# What the runtime publishes to Materialize

One DDIR installation owns `mw` (application and control), `mw_introspection` (operations) and `mw_internal` (private storage). Workers talk to the listener. They never write SQL. This is the current contract, including the storage behind it. See the [proposed changes](plans/2026-12-27-introspection.md) separately.

| Question | Start here | Count |
| --- | --- | --- |
| Can I use this answer? | `mw.workflow_outputs`, `mw.final_outputs` | Live reactive keys and permanent business keys respectively |
| What was the last answer during repair? | `mw.decision_status` | Owners with a completed value, including invalid ones |
| What needs a vote? | `mw.pending_decisions` | Distinct admissions for reviews, rows for bound keys |
| What needs intervention? | `mw.failures`, `mw.unknown_outcomes` | Reported problems and unresolved operations separately |
| Which row is a workflow waiting for? | `mw.missing_rows` | Calls that need a row that does not exist |
| Which limit is binding? | `mw.waiting_requests`, `mw.pool_balances`, `mw.counter_values` | Distinct requests by reason, balances by account |
| Which build can take work? | `mw.builds` | Registered worker slots by fingerprint, including idle slots |
| How many jobs could another worker start? | `mw_introspection.capacity` | Ordinary and isolated jobs separately |

## Publication boundary

[Installation](../packages/runtime/src/mz_workflows_runtime/deployment.py) creates **11 tables and 27 views in `mw`**, including three materialized views. It also creates seven tables and ten views in `mw_introspection` and six private tables in `mw_internal`. The [output DDL](../packages/runtime/src/mz_workflows_runtime/bridge.sql), [generated adapter](../packages/runtime/src/mz_workflows_runtime/install.py) and [input DDL](../packages/runtime/src/mz_workflows_runtime/inputs.sql) define their types and indexes. Names below omit `mw.`. Keys describe intended uniqueness within one installation and session. The tables do not enforce them.

* The [engine](../packages/runtime/src/mz_workflows_runtime/engine.py) groups DDIR changes by timestamp. The [listener](../packages/runtime/src/mz_workflows_runtime/listener.py) applies each nonempty publication in order. A [single transaction](../packages/runtime/src/mz_workflows_runtime/bridge.py) appends `mirror` versions and `delivery_log` events for that timestamp, including corresponding balances, scheduler changes and progress. A progress advance can produce several transactions or none.
* Times are logical milliseconds on the Materialize source timeline. An assignment pins a read at its start. Authorization, completion and eventual resolution can be much later. SQL visibility comes after the engine's decision. SQL can already see newer inputs or an activation. An old row can also be perfectly current. The writer advances progress with publications and every five seconds of idle source progress.
* The listener separately claims `sessions` on first worker admission. Six tables describe deployment. Two accept operator input. The other relations are SQL projections. Only `workflow_outputs`, `final_bindings` and `final_outputs` are materialized views.
* Outputs are application data. Keys, arguments, review evidence, provider replies, refusal text and agent results can contain sensitive information. Restrict access accordingly. The bridge replaces literal NULs in text fields with U+FFFD before insertion. An encoded JSON null is the text `null`, distinct from SQL NULL.

## Worker capacity and progress

Start with this query. Read database time in the same statement. The age checks include input lag and time spent in the runtime and writer.

```sql
SELECT session, sample_no, activation_n, fingerprint, slot_limit,
       mz_now()::text::bigint - published_through AS age_ms,
       received_through - published_through AS backlog_ms,
       admitted, busy, free, queued, oldest_wait_ms, isolated_queue
FROM mw_introspection.capacity;
```

**A missing or stale sample is unknown capacity.** Require one fresh, expected session. Check the sample number advances over time. Freeze decisions on query failure, unexpected sessions or an activation in flight. For example, with the five-second idle cadence, investigate after 15 seconds without progress. Samples reflect source time, not local wall time. A slow source, listener or writer can all delay a sample. Inspect `progress` directly if the requested activation and applied ordinal differ. A listener can publish a healthy queue before the first worker connects.

`capacity` counts only open slots on the applied active build. `admitted` counts against the per-build limit. `busy` and `free` exclude processes reserved for or running isolated jobs. `queued` counts ordinary unassigned evaluations and services after matching. `oldest_wait_ms` is their maximum continuous eligible age, NULL when none are queued. `isolated_queue` counts jobs that need an entire process. Running jobs, policy waits and sleeping drivers add no jobs to these queues. Competing applicants for the same service resource contribute at most one job.

The following tables and views are in `mw_introspection`. Every row carries `session`. Include it in every join. A DDIR runtime is a single session, so every row there has the same text `runtime` in it. Times and IDs for slots and processes are bigint. Session IDs, fingerprints, business keys, handler names and cause codes are text. The [DDL](../packages/runtime/src/mz_workflows_runtime/introspection.sql) defines all columns.

| Relation | Grain and contents |
| --- | --- |
| `runtimes` | One per listener that published its first closed cut. `slot_limit` applies separately to each build |
| `progress` | Latest `sample_no` per session. `received_through` is the latest closed source time received by the engine. `published_through` is the time through which changes are visible. `activation_n` joins to `mw.activations.n` even after a rollback |
| `slot_history` | One row per admitted `slot`, with `process`, `fingerprint`, `joined_at`. A slot number never returns in this session |
| `slots` | Current slot history plus nullable `draining_at`. A retirement sets this to `mw_internal.retirements.retired_at`. A retired slot stays here while its last assignment settles, including a lost worker pending its fence |
| `processes` | One runtime connection number `process` with a count of current `slots`. Excludes connections with no registered workers. This number is local to the listener, distinct from an OS PID |
| `isolation` | One row per withheld process. `phase` is reserved while draining siblings or running during a solo assignment |
| `worker_events` | Session-local `event_id`, `at_ms`, process, optional slot and fingerprint, and `cause`. `disconnected` records one connection close, including normal shutdown. `worker_lost` records an individual loss. Other causes include `left`, `expired`, `failed`, `full`, `refused`, `undeployed`, `protocol_mismatch` and `code_mismatch` |
| `evaluation_queue` | One row per workflow and driver_key with the selected `function`, `eligible_at` and boolean `alone` |
| `service_queue` | One row per resource with `eligible_at`, `alone`, selected workflow and driver_key, handler and verb. Sampling has no workflow owner. Lookups include idempotent resends |
| `evaluation_attempts`, `service_attempts` | One immutable start with queue details for the actual choice. Both include immediate assignments, keyed by slot and assigned_at |
| `assignments` | Union of start keys, `eligible_at` and `alone`. The pair `(slot, assigned_at)` is also the [worker pin](protocol.md) |
| `authorizations` | Per service assignment, `checked_at`, disposition (send, transfer) and operation for sends, including the original ID for a lookup. Permission alone cannot prove delivery |
| `finishes` | At most one `ended_at` and `outcome` per assignment. Evaluation outcomes include accepted, raised, invalid, timed_out, lost and unsent. Acceptance includes valid suspensions. Services can return result, refusal, unknown, retryable, no_answer, sample_failed, transferred or unsent |
| `running`, `leases` | Starts without a matching finish, and active lease deadlines `lease_due_at` by assignment. A service waiting for permission holds a slot without a lease |

To compare builds, join every attempt to the slot it actually used. Occupancy includes source fences and reply processing. A later manual settlement leaves that duration unchanged.

```sql
SELECT h.fingerprint, f.outcome, count(*) AS attempts,
       avg(a.assigned_at - a.eligible_at) AS mean_wait_ms,
       avg(f.ended_at - a.assigned_at) AS mean_occupied_ms
FROM mw_introspection.assignments a
JOIN mw_introspection.slot_history h USING (session, slot)
JOIN mw_introspection.finishes f USING (session, slot, assigned_at)
JOIN mw_introspection.progress p USING (session)
WHERE f.ended_at > p.published_through - 300000
GROUP BY h.fingerprint, f.outcome;
```

The [scheduler](../packages/runtime/src/mz_workflows_runtime/ddp/program/dispatch.ddp) supplies eligible jobs and assignment facts. The [publisher](../packages/runtime/src/mz_workflows_runtime/introspection.py) combines these with listener events. Internal tables in `mw_internal` store `samples`, `lease_starts`, `retirements`, `evaluation_versions`, `service_versions` and `isolation_versions`. The latest queue and isolation versions per key win, including withdrawals. No worker messages, arguments or target payloads enter these tables.

Run one `mz-workflows maintain` periodically. It prunes superseded scheduler rows, redundant tombstones and earlier progress samples, and keeps an hour of completed assignment and worker history relative to each session's published time. It preserves open assignments and slot mappings they reference. It removes starts before finishes so interruption cannot make old work reappear. A stopped session's clock stops too. There is no automatic wall-clock expiry or recovery from these tables.

## Versioned state

`mirror(kind, workflow, row_key, epoch, encoded, admission, admitted_at, driver_key, review_source, accept_label, request, status, proof, finished_at, amount)` has 15 columns. Times and `amount` are bigint, the rest text. One version per `(kind, workflow, row_key, epoch)` combines a retraction and insertion at the same time. Unused columns are NULL. The middle two key columns change meaning by kind.

| Kind and producer | `workflow` | `row_key` | Payload of a present version |
| --- | --- | --- | --- |
| [live](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) | Workflow | Driver key | `encoded` is the currently justified reactive value |
| [standing](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) | Workflow | Driver key | `encoded` is the last completed candidate, retained through suspension or invalidation, cleared on confirmed departure |
| [bindings](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp) | Workflow | Business key, possibly a page member | `encoded` is the current proposal or decision. All nine binding fields below apply |
| [releases](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp) | Admission ID | Release label | `encoded` is that alternative result. Only insertions cross the bridge |
| [balances](../packages/runtime/src/mz_workflows_runtime/ddp/program/ledger.ddp) | Measure | Account | `amount` is the signed measure value |
| [waiting](../packages/runtime/src/mz_workflows_runtime/ddp/program/waiting.ddp) | Request ID | `reason:name` | `encoded` is JSON with `owner` as [workflow, driver key], `action, action_key, reason, name, needs, place` |
| [failures](../packages/runtime/src/mz_workflows_runtime/ddp/program/failures.ddp) | Owner string for raised/lost, resource for unanswered/refused, owner plus space and resource for stuck, owner for ambiguous | Function or action name, or `view/key` for ambiguous | `encoded` is JSON with `kind, owner, name, args, reason, since`. Owner is the same pair, args is encoded text |

`mirror_heads` takes the greatest epoch per three-part key **before** any filtering. NULL `amount` removes a balance. For other retractable kinds NULL `encoded` removes the key. Filtering on `encoded` alone would discard every numeric value. `obsolete` contains strictly older versions. One [maintainer](../packages/runtime/src/mz_workflows_runtime/maintenance.py) retracts or deletes them in bounded pages. Latest tombstones, immutable alternatives, all delivery history, declarations, claims and operator rows survive this command. Consequently the mirror is neither a complete history nor bounded by the number of live keys.

### Answers and reviews

An owner is `(workflow, driver_key)`, rendered as `workflow:driver_key`. Join reactive views on `(workflow, row_key)`. For a page, joining its business key to a driver key would identify the wrong row.

| View | Contents |
| --- | --- |
| `workflow_outputs(owner, workflow, row_key, encoded, value)` | Live heads with both exact text and parsed JSONB |
| `decision_status(workflow, row_key, last_value, valid)` | Standing heads with JSONB and a live-key existence check. No row before first completion |
| `review_releases(admission, alternatives)` | JSONB object mapping release labels to encoded strings |
| `final_bindings(k, workflow, row_key, ticket, epoch, current_ticket, current_epoch, body, source, resolution, status)` | One per bound business key, including pending. `k` combines workflow and business key. Original ticket and epoch are admission ID and time. Current ticket prefixes the ID with the resolution epoch and a colon on resolution. Current epoch is the latest binding time |
| `pending_decisions(admission_id, workflow, row_key, admitted_at, request, proposed)` | Open reviews with parsed request and proposed result |
| `final_outputs(workflow, row_key, encoded, value, ticket, epoch)` | Terminal bindings with exact text, JSONB and **current** ticket and epoch |

On `bindings`, `admission` groups the keys, `admitted_at` fixes the original time and `driver_key` identifies the proposer. `review_source`, `accept_label` and `request` describe the vote. `status` is `direct` (including immediate shortage), `pending` or `resolved`. `proof` carries the winning vote row, empty on timeout or without a vote. `finished_at` starts at admission even for pending rows and advances at resolution.

`final_bindings.body` packages workflow, key, owner and encoded value. Reviewed rows add status, source, accept, request and release alternatives. Resolved rows add resolution, admission_id and admitted_at. Empty source and proof become SQL NULL in the separate source and resolution columns. For a resolved review a NULL resolution denotes expiry. Join back to bindings by business key to recover the original admission.

### Balances, waits and failures

* `balances(measure, undo, name, k, amount)` splits `[release:]name/key` at the first slash. Measures are `limit` (live or sampled), `price`, `used` and `held`. Fixed limits come from declarations. Zero aggregate usage can disappear. Zero supply is meaningful.
* `pool_balances(pool, pool_key, pool_limit, price, used, held, available, undo_used)` joins active pool declarations to represented keys. Used includes held. Available equals limit minus used and can be negative. Undo has a separate allowance. Missing limits and missing or negative required prices hide rows. A fixed pool with no activity may have no key. A [stock sample](../packages/runtime/src/mz_workflows_runtime/ddp/program/samples.ddp) can expire, fail or be hidden during a purchase. Absence does not mean zero.
* `counter_values(counter, counter_key, n)` reads the used measure for active counters.
* `waiting_requests(request, workflow, row_key, action, action_key, undo, reason, name, needs, available, place)` exposes one row per named reason. A decision uses a proposal ID across the page and has no action. Calls and allocations use resource plus owner. Empty action fields become NULL. A stock sample can have a synthetic owner with empty workflow. `place` is an ordering value that can include deferral, NULL for zero. It is neither queue depth nor a reliable start time.
* `missing_rows(workflow, row_key, name, args, source, key, since)` has one row per call that stopped at a required row. `name` and `args` identify the call, and `args` is NULL for the workflow itself. `source` is a view, or `@` and the name of a workflow or decision. `since` is when the engine accepted the answer that found nothing. The row leaves the list as soon as the call is stale, so a row that has just arrived is not listed. Waiting is no failure and does not appear in `failures`.
* `failures(workflow, row_key, kind, name, args, reason, since)` shows current problems, with parsed arguments or target when present. The dataflow selects one representative per mirror key using `min`. `since` records the failure or strike time, not total time since first demand.

| Wait reason | Interpretation |
| --- | --- |
| `balance` | Named account fails a condition. `needs` is the amount to take, including zero for a read. `available` joins current pool room, or limit minus undo usage for undo. It can be NULL for a counter. Earlier requests can have priority |
| `field` | A live field participates in a failed test or a negative amount |
| `missing` | Required number unavailable |
| `never` | A constant condition fails |
| `worker` | A ready service resource did not start. Rival applicants can appear together. Lookups and queued evaluations are omitted |

Only balance has a quantity. For failures, `raised` reports a code error, `lost` a parked evaluation after repeated losses, `unanswered` exhausted call retries, `refused` an undo that left a hold, `stuck` an incompatible request that must change, and `ambiguous` a view with several rows for a key that the owner needs. There `name` is the view and `args` the key, so group by both to count causes instead of owners. A request that lacks a live number for this reason is also in `waiting_requests` as `missing`. A refused undo can coexist with a valid output. [Retry rules](protocol.md#when-a-worker-or-its-code-fails) distinguish a shared process crash from a bad job. A failure row is not an attempt log.

## Operation events

`delivery_log` appends positive [history](../packages/runtime/src/mz_workflows_runtime/ddp/program/delivery.ddp) changes through [history_row](../packages/runtime/src/mz_workflows_runtime/providers.py). The 14 fields are text except the last three, which are bigint.

| Columns | Meaning |
| --- | --- |
| `operation, owner, resource` | Log operation ID, rendered owner, opaque resource shared by competing requests |
| `kind, action, subkey` | `observe`, `maintain`, `commit` or `promote`, handler name and key. Undo is maintain with SQL NULL target |
| `target, previous` | Requested and previous encoded target, NULL for absent text |
| `result, refusal, status` | `result` fills result text. `refusal` and `unknown` fill refusal text, including the reason for uncertainty |
| `started_ms, epoch, settled_at` | First two are identical assignment or local selection time. Last is the publication's logical outcome time |

An unknown can gain a definitive row with the same ID and start. A [local promotion](../packages/runtime/src/mz_workflows_runtime/ddp/program/allocations.ddp) can reuse the original hold ID. Local allocations, pre-send rule refusals and receipt transfers appear without provider I/O. Skips, stock counts, unanswered retries, individual lookups and resends have no independent history rows. A [settled doubt](../packages/runtime/src/mz_workflows_runtime/ddp/program/doubts.ddp) appears under the original operation. Neither row count nor distinct operation count measures provider attempts. Elapsed time can include fencing and manual resolution.

| View | Selection |
| --- | --- |
| `operation_history` | All 14 columns except that observation rows are filtered out |
| `confirmed` | All columns of the latest successful non-observation by start epoch per resource, including successful undo. A failed replacement leaves the old success |
| `answer_heads` | All columns of the latest observation by start epoch per resource, including refusals and expired answers |
| `unknown_outcomes(operation, owner, action, action_key, target, reason, since)` | Unknown rows without a definitive row for the operation. Target is JSONB, since is the time uncertainty was recorded |

## Deployment, session and input side

These are the remaining nine tables. No periodic engine publication refreshes them.

| Table | Writer and purpose |
| --- | --- |
| `deployment(artifact, fingerprint)` | Install/deploy registers a bytea artifact and its text ID last, after replacing that build's declarations. Contains contracts, not handler code |
| `activations(n, fingerprint)` | Install starts at bigint 0. Activate appends the next ordinal, including on rollback |
| `build_pools(fingerprint, pool, fixed_limit, priced)` | One declaration per pool. Nullable bigint limit and boolean live-price flag |
| `build_counters(fingerprint, counter)` | One declaration per counter |
| `live_fields(fingerprint, source, field)` | One declared live field of an input |
| `page_fields(fingerprint, workflow, driver, items, member)` | One page definition, identifying the input array and member key field |
| `sessions(session)` | Listener inserts a session ID before proceeding with its first worker. A restart guard, never cleared on exit. No worker means no claim |
| `settlements(operation, receipt, refusal)` | Operator supplies a JSONB receipt (including JSON null for undo) or a text refusal for an unknown. Receipt shape is checked. [Special rules apply to resends](../README.md#send-it-again) |
| `retries(workflow, row_key)` | Operator inserts an owner to retry earlier failures once. Deleting a row makes no request |

`activation(n, fingerprint)` selects the highest ordinal. `installed(fingerprint)` projects its build. `pools(pool, fixed_limit, priced)` and `counters(counter)` filter declarations to it. `builds(fingerprint, active, workers)` joins deployed builds to the selected fingerprint and counts of open slots from the most recently progressed claimed session, defaulting missing counts to zero. [Slots](../packages/runtime/src/mz_workflows_runtime/ddp/program/builds.ddp) can share one process and socket. A leaving slot drops out even if finishing a job. Inactive builds can have workers. A stopped listener can leave stale counts.

Five more views feed the subscription. They can include application data newer than any published answer.

| View | Role |
| --- | --- |
| `input_rows(source, k, payload)` | Generated union of application projections, readiness blocks with NULL key and an empty-source snapshot marker. A NULL application key also blocks the source |
| `policy_rows(source, k, payload, fields)` | Non-marker, non-null-key rows with parsed fields |
| `live_facts(source, k, field, n)` | Active live fields with in-range integers, NULL for unusable numbers |
| `page_items(workflow, k, ord, size, id)` | Ordered page members with total size and empty ID for malformed keys |
| `source_events(channel, source, k, payload, label, n, p)` | Subscription union of rows, facts, labels, by_hand, builds, active, retries and members. Manual answers join open unknowns. The builds channel carries artifacts. The active channel carries the ordinal in n |

## Queries for this schema

Count waits without multiplying them by every other reason for the same request. One request may still contribute to several groups.

```sql
SELECT workflow, reason, count(DISTINCT request) AS requests
FROM mw.waiting_requests
GROUP BY workflow, reason;
```

Check a specific driver before assuming that a missing answer is a failure. Substitute the workflow and key. A missing status can mean no first result. Check open reviews by driver through the binding body for page workflows.

```sql
SELECT s.valid, s.last_value, f.kind, f.name, f.reason, f.since
FROM (SELECT 'quote'::text AS workflow, 'A17'::text AS row_key) AS driver
LEFT JOIN mw.decision_status AS s USING (workflow, row_key)
LEFT JOIN mw.failures AS f USING (workflow, row_key);
```

Check storage growth independently of work volume.

```sql
SELECT kind, count(*) AS superseded FROM mw.obsolete GROUP BY kind;
SELECT kind, status, count(*) AS outcomes FROM mw.delivery_log GROUP BY kind, status;
```

For implementation checks see [installation](../tests/ddir/test_install.py), [repair](../tests/ddir/test_quote.py), [maintenance](../tests/ddir/test_cli.py), [admission](../tests/ddir/test_admission.py), [delivery](../tests/ddir/test_providers.py), [failures](../tests/ddir/test_failures.py), [unknowns](../tests/ddir/test_unknown.py) and [activation](../tests/ddir/test_upgrade.py). DDIR dispatch commands, allocation wakeups, overdue leases, invalid-ticket warnings, pinned lookups and witnesses stay internal. The optional [replay journal](protocol.md#one-ordered-input) is a file, outside Materialize.
