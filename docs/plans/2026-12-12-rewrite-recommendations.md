# Recommended approaches for the Materialize rewrite

Review notes for [section 8 of the rewrite plan](2026-12-12-materialize-rewrite.md#8-open-questions) at `b986d9b`. These are proposals for discussion. The question numbers follow the plan. Question 10 on operations is out of scope.

**Start with four decisions.** Separate published values from validity (1), prove that early suspension preserves untouched loop ranges (4), settle ownership after partial success (5), and use SQL fixtures to check the core relations (9). These determine the storage and execution contracts that the rest of the SDK depends on.

## 1. What does a materialized output mean while the producer is changing?

- Should the public relation expose the last successful return with separate status, only current results, or both? What should SQL see during the first wait, a timer, a failed replacement, deployment and departure?
- How does a consumer distinguish missing, null, stale and unavailable? How does a join or aggregate preserve enough evidence to prevent stale admission or accidental withdrawal several workflows downstream?
- Can one indexed materialized view with typed application projections cover reporting, workflow composition and shared findings? How do equal values avoid waking consumers while permission or validity changes still propagate?

**Recommended approach**

**Publish one indexed materialized view of accepted returns and a separate indexed view of live status.** Key both by workflow and row key. Give SQL users typed projections. Keep sequence, build and timestamps out of the value compared by default. Retain the result of a successful return even if it is null.

| Producer state | Published value | Can a downstream decision rely on it? |
| --- | --- | --- |
| First evaluation or wait before a return | No row | No. The driver exists and the result is pending. |
| Current accepted return | Value, including null | Yes, with current permission and readiness evidence. |
| Invalidated, waiting on a timer, failed replacement or changed build | Last accepted value, if any | No. Freeze dependent effects until the return is current again. |
| Confirmed departure | Remove the row | Yes. Authoritative absence can justify cleanup. |

Treat validity as a gate on each edge. Propagate invalidity through keyed dependencies immediately. On recovery, revalidate equal values in SQL and wake Python only for changed semantic inputs. A change in what data the consumer is permitted to see is itself a semantic change.

For aggregates, require the author to supply a readiness relation covering **all expected contributors**, including missing ones. For example, start with the expected invoice IDs and left join classifications and their status. A group is ready only if every required invoice has a current classification. Arbitrary SQL can discard evidence. Start with direct keyed reads and explicit group readiness for effectful consumers.

**Check.** In a three-workflow chain, invalidate the first result while the last action waits for budget. No send or clear may pass. Restore the same result and verify that neither consumer calls its model again.

## 2. What should maintain guarantee about external drift?

- If an administrator removes a confirmed grant, should the engine restore it, report drift or respect the external change? Which system is authoritative?
- Can a keyed application view or a fresh observation supply actual state? How do we distinguish a delayed echo of our own write from genuine drift, and avoid overwriting another owner's changes?

**Recommended approach**

**Start with reconciliation against the last confirmed operation.** Document the guarantee precisely. A successful grant means the provider acknowledged it at that time. The engine cannot infer a later manual revocation from that receipt. Respect external changes by default and surface differences through an application view joining desired and observed state.

Only add automatic repair for resources the workflow exclusively controls. Require a fresh authoritative reading and a provider revision or equivalent evidence that the reading includes our last write. Repair with a conditional write against that revision. A conflicting revision requires a fresh read. A delayed echo or an ambiguous owner gives no authority to repair.

A new observation alone cannot repair drift under the present equality rule. If repair becomes necessary, extend the reconciliation comparison to use verified external state. Avoid generating fresh business keys to force resends.

**Check.** An old provider snapshot after a successful grant produces no duplicate. A later manual revocation stays revoked under the default contract.

## 3. Which feedback loops converge?

- A payment removes its invoice from an unpaid view. Departure reverses the payment and the invoice reappears. How should authors identify this cycle before deployment?
- Can action metadata and SQL dependencies identify direct and indirect cycles, including through workflow outputs? Which cycles are provably safe? What evidence of repeated oscillation should pause external writes, and how does an operator resume them?

**Recommended approach**

**Keep workflow-output dependencies acyclic in the first implementation.** Apply this rule to the declared graph of producers and consumers, including keyed lookups. Allow bounded recursive SQL over immutable data, such as the replay tree. Arbitrary Python with external writes has no general convergence proof.

Let authors declare which upstream resources actions can change. Flag paths back to a driver or witness, including indirect paths through outputs. For payment, use a stable payment obligation with `commit`. For a reversible hold, drive membership from the reason for the hold, independent of whether it has already been applied.

As a backstop, count alternating confirmed targets per resource in a bounded window. On repeated reversals beyond a configured bound, block further transitions for that key. Require evidence that the cause changed before resuming. Treat the threshold as a cost bound, since legitimate input changes can also alternate.

**Check.** Exercise a self-removing driver and a two-workflow cycle. Neither should produce an unlimited sequence of external writes.

## 4. Which loop idiom is incremental end to end?

- Does the explicit transition API give authors a natural way to express pagination, parallel items, nested specialists and growing state without copying a history or rebuilding every declaration? Can a simpler library wrapper provide equivalent isolation?
- Can indexed SQL maintain active demand, earliest invalid position, reusable suffixes and declaration differences without recursively relabeling retained blocks? Compare the baseline above with compact root covers for append, early suspension, equal-state convergence, a new stop and abandonment.
- Which WMR relations dominate arrangement changes, CPU and memory as history grows? Measure the cost of withdrawal separately from the cost of retaining an untouched suffix. Reject designs that merely move a history scan from Python into SQL.

**Recommended approach**

**Keep one explicit transition function for sequential work.** Use `ctx.all` for a bounded set of independent results and one driver row per independently changing resource. Use immutable sequence references for growing history. A helper may supply indexing or state plumbing if it preserves the callback's explicit inputs, continuation and stop condition.

Separate three jobs in SQL.

1. **Validity.** Record direct witnesses once per immutable leaf. Propagate mismatches upward with WMR. Keep lookup keys independent of the evaluation ID and of whether the block is currently used.
2. **Selection.** Store compact covers for the active prefix, retained candidates and standing declarations. Find the first gap using clean block boundaries. Test active membership for a changed witness or due refresh by following its ancestor path to a selected root. Never copy the root's role onto every descendant. A passive branch cannot cause work.
3. **Publication.** Keep the prior standing cover while a replacement waits. On acceptance compare old and new covers, skip identical block IDs and descend only through differences. Preserve declarations from reused ranges. Track actual changes to external resources separately.

**Check before adopting the layout.** Repeat the [membership experiment](2026-12-12-materialize-rewrite.md#the-loop-cost-contract) with 64, 256 and 1,024 transitions, then larger trees. Suspending at position zero must avoid the previous 127, 511 and 2,047 block relabels. Measure recursive dataflow updates, retained bytes and CPU, including shared subtrees and nested specialists. If a query still joins every leaf on a role change, the design fails even if Python executes no callbacks.

## 5. What is owned after partial success?

- Suppose hotel succeeds and flight refuses in `ctx.all`. If the author catches the failure and returns "unavailable", the hotel was still declared. How can the author deliberately release it? Can existing primitives express that choice without explicit undo?
- Compare a caught refusal, uncaught exception, indefinite observation wait, replacement of A by B, abandoned loop branch and a commit followed by failure. For each, identify the standing declaration, applied state, pending demand, next cleanup and result visible to the author.
- When an awaited operation is unresolved, what evidence permits a replacement, repair or later cleanup? Test late confirmation after departure and recovery after each durable write.

**Recommended approach**

**Keep declaration lifetime independent of awaiting.** Separate what the last complete decision owns, what the provider has confirmed and what the current evaluation is waiting for. A caught exception does not erase declarations made before it. `ctx.all` gathers results without introducing group rollback.

| Event | Recommended consequence |
| --- | --- |
| Hotel succeeds, flight refuses, handler returns | Publish the declarations the body actually made. Hotel remains. The refusal stays visible and cannot cause a retry loop. |
| Exception escapes or another observation waits indefinitely | Preserve the standing decision. Freeze the latest confirmed external state. Admit no unrelated work. |
| Awaited replacement of A by B | Allow that replacement through the gate. Use B's receipt only after confirmation. A definitive refusal leaves A applied. |
| A later complete path omits a previously used loop branch | Release its maintained resources, including successful early awaits. Keep its commits. |
| Commit succeeds, later logic fails | Retain the obligation and receipt. Replaying the same request reads that result. |
| Outcome uncertain or a set confirms after departure | Serialize successors behind authoritative resolution. If a set succeeded and departure still stands, clear it once. |

For deliberate release after a partial booking, expose a **durable, definitive refusal keyed by trip and booking revision** in an indexed application projection of recorded outcomes. Read it before declaring either booking. A refused revision returns unavailable with no declarations. That complete decision releases the hotel. Preserve the refusal through cleanup so a disappearing receipt cannot restart the booking. A new revision expresses another attempt. An unresolved flight is never a refusal.

This requires exposing a stable refusal projection. If that projection is unavailable, a caught exception and plain return alone cannot express release. Test the projection before introducing an undo API. If the provider offers an atomic package reservation, prefer one maintained resource.

## 6. Which observations can be shared and when are they fresh?

- Should memoization be per decision, per workflow key or shared by arguments? Could a vendor workflow publishing one result for 10,000 invoices eliminate the need for shared memoization? Which tenant, access, model and version boundaries belong in identity?
- On expiry, must consumers wait, or can some use the prior answer? How should failures be cached and retried? How do we coalesce identical work and avoid synchronized refreshes while preserving strict freshness where required?

**Recommended approach**

**Memoize within a workflow key by default.** Include tenant, effective access scope, callable and version, canonical arguments, and all provider or model settings that affect meaning. A new decision alone should not cause a repeat. Include an explicit business revision in the arguments when the question really changes.

Share vendor data through a workflow keyed by tenant, vendor and visibility scope. Let 10,000 invoices read its published result. Start without a general cross-workflow memo cache. Keep model judgments until their inputs or version change. Give volatile observations a finite freshness TTL.

On expiry block dependent decisions and coalesce active demand into one refresh per fingerprint and generation. Spread independent refreshes with deterministic early scheduling that never extends the stated TTL. Equal refreshed values restore validity. Keep stale answers available for reporting only. Retry transient failures with bounded backoff, then expose a typed failure and a bounded cooldown. Cache definitive invalid requests until inputs or version change. Never mistake an error for absence.

**Check.** One shared vendor refresh serves all authorized invoices. Revoking access blocks reuse immediately, even if the answer bytes are unchanged.

## 7. What guarantees progress?

- Separate transport deadlines, retry exhaustion, decision deadlines, observation expiry and the provider's idempotency window. Which deadlines can use ordinary time dependencies? What wakes a workflow waiting indefinitely on a provider or one member of a wait set?
- What happens when a deadline moves, a result arrives exactly at the deadline, the runtime is down, or one request can never fit a budget? Which conditions require operator evidence? A timeout alone cannot establish that an external write failed.

**Recommended approach**

**Use absolute deadlines and explicit outcome classes.** Capture a decision's first deadline once per business revision, or derive a movable deadline from a tracked input. Model decision expiry as a temporal predicate on the driver or an indexed deadline row that remains present after expiry. Check it before the work it bounds. A sequential `sleep_until` placed after a blocked await cannot interrupt it.

| Boundary | Recommended behavior |
| --- | --- |
| Transport or request deadline | Stop waiting on the connection. A possibly sent write becomes uncertain. |
| Retry exhaustion | Return a typed refusal only with evidence that no write occurred. Surface observation errors separately. |
| Decision deadline | Stop admitting new work for that decision. Re-evaluate its explicit expiry branch or hold if none exists. |
| Observation expiry | Refresh on active demand. Keep the old value out of new admissions. |
| Provider deduplication window | End automatic retries early enough for a whole attempt to finish within the guarantee. |
| Budget cannot ever fit one request | Return a definitive pre-admission error immediately. |

Use a half-open interval. At the deadline, expiry wins for new admission. A late confirmation still records the actual outcome. Recompute overdue predicates at the first available snapshot. Moving a tracked deadline invalidates the wait. An uncertain member of a wait set may prevent completion indefinitely. Only authoritative evidence resolves it.

**Check.** Move a deadline in both directions and deliver the last answer just before, at and after it. No timeout path should start a competing write while the first one could have succeeded.

## 8. How does input readiness differ from absence?

- How should a workflow express acceptable lag or readiness across independent sources? Can application SQL supply readiness without filtering the entire driver to zero rows and triggering mass cleanup?
- Define behavior for a stalled source, stale snapshot, permission failure, partial backfill, null key and duplicate key. Test both new admission and cleanup during the outage and after recovery. Which readiness evidence must be checked again at the gate?

**Recommended approach**

**Keep readiness separate from membership.** Expose one readiness record per relevant source and partition, with an application-defined freshness bound, coverage or backfill state, and a validity deadline. Require positive evidence from every required input. When the application needs completeness through a particular business time, compare each source's covered-through time with that cutoff.

| Evidence | Interpretation | Consequence |
| --- | --- | --- |
| Ready and exactly one matching row | Present | Use the value, including a null field. |
| Ready, complete coverage and no row | Absent | Permit a negative read or a confirmed departure. |
| Stalled, too old, inaccessible, incomplete or missing readiness | Unavailable | Freeze dependent work, including cleanup. |
| Duplicate key or null key | Invalid | Block the duplicate key or the affected projection when the key cannot be identified. |

Recheck readiness with the current witnesses before observation dispatch, sealing, publication, effect admission and cleanup. Recheck cleanup against the evidence justifying removal, including authoritative driver absence. On recovery recompute from the current snapshot. Never manufacture departures by filtering the driver on a global readiness flag.

**Check.** Suppress a source during a backfill, then restore it with one genuine deletion. Only that resource is cleared.

## 9. What is the smallest complete relational engine?

- Specify the base facts, identities, keys, view dependency graph, indexes, subscriptions and retention roots. Can SQL fixtures alone drive evaluation, publication, seals, admission, observation demand, recovery and maintenance before implementing the transport?
- Can the runtime be limited to moving rows for due work, calls, actions, publication and maintenance? List any remaining decisions in Python and explain which require coordination or verification outside SQL. Can every blocked operation be explained by an indexed query?

**Recommended approach**

**Build the static SQL first using insert traces.** Generate only the application input adapter. Keep the output materialized view dependent on durable accepted facts and compute current validity separately. Start with these fact families and indexed query paths.

| Facts and identity | Derived interfaces and keys |
| --- | --- |
| Projection and policy definitions by stable ID | Inputs by projection and key, readiness by partition |
| Evaluations by workflow, key and sequence. Witnesses and waits by evaluation and dependency | Latest, mismatches, pending and due. Index both directions of dependency edges. |
| Returns, acceptances, declarations and seals by evaluation or step identity | Outputs, standing and publishable by workflow and key. Desired by resource. |
| Observations by fingerprint and generation | Demand and current answers by fingerprint |
| Immutable objects, blocks, edges and root references | Invalid blocks by ID, parents by child, reusable ranges by seed and boundary |
| Operations, attempts, receipts and charges by stable ID | Eligibility and outcomes by resource or obligation, budget use by partition, blocked reasons by request |

Subscribe to due evaluations, needed calls, publishable decisions and seals, eligible actions and retirement candidates. Keep all reads indexed. Let SQL derive policy, including why a request is blocked. Python pins snapshots, verifies wire evidence, serializes competing admissions through the durable append, transports work and executes only user computations and I/O. No Python reconstruction of decision history.

Retain standing and latest references, active waits, live seals and outputs, reachable objects, unresolved attempts, budget evidence and stable obligation identities. Select unreachable IDs through indexed views. Only maintenance deletes.

**Check.** Before adding workers, drive the relations with scripted evaluations, conflicting inputs, partial outcomes, stale proposals and retirement. Assert every work set and blocked reason at each boundary.

## 11. How are agent costs bounded across decisions?

- How should calls, tokens, actual provider spend, concurrent observations, invalidation frequency and decision age be limited per key, workflow and tenant? A per-turn cap alone leaves repeated reactive runs unbounded.
- Can observations and actions share budget accounting? How should estimates be reserved, actual usage recorded and retries, cached answers, cancellation and nested calls accounted for exactly once?

**Recommended approach**

**Charge the provider call where it occurs.** Share budget reservations and settlement across actions and observations, with units appropriate to each. Keep SDK limits for turns, tool count, depth and context size. Use rolling limits per workflow key and tenant for repeated decisions, plus a shared concurrency cap. Charge specialists to their parent's enclosing limits.

Reserve capacity against a stable attempt ID before dispatch. Use a known upper bound for a hard cap, including maximum output tokens. When only an estimate exists, label the limit approximate. Reconcile the reservation once against reported usage. A retry that incurs another provider bill consumes another charge. A duplicate receipt, cached response or skipped transition incurs none. A single external business obligation still consumes its business-value budget only once.

Release an unused reservation only on proof that no billable request started. Keep a conservative charge after an ambiguous cancellation. Coalesce repeated invalidations to the latest state, and bound total decision age independently of spend. Keep already confirmed effects while a new decision is blocked.

**Check.** Two specialists race for the last permitted model call. Exactly one starts. A replay with that recorded response cannot spend again.

## 12. How do we prove incrementality across the system?

Measure each change with unrelated state held fixed, then grow the unrelated state. Which work scales with the change, and which costs still scale with history or fanout?

| Stimulus | Target work to verify |
| --- | --- |
| Input changes or observation arrives | Affected dependency edges and decisions |
| Effect confirms | Outstanding waits and actual outcome readers, plus reconciliation for that resource |
| One of 10,000 declarations changes | The changed declaration and its consequences. Measure Python enumeration, wire bytes, SQL writes and arrangement changes independently. |
| Unrelated key arrives | No read or replay of existing unrelated cases |
| One loop leaf changes | Affected paths, recomputed transitions and changed outputs |
| One deadline passes | Timers and dependents due at that boundary |
| Maintenance runs | Eligible records and changed reachability, with bounded interruption of live work |

When should independent resources be separate driving rows? Where do we need shared immutable declaration sets or deltas to avoid resending an entire large result?

**Recommended approach**

**Treat every complexity claim as a test with two independent axes.** First fix the change and grow unrelated data. Then hold unrelated data fixed and increase the actual fanout. Compare against a cold evaluator for correctness and count useful differences alongside total work.

For each stimulus above, record callbacks, fetched and emitted rows, canonicalized and wire bytes, base inserts, arrangement changes, CPU and retained bytes. Check physical plans for hidden scans. Report full-history reads and actual provider input separately. Use the [existing scaling targets](2026-12-12-materialize-rewrite.md#verification) as initial gates. A missing measurement leaves that claim open.

Use separate driving rows for independently owned resources. When one decision must own a large set, compare immutable keyed declaration sets and descend only through changed branches. An ordinary Python loop that enumerates 10,000 values pays for all 10,000. Never claim incremental authoring just because the outgoing SQL contains one change.

**Check.** Change one of 10,000 entitlements under each representation. Require the same external result. For the keyed design, require one changed target and no reads of unrelated payloads. For the shared set, measure the cost of producing the change as well as applying it.

## 13. When does a subagent need independent execution?

- Which use cases fit a specialist tool implemented by nested `run_agent`, and which need a separate workflow over a view? For dynamically requested independent work, can a published request relation provide stable identity, cancellation by withdrawal and result correlation without a child lifecycle?
- How should multiple specialists run concurrently, share budgets and propagate waits, refusals, fallbacks and permission changes? What happens when a supervisor changes its question while an earlier specialist is still working?
- What concrete example, if any, requires independent child ownership beyond these two patterns? Demonstrate it before adding a new primitive.

**Recommended approach**

**Default to a specialist tool that calls `run_agent` in a nested reactive loop.** The supervisor chooses whom to ask. The author binds the permitted tools, data, target and limits. Return a typed finding and retain it in the continuation. Start with read-only specialists and have the supervisor own effects. For an explicitly effectful specialist, use the same declaration and await rules as handwritten code.

Use independent tool-call slots and collect their outstanding keys through the SDK's normal suspension mechanism. Keep completed specialist roots while siblings wait. Bound depth and fanout, charge calls to the shared budget and combine results in deterministic slot order. A typed fallback is an explicit author choice. Otherwise an unresolved or failed required specialist holds the decision. Recheck permissions before every reuse that could expose protected data.

Choose an independent workflow only for a finding that is shared, refreshed separately or has its own lifetime. For dynamic requests, split the work into an accepted request output, a specialist driven by those rows and a downstream consumer joining the matching findings. Key requests by tenant, owner, stable slot and question revision. A changed question withdraws the old request. A late finding for the old revision cannot satisfy the new one. A supervisor waiting for its own unpublished return would deadlock, so keep synchronous delegation nested.

**Check.** Adapt the [support supervisor](https://github.com/sjwiesman/mz-agents/blob/9372e89a04118508f52bc589cbd4f46e50a7e95c/examples/agents/supervisor/app.py). Change the incident alone. Reuse billing and avoid a new supervisor call if its exact visible request is unchanged. Then change the question during a wait and revoke access to an old finding. Introduce child workflows only if a concrete requirement for separate ownership survives both tests and cannot be expressed by either pattern.
