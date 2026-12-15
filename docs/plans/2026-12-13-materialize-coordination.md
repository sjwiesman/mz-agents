# What can Materialize coordinate?

The [optimistic admission design](2026-12-14-optimistic-admission.md) supersedes the single-runtime assumptions in this plan. The journal remains a separate application input.

A materialized view can answer a question over the facts available at a timestamp. A workflow can append a new fact after checking that answer. The distinction matters when a decision must survive changes to its premises. In that case the application needs an immutable record of the decision and its inputs.

All six workload families have expressible versions. None requires another workflow language. Two missing pieces are an ordered, durable input relation for applications without one, and bounded concurrent execution across independent owners. Keep the seven workflow operations and the existing protocol.

## Limits and choice of authority

| Requirement | What Materialize can represent | What must come from outside |
| --- | --- | --- |
| Every message in order | A log partitioned by key, a contiguous applied prefix, and an awaited receipt at each position | Every event and its intended order. Two histories with the same final row are indistinguishable after intermediate events are discarded. |
| Immediate exclusive claim | A durable, immutable first position per resource generation. Return the outcome to each submitting caller. | Authority over the resource. Overlapping requests have no objective global arrival order. A separate ticket inventory needs its own conditional write. |
| Parallel jobs | Many independently eligible keys, shared capacity, pinned work per key and completion facts | Executors. SQL cannot make a successor independent of its predecessor, guarantee a deadline or preempt a remote side effect. |
| Ordered compensation | Immutable forward receipts, definitive refusals and a reverse sequence of new obligations | A meaningful inverse supplied by each provider. An unacknowledged write and a lost reply after success can look identical. Only external evidence or a suitable provider contract can disambiguate them. |
| Review inbox | One indexed queue per assignee, immutable assignment generations, a deadline and an accepted decision | An authenticated actor, trusted routing policy and a notification channel. A database cannot prove who clicked a button. |
| Durable conversation | Addressed messages, replies, a next position and explicit context passed from turn to turn | Identity, authorization, retention policy and context selection. A view cannot reconstruct a deleted transcript or infer which messages the model needs. |

[Materialize transactions](https://materialize.com/docs/sql/begin/) separate multi-statement reads and writes. [Read-write tables](https://materialize.com/docs/sql/create-table/user-populated/) have no unique constraints. Avoid check-then-insert in application code. A single [INSERT from a query](https://materialize.com/docs/sql/insert/) can use local read-write tables, including indexed views over those tables. It serializes competing writes and can stall other writes. Measure that cost before using it for high-volume ingress. A [subscription snapshot](https://materialize.com/docs/sql/subscribe/) reconstructs outstanding work, not the history of rows it no longer contains.

## Implementation sequence

Each item is independently reviewable. Use fresh databases for these examples. No new input adapter, agent scheduler or command client is required.

### 1. Append and claim

Install an optional application journal before the workflow schema. Keep it out of the default dataflows. The runtime-side append helper accepts a stream, stable request ID and exact text. One conditional insert computes the next positive ordinal from that stream's indexed head and excludes existing IDs. Return the inserted position directly. If nothing was inserted, read the immutable ID binding, return the original position on equality and reject changed bytes. After a connection error retry with the same identity. A caller must not acknowledge an uncommitted position.

Use a fresh stream per exclusive resource and generation. Position one wins. Every unsuccessful request gets a durable negative answer. No timer, worker, clock comparison or mutable ranking participates. Keep the journal private to this write path. Arbitrary direct inserts, rewriting history and trimming old IDs violate the contract. Test different connections racing, identical retries, mismatched payloads, independent keys, plans and a restart. Model serialization and mutation counterexamples explicitly.

### 2. Ordered delivery

Project each active stream into one stable driver and expose individual entries by stream and ordinal. Read the next position inside an incremental loop. Stop on an absent key. Await the current commit before advancing the state. The key includes the stream and position. Redelivery after interruption reuses that exact receipt. A refusal or unknown outcome does not silently skip ahead. A durable poison message needs application policy. Test a burst while offline, a blocked head, append after the last read, retry and recovery. Keep the unordered parcel example for cases where events are independent.

### 3. Durable conversational mailbox

Reuse this ordered fold with a typed, bounded state. Bind the previous answer and message identity explicitly to a read-only agent. Seal its answer per turn, then await a reply commit before exposing the next turn. Project the confirmed replies into an indexed, ordered transcript. Verify that a second worker can continue an existing thread, replayed input produces no new answer, and another conversation cannot inherit the state. Use real OpenAI in the public demo and fixtures for CI. Do not make a mutable permission grant part of the seal. The local example assumes a trusted caller and synthetic data.

### 4. Ordered compensation

Provide a library over awaited commits for a fixed, immutable command. Derive distinct forward and inverse keys from the operation identity and step. Reconstruct the stack from durable receipts on re-entry. On definitive refusal unwind successful steps in reverse order, awaiting each inverse. Stop at a refused inverse and report the outstanding obligation. An unknown result remains suspended. Do not catch cancellation, transport loss or arbitrary code errors as evidence of a refusal. Keep the driver present through resolution and version its plan. Exercise restart, success, partial failure and blocked compensation. Independent maintained resources keep their existing unordered cleanup semantics.

### 5. Bounded parallel execution

Keep one runtime per schema. Let a configurable number of matching WebSocket connections serve different owners simultaneously, with one exchange per socket. Dispatch from one indexed subscription with bounded buffering. Coalesce hints, preserve a wakeup that races an idle check and recheck SQL after disconnect. Do not lease two steps of one owner concurrently. Each connection owns a separate database pin. Serialize the final provider capacity and resource check through durable reservation, then release that lock before network I/O. Preserve the maintenance exclusion for the lifetime of every pin and in-flight attempt. Default to one worker.

Test overlap with a rendezvous, enforce the cap, serialize the last shared budget unit and a contested commit key, interrupt a worker, check late replies, and verify maintenance exclusion. Model duplicate leases and stale capacity reads as safety violations. A parent can read keyed output views for aggregation. This provides parallel jobs across owners. A single owner's wait group still expresses dependencies, with no promise of simultaneous starts.

### 6. Review inbox

Give each immutable document edition its own journal stream. A trusted service appends assignments and escalations with reminder deadlines. The assignment position is a fencing token. Require a vote to cite the current position and match its reviewer, even if a reviewer is assigned again later. Accept only the first eligible vote. Later escalation cannot reopen that edition. Keep rejected input for audit. Expose open assignments through an index on reviewer and completed decisions through a separate index on edition. An append receipt means the vote was recorded. The decision view tells the caller whether it counted.

Schedule a reminder with `sleep_until` and commit once per assignment if the task is still open. Withdrawal suppresses a pending reminder. An admitted notification can still arrive late. Test escalation before a deadline, a stale vote, an impersonated vote, one due reminder, closure, retry and late reassignment. Authentication belongs at ingress. This example needs no runtime approval endpoint. An inbox UI and a real delivery provider are separate integrations.

### Other boundaries in the comparisons

* A cancellation can withdraw one child by removing its driver from the live projection. Derive that removal from an append-only cancellation, keep siblings eligible and leave durable receipts intact. Verify the aggregate loses only that page and no subsequent edit can restart the withdrawn job. Remote preemption needs cooperation from the executor.
* Research over several sources can already retain more tool exchanges with the agent's history limit, or pass explicitly selected evidence to a separate synthesis step. Choose the evidence and token budget together. A remote edit still needs an ingested change or a refresh. The catalog deliberately bounds its history because every hop is self-contained.

## Verification and deployment

Run engine suites serially against the pinned Materialize image. Use real competing connections for claims and real WebSocket sessions for worker concurrency. Check indexed query plans, durable table contents through indexed views, and exact counts and order of external calls. Check the active TLC configurations, their negative controls, Lean, formatting and type checking. Keep live model calls out of CI. Read the examples alongside the [original comparisons](../../examples/README.md#how-the-examples-compare).

Use a single writer runtime and the default concurrency of one to opt out of parallelism. The journal is additive. Retain its facts for the lifetime of order, idempotency and conversation guarantees. There is no cross-system atomic transaction, distributed writer election, automatic migration, or throughput guarantee.

## Implementation evidence

| Guarantee | Check |
| --- | --- |
| Contested requests have stable positions | [Eight concurrent connections](../../tests/engine/test_journal.py) race four retries and four distinct messages. The test also checks indexed plans and rejection of conflicting payloads. |
| Recovered work reuses the ordered prefix | [The ordered recovery test](../../tests/engine/test_ordered.py) loses the second receipt, appends while blocked, reconciles and checks that the next append preserves all four prior leaf identifiers. |
| Conversation state survives worker replacement | [Mailbox](https://github.com/sjwiesman/mz-agents/blob/33e15c09282f44501316065d3291c115d9d99881/examples/agents/mailbox/demo.py) verifies independent threads, replies and replay. [The gallery](../../tests/examples/test_gallery.py) substitutes only the provider response. |
| Compensation waits for evidence | [The interrupted inverse](../../tests/engine/test_saga.py) withholds the room receipt until reconciliation. The rail cancellation waits. |
| Workers overlap safely | [Engine tests](../../tests/engine/test_parallel.py) hold two pinned reads through an edit, race a shared key and budget, interrupt a worker and block maintenance. [Queue tests](../../tests/protocol/test_dispatch.py) exercise bounds and wakeups. |
| Application SQL owns task lifecycles | [Coordination scenarios](../../tests/examples/test_coordination.py) exercise withdrawal, review handoff and closure, claims, ordered delivery and compensation. |

The [formal model](../../formal/MODEL.md) states the assumptions behind local append and worker coordination. The [usage guide](../coordination.md) explains the costs and failure modes. See the [test commands](../../PLAN.md#regression-inventory) for reproducing the runtime checks.
