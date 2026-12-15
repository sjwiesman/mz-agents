# Optimistic admission on Materialize

> Historical experiment. See the [installed engine](2026-12-14-blind-writes.md) for current behavior. The original implementation and results are available at `3ce6b64`.

## Contract

Several runtimes on distinct connections can read the same dispatch hint. A worker may evaluate a pure function speculatively. Only a successful, durable reservation authorizes its submitting executor to send one attempt. A later contender can never retract the reservation. Replies and recovery keep the existing operation ID. Uncertainty never authorizes another operation on that resource.

[McSherry's transaction resolver](https://github.com/frankmcsherry/blog/blob/master/posts/2025-04-27.md) separates ordering from validation. An epoch resolver requires proof that no earlier proposal can arrive after dispatch. On v26.47.0, writes using mz_now() fail. [SUBSCRIBE progress](https://materialize.com/docs/sql/subscribe/) closes native timestamps, while a new snapshot advances older updates to the snapshot time. It cannot close an arbitrary client epoch. [INSERT from a query](https://materialize.com/docs/sql/insert/) can stall unrelated writes.

Use strict serializable cuts and explicit conflict keys. Announce an immutable intent in one blind insert. At an indexed read after that insert, certify only if no overlapping intent is outstanding. On overlap abort and retry with jitter. Recheck the exact read set before finalizing. A successful writer keeps its announcement visible through the durable write. Close with an append. Only the originating invocation can act on that certification. A later contender either observes the outstanding announcement or validates after its effects. There is no tentative winner chosen by minimum UUID. The cost is potential starvation and a stranded announcement on process death. Never time out an announcement while a delayed writer can still use it.

## Delivery and acceptance tests

1. Model certification, closed proposals, uncertain attempts and losing writers in TLC and Lean. Demonstrate failures without exclusion, validation and finality.
2. Prototype indexed, insert-only conflict detection for sets of keys. Exercise independent proposals and same-key collisions with separate strict sessions. Measure latency and plans.
3. Validate the owner, resource and charged buckets before reservation. Persist the immutable operation before dispatch. Keep sequence ordering inside SQL. Remove it from handlers and the wire.
4. Hold the resource through settlement, release capacity keys after the reservation. Recheck eligibility after network loss. Test the last business unit and shared commit identity across runtimes.
5. Evaluate private proofs before certifying publication. Reject concurrent successors. Preserve maintenance safety across processes. Provide an explicit recovery path for abandoned proposals.
6. Exercise real sockets, competing runtimes, interrupted writes, loops and agents. Measure independent and contended workloads separately. Document any remaining bottlenecks before claiming scaling.

A batch resolver with a recoverable upper frontier remains a separate experiment. Compare it against keyed certification before relying on a global epoch barrier.

## Implementation and scope

[Certification SQL](../../tests/baseline/sql/00_certification.sql) groups conflicts by key. The indexed result for a ticket means that its **originating executor** may proceed at this cut. It can disappear as soon as another announcement arrives. Only immutable operation and reservation records authorize external sends. A subscription to the current set of certified tickets would give the wrong answer.

For example, suppose A and B both see one remaining budget unit. If they announce the same bucket before either checks, both can lose. If A passes first, B sees A until A finishes its write. If B checks after A closes, the new usage is visible to B's mandatory reread. In all cases B must validate capacity again before spending. The proof relies on strict serializable sessions and the absence of out-of-band writes. No per-process lock can establish this order across independent runtimes.

| Work | Conflict keys | Validation and release |
| --- | --- | --- |
| Private evaluation | None | Read the whole invocation at one pin. Discard a result older than the last collection cut. |
| Proof write | Owner | Recheck the predecessor. SQL still has to validate witnesses before a proof can authorize work. |
| Publish, withdraw or seal | Owner | Recheck the precise indexed work or seal. Release after appending. |
| Send an attempt | Owner, resource, charged buckets | Recheck the exact provider row and capacity. Persist the reservation. Release buckets before sending. |
| Settle | Same owner and resource, reacquired buckets | Retain the reply while waiting for capacity accounting. Close after appending the answer or settlement. |
| Reclaim | Sweep | Exclude new writers, drain active writers, delete bounded batches, then record a cutoff. |

The [dispatch view](../../tests/baseline/sql/04_providers.sql) suppresses hints for occupied owners and unavailable provider requests. An unsuccessful proposal before reservation can yield its socket. Closing the last conflicting ticket restores any remaining work. This reduces head-of-line blocking. All subscribers can still race on new work. The queue coalesces duplicates only within a runtime.

This is distributed exclusion on the conflicting keys. It provides neither lock-free progress nor fairness. The collection barrier spans the installation. A lost connection can strand a ticket and block conflicting work indefinitely. [Offline recovery](../protocol.md#abandoned-writers) requires fencing every writer first. A timeout cannot prove that a suspended writer will never resume. Recovering a ticket leaves any uncertain operation intact.

The SDK and public history views expose an opaque operation ID. A retry uses that ID again. Resource order stays private. Journal positions belong to an optional application input and are unrelated to provider retries. Install a fresh database and use matching workers. The wire reserves the removed field number.

## Closed epochs

The [recursive SQL reference](../../tests/reference/occ.sql) applies McSherry's approach to transactions with expected values and optional writes. One rejected read removes the entire transaction's writes. Later reads can then observe a different predecessor. The indexed tentative result can retract. The [interleaving test](../../tests/engine/test_epoch.py) allows a lower-order proposal to arrive late and verifies that no tentative winner reaches the finalized view.

Two trusted producers each append one batch and a seal in a single transaction per epoch. They must seal in order, including empty batches, and never revisit a sealed epoch. Only the prefix sealed by both producers is final. A missing producer stalls every key. Safe lane replacement requires fencing, progress tracking and recovery. The reference retains all history and joins earlier writes for each key. It does not implement workflow admission or provider dispatch. The runtime uses keyed certification to avoid requiring a global batch frontier.

## Verification

[Certification](https://github.com/sjwiesman/mz-agents/blob/78c90ebb25b1fda406d5b9c1105fc1f590215cb7/formal/spec/Certification.tla) checks overlap, stale predecessors and persistence before dispatch. [Cut](https://github.com/sjwiesman/mz-agents/blob/78c90ebb25b1fda406d5b9c1105fc1f590215cb7/formal/spec/Cut.tla) checks writer entrance, draining and cutoff publication. The [Lean model](https://github.com/sjwiesman/mz-agents/blob/78c90ebb25b1fda406d5b9c1105fc1f590215cb7/formal/lean/Model.lean) states the corresponding interval and retention obligations. These checks assume trusted writers, unique ticket IDs and strict snapshots. They do not model provider internals or predict throughput.

The [intent tests](../../tests/baseline/test_certification.py) check indexed lookups, partial overlap, session loss and recovery. The [multi-runtime tests](../../tests/baseline/test_optimistic.py) compete on one predecessor, one shared commit and one budget unit. They count physical successors, exercise a busy socket and suspend a reader across collection. [Parallel tests](../../tests/engine/test_parallel.py) cover lost replies, provider overlap and independent pinned timestamps.

## Local measurements

Run from the repository root with `MZ_URL` set to the target database. Each script creates and drops scratch databases. Both use local simulated work and need no provider credentials.

```sh
uv run python -m scripts.occ_bench --count 8
uv run python -m scripts.epoch_bench
```

On local Materialize v26.47.0, the [process benchmark](../../scripts/occ_bench.py) used a 100cc cluster. One announce, indexed validation and closure took 102.9 ms. Two sessions together took 145.8 ms on disjoint keys with both certified, and 156.3 ms on one key with both rejected. Those are median wall times across seven rounds after warmup. Both sessions kept their proposals open through both validation reads. These timings exclude a business write, backoff and retries.

Each topology then ran a warmup and two batches of eight owners. The timer starts with the input insert and ends when all eight outputs are valid. Each simulated provider request sleeps for 250 ms and returns its worker PID. Each independent batch produced eight durable operations. Every shared batch produced one. Ticket counts include aborts and can include late speculation across a batch boundary.

| Runtime processes | Workers per runtime | Independent seconds | Worker PIDs responding | Independent tickets | Shared seconds | Shared tickets |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 9.00 | 1 | 32 | 4.69 | 19 |
| 1 | 2 | 6.43 | 2 | 32 | 4.95 | 26 |
| 2 | 1 | 6.98 | 2 | 37 | 4.41 | 26 |
| 2 | 2 | 6.31 | 4 | 44 | 5.65 | 53 |

For these jobs, start with one runtime and two workers. Four workers across two runtimes did participate, but doubling the worker count from two yielded little additional throughput. The shared workload issued 53 tickets with four workers and 19 with one. A larger workload should measure the benefit of partitioning subscription hints by owner while retaining cross-runtime certification for shared resources and budgets. These are single batches on one machine. They do not establish linear scaling or tail latency.

The [epoch benchmark](../../scripts/epoch_bench.py) measures a different operation. Two producer sessions append disjoint halves of a batch concurrently. The elapsed time includes both seals and a read of the indexed finalized count. Each row expects an absent key and writes a value. Each batch uses new keys. The table gives medians of three measured batches per shape after one warmup.

| Proposals | Keys | Final winners | 100cc ms | 800cc ms |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 16 | 16 | 50.6 | 71.8 |
| 128 | 128 | 128 | 77.8 | 89.0 |
| 128 | 16 | 16 | 72.1 | 121.4 |
| 128 | 1 | 1 | 208.1 | 190.0 |

Batching amortizes the round trips, although a hot key increases the recursive join work. This experiment excludes worker evaluation, provider operations, retries and retention. Comparing these numbers directly to the workflow durations would overstate what a batch resolver can deliver. Its most important open problem is how to close epochs safely when a producer disappears.
