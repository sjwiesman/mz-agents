# One ordering stream for materialized workflows

The installed engine uses the [native order resolver](../../src/mz_workflows/runtime/sql/prefix.sql). Keep a single uninterrupted runtime with many concurrent readers and writers. The [certification implementation](../../tests/baseline/README.md) is a test comparator outside the package. The SDK still evaluates stateless Python functions and asks for missing variables over the existing WebSocket protocol.

Counting all Python and SQL lines under `src/mz_workflows/runtime`, including comments, the installed runtime shrank from 3,128 lines at `3ce6b64` to 2,368. This excludes the SDK and the comparison harness.

## What is fundamental

[Frank McSherry's transaction experiment](https://github.com/frankmcsherry/blog/blob/master/posts/2025-04-27.md) motivates the separation between submission and deciding which writes count. The workflow engine adds a second question. Even after a proposal wins, does the evidence for its result still hold?

Consider two workers proposing changes to the same invoice. Each reads a single Materialize timestamp, including the closed transaction prefix. Neither checks whether another worker is writing. Each appends its complete proposal. One relay tells Materialize the native timestamp of every proposal below a subscription progress frontier. SQL resolves each whole timestamp, breaking ties by ticket. Only surviving predecessors can invalidate the next proposal. A winner can still refer to a receipt or invoice that has since changed. The graph retracts that output and schedules the repair. No permanent action follows from winning alone.

| Write | Ordinary conflict keys | Additional condition |
| --- | --- | --- |
| Evaluate or repair | Fresh batch ID, root version and referenced resources | A detached result reads the root version. A root replacement advances it. SQL checks transitive evidence continuously. |
| Reserve | Owner proof read, resource write and fresh operation | All charged lanes must fit. Only one reservation can be open on a resource. |
| Settle | Resource and exact operation at the reservation epoch | The worker returns a definitive result, refusal or local skip. A newer owner cannot suppress this receipt. |
| Journal | Stream and request ID at prefix zero | Earliest binding wins. Rank surviving entries by their immutable ordering pairs. |

The deployed runtime has three mutable relations for transaction history. Writers append to `accesses`. The relay appends to `assignments`. One maintainer copies a retained image into `checkpoints` and deletes obsolete rows selected by indexed views. Installation also records the manifest, drivers, limits and observation TTLs. Only the input projection depends on the application schema.

## How work keeps moving

An unchanged eligibility row is insufficient as a subscription key. A detached leaf can land while the same owner still needs evaluation. A reservation can lose while the request remains eligible. A proof can win after an external change and immediately need replacement.

[Dispatch](../../src/mz_workflows/runtime/sql/requests.sql) includes the last closed attempt in the identity of each evaluation or reservation hint. Workers append without waiting for a verdict. A later positive diff wakes another indexed probe whenever work remains. Compaction may produce an extra probe. A provider notification is different. It depends only on an open operation, with stable identity until settlement. Rechecking authorization immediately before dispatch can turn it into a zero-cost skip. A single live subscriber owns delivery.

The [parallel test](../../tests/engine/test_parallel.py) pauses publication, feeds ten owners to two sockets, checks for ten pending tickets and no output or provider calls, then releases the feed. All ten await the same commit. The test requires one operation and ten matching receipts.

## Concurrent reservations

The [first history benchmark](2026-12-14-history.md) treated a meter as an ordinary exclusive key. Four independent actions could afford to run together but competed for a single version at both reservation and settlement.

For a lane with ten units of capacity, suppose four are active and twenty have ever been reserved. The new quote ceiling is twenty-six. Three concurrent proposals costing three each can admit two requests. A request that loses on its resource or another quota spends nothing. Refunds only lower active usage. A delayed proposal retains its old ceiling through a refund or a checkpoint. Each new quote can use the newly freed room. Settlement needs only the operation and resource.

[Formal checks](../../formal/MODEL.md#shared-quota-admission) cover safety and compaction of this counter. [The SQL comparison](../../tests/engine/test_quota.py) checks a randomized serial oracle, overlapping lanes, resource conflicts and delayed proposals after a skipped delivery and a partial refund.

### Four owners on one meter

The [same benchmark](../../scripts/history_bench.py) ran sixteen waves of four real SDK actions against a local Materialize v26.47.0 cluster of size 100cc. Every wave submitted four proofs together, then four reservations, then four replies. Capacity was sufficient at the initial read. Checkpoints ran every four waves. Results come from the [earlier run](data/2026-12-14-history.jsonl) and the [shared quota run](data/2026-12-14-shared-quota.jsonl).

| Resolver | Actions | Closed batches | Rejections per action | Decision ms per action | Maintenance ms per pass |
| --- | ---: | ---: | ---: | ---: | ---: |
| Exclusive bucket versions | 64 | 144 | 3 | 349.7 | 367.9 |
| Cumulative ceilings | 64 | 48 | 0 | 120.4 | 389.6 |

The reduction from nine to three batches per wave follows from admitting all four compatible requests and settling each reply independently. Each checkpoint left eight nodes, four operations and an empty tail. Timing sums proposal insertion, ordering and verdict reads and divides by the number of completed actions. It excludes evaluation, remote execution and maintenance. These separate runs establish the difference in required rounds for this schedule. Timings include local scheduling and transport costs. They do not predict latency under sustained overload.

To reproduce the shared configuration, set `MZ_URL` to a disposable local cluster and run the following from the repository root.

```sh
uv run python -c 'import asyncio,os; from scripts.history_bench import measure; asyncio.run(measure(os.environ["MZ_URL"],4,True))'
```

## What stays above the core

* The [graph](../../src/mz_workflows/runtime/sql/graph.sql) handles roots, helpers, loop leaves and internal ranges. Equality cuts off recomputation while new child identities preserve evidence. A passive tree remains available through suspension. Only current returns appear in the indexed materialized view.
* Awaited actions, observation refresh, local step sealing and releases use the same reservation path. A future timer can establish the current desired set. Last known successful holdings survive incomplete work.
* Claims, ordered workflows, reviews, conversations and saga compensation remain application patterns. A [journal](../../src/mz_workflows/runtime/journal.py) submission can return before ordering. Obtaining a position requires the feed and an indexed result. A caller cannot claim a seat synchronously before that feed starts.
* Agents still use the public loop, reads and effects. The runtime has no knowledge of prompts, tools or subagents.

## Limits and next measurement

Use one installation per experiment. Restart, upgrades, uncertain external effects and automatic retries are outside this contract. A provider must respect its declared upper bound. A worker limit controls socket concurrency. The runtime buffers hints in memory without coordinating owners. There is no guarantee of fairness or a bounded queue.

Resolution selects a deterministic greedy set. A large early request can exclude several smaller ones. The recursive quota join compares prior winners on a shared key. Checkpointing bounds the tail but copies the full retained image. A journal ranks a growing partition and retains one binding per ID. Measure long hot partitions and large retained images before making a scaling claim. The correctness tests establish neither constant cost nor a general proof of the SQL implementation.

One scripted shipment run timed out with an evaluation still visible after its first observation. Seven instrumented runs completed both turns. The dispatch subscription now requests progress notifications, and the full nine-scenario gallery passed on rerun. The failure did not reproduce, so the root cause remains open. These agent checks used local model fixtures and real WebSocket workers.

See [the protocol](../protocol.md) for pin, delivery and maintenance details. Run database suites one file at a time as in the [regression inventory](../../PLAN.md#regression-inventory).
