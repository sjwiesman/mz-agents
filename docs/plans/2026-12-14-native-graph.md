# An optimistic resolver for the general node graph

**I recommend continuing with native ordering as the research implementation.** The same resolver handles proof graphs, reservations and settlement while preserving incremental repair. Keep the deployed engine as a comparison until the cost of long histories and contention on shared keys is understood. The tests below cover the execution model under the uninterrupted-runtime assumption.

## What changed

The [reservation cycle](2026-12-14-reservation-cycle.md) now uses the [existing graph SQL](../../src/mz_workflows/runtime/sql/02_graph.sql) and the same SDK WebSocket exchange as the deployed engine. The [reference driver](../../tests/reference/cycle.py) calls the existing pinned graph evaluator, including its evidence checks, repair writer and span composition. The deployed runtime, protocol and SDK are unchanged.

1. **Record.** An invocation produces a batch of immutable nodes. A child ID refers to an earlier node in that batch or a reusable node at the pin. The driver appends the whole batch and its conflict keys in one blind insert. The owner head advances only when the batch includes a new root. A completed standalone helper reads the owner version and can populate reuse without moving the root.
2. **Resolve.** [Native-order SQL](../../tests/reference/prefix.sql) closes proposals in Materialize timestamp order with a deterministic ticket tie-break. [Node views](../../tests/reference/nodes.sql) unpack evidence only from survivors. Losing a root also loses every private helper and loop range in its batch. Rejection requires no rollback of a published child.
3. **Validate.** Winning the order does not certify external facts. The graph compares recorded witnesses with current inputs, answers, receipts and deadlines. Recursive invalidation crosses both immutable child edges and reads of other workflows. An internal candidate view supplies producer bytes for this calculation. The indexed public materialized view exposes only current completed returns.
4. **Repair.** The first affected position in each trace determines demand. Equal child results let SQL replace the binding and copy only the ancestor path. A changed loop boundary determines the next incoming state. A stop removes demand for the suffix. A suspended path authorizes only reached requests. The last complete tree remains available for reuse during suspension.
5. **Act.** [Request views](../../tests/reference/requests.sql) select declarations from the current graph. A future sleep publishes the reached declarations until the timer fires. Conflicting declarations of the same resource block the decision. A pending observation and an awaited action can run together. A step uses the same reservation and final authorization check to copy a validated child value locally. After settlement the caller reads the immutable value without a live edge to that child.

The ordering subscription and reservation subscriber each have one uninterrupted consumer. The evaluators split the indexed work stream by a stable hash of owner and resource. Hash collisions assign more work to the same evaluator. They cannot merge identities. Subscription overlap still leaves the resolver responsible for safety. All writes use inserts. Rejected proposals are removable through the existing maintenance views.

## What broke in the experiment

Truncating a loop to its waiting prefix originally discarded the only reuse path to its suffix. We paused at position zero, changed position 33 and restored the first input. All 64 transitions ran again. Keeping the last complete tree as a passive candidate reduced the resume to **one transition and seven replaced nodes**. Only the latest tree can publish or authorize action differences. A change to an unused suffix while paused schedules no work.

The [integration tests](../../tests/engine/test_native_graph.py) also cover a losing subtree, an equal helper result feeding three workflows, a changed result propagating downstream, a changed loop state that converges after two leaves, an early stop, and a nested loop with observation, hold, step, commit and cleanup. A separate timer test refreshes an observation, first to equal bytes and then to a different value. The live computation changes while the sealed answer stays fixed.

[Formal checks](../../formal/MODEL.md#native-order-proof-graphs) establish closure of reachable winning nodes under explicit edge assumptions, and check a bounded model of selection, suspension and rebinding. A proof connecting every SQL transition to these models remains open.

## Measurements

The [benchmark](../../scripts/graph_bench.py) runs on a local 100cc cluster, Materialize v26.47.0 and Python 3.13. See the [raw measurements](data/2026-12-14-native-graph.jsonl). These are short local comparisons with fixed input sizes. They do not establish a general throughput or latency bound.

### One edited position

Both engines use the same SDK loop, WebSocket meter, 128-transition batch limit and cold-result oracle. The deployed engine uses its regular application tables and publication step. The reference uses the event adapter and native ordering relay. Each starts one new loop per size, then edits a row in its second half five times. The edits change the witness and leave the outgoing state equal. Time starts after the edit and includes the final check for no more work. The table reports median edit times. Wire bytes cover the worker exchange only.

| Positions | Transitions run | Nodes replaced | Wire bytes | Native order (ms) | Deployed (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 1 | 6 | 809 | 509.4 | 762.1 |
| 128 | 1 | 8 | 811 | 497.0 | 770.6 |
| 512 | 1 | 10 | 818 | 506.3 | 775.3 |

In every edit both engines fetched one row and copied the same path. The reference took two successful rounds, one for the new leaf and one for the repaired root. The deployed engine also took a publication round. This comparison includes those different publication rules. The latency difference cannot be attributed solely to the conflict resolver. With a changed outgoing state, cost depends on how far the change propagates.

### Independent owners

The second workload drives the reference through live subscriptions. Each cohort inserts 16 new driver keys with eight transitions each. One warmup cohort precedes three timed cohorts per configuration, each on the same database as its warmup. Timings include insertion through observation of all outputs. Callback counts include speculative work observed up to that point. Each configuration starts with an empty database.

| Evaluators | Work delivery | Median transitions | Median cohort time (ms) |
| ---: | --- | ---: | ---: |
| 1 | All items | 128 | 4,648.5 |
| 4 | Every item to every evaluator | 512 | 7,428.8 |
| 4 | One hash partition per evaluator | 128 | 1,889.6 |

All configurations produced the same outputs. The four overlapping subscriptions did four times the useful computation. Splitting the work in SQL kept the same number of Python calls as one evaluator and completed the cohort about 2.5 times as fast. Routing is a performance choice. The conflict rule is identical in all three cases.

## Decision and remaining risks

Keep the single resolver for the next stage. A graph evaluation, including a loop repair, fits an ordinary transaction. It needs no new SDK operation or Python serialization across owners. A paused execution needs two distinct concepts in SQL, the tree that can act and the trees that can supply cached answers. Collapsing them lost incremental behavior in the pause test.

Three constraints matter before replacing the engine.

- **Hot keys and history.** The predecessor join retains successful accesses. The reference also retains every winning proof batch, even when it is outside the candidate set. Small changes in active membership give no bound on storage or work over old conflicting writes. The next experiment should hold live graph size constant, grow successful history and vary the fraction of operations sharing one budget bucket. Measure decision latency, arrangement bytes and losing proposals per successful action.
- **Parallelism.** Independent workers can submit concurrently. Each evaluator currently waits for its own verdict and rechecks demand before advancing. Hash partitioning saves duplicate execution but gives no work stealing or fairness on a hot partition. A single subscription orders complete timestamps. The fanout run exercises independent owners and says little about saturated shared buckets.
- **Publication.** Indexed outputs retract as soon as evidence goes stale. The deployed engine preserves the last published value while repair runs. A consumer requiring continuous last-known reporting needs that separate projection. A successful provider call can still outlive the proof that authorized it.

The experiment assumes complete local inputs with unique revisions, fixed workers, uninterrupted subscriptions, definitive provider replies and no upgrades. It uses the real SDK and local provider functions. Network failures and recovery are outside the research question.

## Reproduce

Use the local Materialize from the repository guide or set `MZ_URL`. Each command creates and removes scratch databases. Run the engine suites one at a time.

```sh
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_native_graph.py
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_cycle.py
MZ_REQUIRED=1 uv run pytest -q tests/engine/test_prefix.py
uv run python -m scripts.graph_bench
formal/lean/check.sh
formal/spec/check.sh NativeGraph Mut_Graph{Loser,Drop,Equal,Passive,Stale}
```
