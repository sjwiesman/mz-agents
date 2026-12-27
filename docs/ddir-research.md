# What can a workflow remember?

**Research on the DDIR branch, December 2026.** The [installed engine](../packages/runtime/src/mz_workflows_runtime/engine.py) finds the next job in an index and guards what it publishes. The [source-time experiments](https://github.com/sjwiesman/mz-agents/tree/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir) are standalone. The SDK has no capture API.

Imagine a freight desk willing to pay up to $5 per pallet. Every worker is busy. The price goes from $9 to $4 and back to $9.

| Question | Answer when a worker is free |
| --- | --- |
| What can I buy now? | Nothing at that price. A live workflow has the right semantics. |
| What was the first offer I could take? | $4, with the exact source time and terms. A standing rule can remember it. |
| Did that price hold for a full minute? | No, if it lasted only a few milliseconds. A scheduled check can tell. |
| Did I get space on the truck? | Only if an allocation won at the same time. Remembering a price alone gives no right to use it. |

**Next research question.** Can a view that keeps the first eligible row per business key serve as a workflow driver? Keep multi-resource admission separate.

## What changes when a view can remember

[Frank McSherry's Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) describes a way to make a decision from the previous state and all the changes at one logical time. Two histories can end with the very same live inputs and different outcomes. A dataflow can keep just the state that tells them apart.

A **cut** here means a complete group of updates at one timestamp. A frontier past that time tells us the group is complete. Arrival order inside the group has no meaning. A +1 and a -1 for the same row in the same cut cancel. A row present for one complete cut counts, even if the consumer processes several cuts in one batch.

DDIR gives us three different ways to express time. Mixing them up would change what a workflow means.

| Mechanism | Question | Example |
| --- | --- | --- |
| Root `var` and `set` | What should the next time remember? | Keep the first accepted offer. |
| A nested recursive scope | What agrees within this cut? | Find all nodes reachable from the current roots. |
| `delay` | At which later time should this change count? | Wake a rule after a price has held for a minute. |

An ordinary join keeps reacting to both sides. To **freeze** a decision we publish the closing state now, carry it forward, and use the prior state to exclude keys that already won. A permanent input that remains true for a week must not cause a week of repeated charges. The runtime already does this for [approval choices](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp). Today those choices resolve an existing pending decision with preset alternatives and save the evidence. A standing rule can also bind a new value supplied by a future offer.

SQL with a durable upstream booking table could also supply these outcomes. Here the application can start with only current views. There is no workflow journal to append or replay.

## One proposed SDK addition

The following is a design sketch. Only the DDIR behind it runs today.

```python
# The indexed view joins active instructions to quotes, filters out
# prices above the limit and returns at most one offer per instruction.
eligible = app.view("desk.eligible_offers", "instruction_id", Offer)
first_offer = app.capture(eligible)

@app.workflow(over=first_offer, commit=[send_booking])
async def dispatch(ctx: Ctx, offer: Offer) -> str:
    return await ctx.commit(send_booking, offer)
```

The application defines the predicate in an ordinary view. The rule is installed with the app. Its result behaves like another keyed view, so a workflow can use it as a driver or read it beside live inputs. The action must use a stable business identity and the provider must honor the terms for a real booking. A provider can still refuse. The prototype records an internal decision and sends nothing.

Why install the rule up front? A call inside Python can start watching only once the registration takes effect. A worker that gets a slot after the price has risen cannot recover an earlier offer from the current view. Pinning every queued invocation to the time it first wanted work would keep old snapshots alive and still leave the meaning of competing offers unclear. Keep assignment pins for live work.

This keeps the existing primitives useful. A `step` can freeze an answer Python actually obtained. A `finalize` proposal can bind a decision after the worker returns. Neither can observe a quote the worker never saw. A `maintain` driven by a captured row would remain in force as long as that row drives it. Join the capture to live cancellation or fulfillment data if the hold should end. For a business instruction that must always use today's terms, stay with a live view.

A first version could use these rules.

- Count the first complete, ready cut from installation onward, including an eligible initial snapshot. No claim about earlier history. Missing, duplicate or blocked input cannot win. Readiness must be explicit in the input adapter.
- Use one key per instruction lifetime. A new attempt needs a new key. Withdrawal removes eligibility. Reappearing before capture can still win. After capture, changes cannot rewrite the receipt. Include a quote ID and all terms that must be frozen in the payload.
- Preserve the source timestamp as provenance. Keep it separate from the later worker's read pin. New live reads use that worker's snapshot. The workflow cannot fetch arbitrary historical rows from the capture time.
- Publish the result as an indexed view. Retain the binding while its identity can recur. One receipt per winning ID can still grow without bound. Dropping the receipt on withdrawal would allow a second win.

The smallest implementation is [first.ddp](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/first.ddp). Its input is a live relation plus a timestamp pulse. A count guards uniqueness. An anti-join removes earlier winners. Only fresh candidates join the pulse. Feedback stores the ID, payload and time. No worker, OCC ticket or later recheck of the live price is involved in this local transition.

**Observed with Materialize.** The [live test](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/first.py) subscribes to an indexed view, waits for its initial snapshot, pauses consumption, then writes the two price changes in separate transactions. It verifies the current price is already $9 before draining the subscription. In one run the offer appeared at 1797382771503 and disappeared at 1797382771519. DDIR kept $4 at the earlier time. The adapter uses the runtime's [cut reader](../packages/runtime/src/mz_workflows_runtime/bridge.py) and a separate DDIR program. No Python workflow ran. The output was read from DDIR. Wiring that result into the normal SDK and SQL mirror is future work.

## Two variations worth separating

### Wait for a stable offer

[stable.ddp](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/stable.ddp) records the start of each uninterrupted run of the same payload. Schedule a copy for start + duration. Retraction before that time schedules a matching negative change. At equality they cancel. A change from $4 to $5 and back starts a new run. Decide what equality means in the upstream projection. Including a constantly changing timestamp could prevent a match forever.

The [frontier test](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/test_probes.py) starts two offers at time 1, withdraws one at 900001 and seals both inputs to 1000001 in a single request. The other offer produces one receipt at 900001. No intervening clock messages or polling are needed. The frontier still has to advance. If the source stalls, the rule waits.

This suggests composing a view of stable candidates with capture. A cool-down after an accepted event is another use of scheduled retractions. A race between approval, cancellation and expiry can first reduce eligible branches by explicit priority and then capture the winner. Declare the tie rule. Keep the existing atomic release or conversion of provisional holdings when a decision has resources attached.

### Admit at the moment of eligibility

[standing.ddp](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/standing.ddp) goes further. It takes instructions and live quotes with a gross pallet limit. For each lane, subtract earlier bookings, gather current candidates in priority and ID order, and use `foldscan` to pass the remaining room to the next candidate. A large order can wait while a smaller one fits. Each winner gets the exact quantity, price and time. This single transition makes the internal allocation and the capture agree.

| Cut | Change | Result in the test |
| --- | --- | --- |
| 1 | Four spaces, price $6, limit $5 | All wait. |
| 2 | Price $4 | Nine pallets cannot fit. Order 2 takes three. Order 3 needs two and waits. Order 4 expires on this cut. |
| 3 | Orders and price disappear | Order 2 keeps its booking. |
| 4–5 | Orders return with a duplicate quote, then an unready source | No new booking. |
| 6 | Five spaces, price $5 | Order 3 takes the two remaining spaces. Order 2 cannot spend again. |

No terminal rejection is recorded on expiry. A lower ceiling does not unwind earlier bookings. This example assumes the input supplies a **gross** limit. For a current inventory sample that already reflects prior purchases, subtracting all bookings again would double count. Keep the [sample coverage rules](../packages/runtime/src/mz_workflows_runtime/ddp/program/samples.ddp) for that case.

The fold is sequential inside each changed lane. Different lanes can run independently. Collecting a hot lane can revisit every candidate. This is incremental across lanes and cuts, with no guarantee of incremental work *within* a changed list. A multi-leg transaction cannot independently win half its legs. For example, two debits of 6 against 10 yield one success in serial order. Vetoing every debit on an overloaded account yields zero. Both respect the limit, with different business outcomes. Keep [ordered admission](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp) for the current policy.

Do not expose a free-standing balance mutator yet. To integrate, give standing requests and workflow requests one authority over each shared balance and define their order on ties. Two programs admitting against the same balance could each spend the last unit.

## A smaller runtime

### Find the oldest job in an index

The [recursive reference](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/recursive.ddp) picks the oldest waiting owner and the lowest free slot, removes both and repeats. Neither choice changes the order of the rest. [Assignment](../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) gets the same pairs from an index. If two slots are free, only the first two owners can match. Every selected job keeps the same snapshot, fairness and reservation rules.

Ranking the line with `reduce(limit K, ...)` is shorter, but the limit applies only to what the function sees. DDIR still reads and sorts the whole group for every assignment. So the index counts the jobs in ranges of arrival times, and each free worker walks down six levels to its job. The work per assignment follows from the lists on that path, at most 256 entries on every level but the top, and not from the length of the line.

The table shows the time for each assignment with the matching rules alone, for one job that leaves the line and one that arrives. The jobs either arrived together or 7 ms apart.

| Jobs in line | Ranked, together | Ranked, apart | Index, together | Index, apart |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 0.7 ms | 0.7 ms | 1.3 ms | 1.3 ms |
| 10,000 | 1.8 ms | 1.3 ms | 1.3 ms | 1.6 ms |
| 100,000 | 13.2 ms | 7.6 ms | 1.3 ms | 1.7 ms |
| 1,000,000 | 194 ms | 172 ms | 1.7 ms | 1.9 ms |

The index has a price when many jobs arrive at once, because each of them changes six counts. A million jobs enter the ranked line in 15 to 16 seconds and the indexed one in 25 to 33. In the whole engine a run with a short line costs about 20 ms of CPU in DDIR either way, so the difference in the first row does not show.

A job derives its place from its arrival time and a hash, so no counter has to number the jobs in one place. The free workers are still ranked in one group, as this is a global decision. A [late connection test](../tests/ddir/test_assignment.py) keeps one slot busy while the other 39 join and checks that all free slots get work on that cut. A random test beside it compares the pairs with a plain list.

### Keep OCC only where there is a race

The [formal proof](../formal/MODEL.md#ddir-assignment-and-guarded-publication) identifies when a check of source revisions gives the same verdicts as the [general resolver](../tests/ddir/general.ddp).

1. Each workflow response writes one owner. The [pump](../packages/runtime/src/mz_workflows_runtime/engine.py) checks that every active slot and owner is unique and that each response matches its active assignment. A later assignment can start in the completion cut and sees that cut's changes.
2. Only [source edits](../packages/runtime/src/mz_workflows_runtime/ddp/program/guards.ddp) advance guarded keys, including withdrawals and readiness changes. Permanent proposals can read those keys. The inputs for revisions, reads and completed owners are separate.
3. Competing final identities, absent output reads, pages and resource claims are resolved separately by admission. Ordinary results still pass through [graph validity](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp). A newly installed graph can already be stale.

[Source guards](../packages/runtime/src/mz_workflows_runtime/ddp/program/resolver.ddp) keep just the most recent source change per guarded key. Reject a whole proposal if any of its keys changed after its pin, **including in this cut**. A change from A to B to A still invalidates it. The engine needs no recursive owner conflict loop, persistent owner version index or private current and retry outputs. Guarded source revisions, including absences, can still grow with the number of distinct keys.

The [counterexample](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/test_probes.py) bypasses the pump and sends two simultaneous writes to one owner. The general resolver retries ticket 2. The narrower rule would accept both. The installed pump rejects duplicate assignment or completion as a protocol error. Speculative duplicate workers, shared writable nodes or multi-owner writes would require arbitration again.

### Source time in the runtime

The [runtime](../packages/runtime/src/mz_workflows_runtime/engine.py) feeds each source cut at its native millisecond and seals all inputs through the last closed time. The [dataflow](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) uses `delay` for deadlines. [Dispatch](../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) uses `lift` to capture the time of a change, including a wake between two external inputs. Subtracting the lifted change one millisecond later bounds its lifetime. Projecting a retraction directly with `lift` would stamp it with a different time from the insertion.

A worker reads the exact assignment time. The [freshness check](../formal/MODEL.md#native-source-time) orders its later reply after source edits already committed when the reply arrived. A standing rule can capture an earlier offer. A worker cannot retroactively claim it. The [frontier tests](../tests/ddir/test_timeline.py) exercise sparse progress and a source change coinciding with a receipt.

### Other uses worth testing

| Idea | Why it could help | What would rule it out |
| --- | --- | --- |
| Use `lift` and strict/inclusive `half_join` on a one-time trigger | Compare the prior and closing values for a threshold crossing or pick a rate at event time. Keep only the resulting decision. | A delayed worker fetch needs an arbitrary older pin. A half-join reacts at the trigger's time. Keep `peek as-of` for worker reads. Test retractions explicitly since lifting them stamps their own update times. |
| Dispatch several funded jobs per lane | Scan a bounded priority prefix against remaining room, then reserve only actual assignments. [The ledger](../packages/runtime/src/mz_workflows_runtime/ddp/program/ledger.ddp) starts every call that fits and records what it holds only when a worker takes it. | Charging before matching leaks funds. Skipping a large request can starve it. Test under a full worker pool and shared cleanup budgets. |
| Consolidate keyed reads | The [quote benchmark](ddir-evaluation.md) used 687 peeks for 229 fetches. A tagged row could combine duplicate and value checks. Cache readiness at the assignment pin if small. | Missing keys in a blocked source still have to block. One fewer request may have little effect because the three peeks run together. Measure end-to-end time. |
| Advance a loop from saved edges inside DDIR | Recompose cached adjacent ranges when the outgoing and incoming states match. Invoke Python only for a missing transition. | Source history is irreversible. A workflow loop describes a computation that can change after an edit. Root feedback cannot stand in for replaying that computation. Check edits at the start, middle and end and suspension across a missing edge. |

## Measurements

Local Apple M4 Max, vendored release server. Values are milliseconds per cut, **median / p95**. Each configuration uses five warm-up cuts and 30 timed samples. Times include the Python client, local server protocol, input sealing and [spin](../vendor/differential-dataflow/interactive/server/README.md). The operator comparisons exclude Materialize, mirror writes, worker code and server startup.

| Dataflow workers | Free slots | Owners | Recursive pairing | Rank pairing |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 512 | 3.12 / 3.40 | 2.94 / 3.37 |
| 1 | 8 | 512 | 5.87 / 6.34 | 3.08 / 3.49 |
| 1 | 32 | 512 | 15.30 / 15.95 | 3.75 / 4.21 |
| 1 | 32 | 8 | 3.83 / 4.17 | 2.87 / 3.34 |
| 1 | 32 | 4096 | 22.96 / 24.13 | 4.04 / 4.33 |
| 4 | 32 | 4096 | 24.35 / 28.52 | 4.41 / 5.08 |

[Dispatch](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/dispatch.py) loads the full graph, continuously returns assigned slots without a proof and drains the assignment tail inside the timer. The queue oracle checked every assignment across 700 cuts, including warm-ups and configurations omitted above. A separate randomized check changes drivers and includes partial returns and duplicate completions. The benefit grows when many slots are available. Four dataflow workers did not improve these small global reductions.

| Dataflow workers | Returning jobs | General resolver | Source guards |
| ---: | ---: | ---: | ---: |
| 1 | 8 | 1.67 / 1.92 | 0.84 / 1.17 |
| 1 | 64 | 7.61 / 8.32 | 2.97 / 3.31 |
| 1 | 256 | 27.19 / 28.28 | 9.78 / 10.37 |
| 4 | 256 | 26.72 / 29.40 | 9.87 / 11.19 |

[Guards](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/guards.py) isolates the resolver. Four source keys change per cut. Jobs write distinct owners and check either zero or four source keys. A serial oracle checks accepted owner tickets and retries outside the timer. The comparison includes the narrower input records and removal of output indexes. It cannot isolate the cost of recursion alone.

### Time through the SQL mirror

The [quote benchmark](../scripts/compare_runtime.py) ran three times per version with four WebSocket workers and one dataflow worker. In the first two pairs we ran the baseline at `ad60968` first. We reversed the order for the last pair. Some runs overlapped TLC. Host load varied. Every run made 229 Python calls and 687 keyed peeks across 129 epochs.

These are the medians of each run’s p50 and p95 in milliseconds. The first two rows include the SQL mirror and polling for visible answers. The other rows time individual stages.

| Workload | General OCC and recursive pairing | Source guards and ranked pairing |
| --- | ---: | ---: |
| One order | 119.54 / 146.94 | 117.13 / 127.45 |
| Eight orders | 212.88 / 241.48 | 210.73 / 236.64 |
| Batch advancement | 8.70 / 13.21 | 7.67 / 9.71 |
| Nonempty SQL mirror write | 18.46 / 68.29 | 18.15 / 67.77 |

The median batch advance fell about 12%. End-to-end medians moved by only 1–2%, less than the variation between runs. The one-order p95 reached 207.84 ms on one run with the new engine. Five updates while holding an old read pin took a median 1,173 ms before and 1,169 ms after. The strongest evidence for a speedup is in the high-contention operator tests. These small quote runs do not establish a general latency improvement.

### Source-time experiment

[Stable offers](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/dwell.py) compares a clock join to `delay` on a source clock. With 10,000 unchanged offers on one worker, quiet cuts measured **1.05 / 1.15** versus **0.77 / 0.86**. Both captured all 10,000 offers at 37. This small improvement alone would be a weak reason to change clocks. The stronger result is the ability to skip empty times entirely and retain the exact deadline.

## Reproduce

The experiments live at [`c6908f9`](https://github.com/sjwiesman/mz-agents/tree/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir). Check out that commit to run them. The first group needs the vendored server only. The last three commands also need a local Materialize accepting the test connection or `MZ_URL`.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run pytest -q research/ddir
uv run python -m research.ddir.dispatch
uv run python -m research.ddir.guards
uv run python -m research.ddir.dwell

uv run python -m research.ddir.first
MZ_REQUIRED=1 uv run pytest -q tests/ddir
uv run python -m scripts.compare_runtime
```

The research tests cover one and four workers, a serial model of 107 freight cuts, stable payloads, ambiguous keys, frontier jumps and the two-writer counterexample. The [runtime suite](../tests/ddir/) covers the installed graph and compares the general reference separately.

## Open experiments

[Standing decisions and shared resources](plans/2026-12-15-standing-decisions.md) develops the SDK proposals and their validation cases.

1. Expose the first captured row as a workflow driver and indexed output. Hold every worker busy during the one-cut offer. Verify exactly one delivery request and its original terms after release. Include duplicate, blocked and withdrawn keys.
2. Add stable intervals only after a source-time adapter passes the sparse frontier test with real subscription progress. Try standing allocation against a balance shared with ordinary final decisions.
