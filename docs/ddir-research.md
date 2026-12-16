# What can a workflow remember?

**Research on the DDIR branch, December 2026.** These [experiments](../research/ddir/) run alongside the [installed engine](../src/mz_workflows/ddir/engine.py). They leave the runtime and SDK unchanged.

Imagine a freight desk willing to pay up to $5 per pallet. Every worker is busy. The price goes from $9 to $4 and back to $9.

| Question | Answer when a worker is free |
| --- | --- |
| What can I buy now? | Nothing at that price. A live workflow has the right semantics. |
| What was the first offer I could take? | $4, with the exact source time and terms. A standing rule can remember it. |
| Did that price hold for a full minute? | No, if it lasted only a few milliseconds. A scheduled check can tell. |
| Did I get space on the truck? | Only if an allocation won at the same time. Remembering a price alone gives no right to use it. |

**Recommendation.** Ship the simpler worker matcher first. Prototype one new user concept, a view that keeps the first eligible row per business key. Keep general OCC as a reference while we test a smaller conflict rule. Keep multi-resource admission separate.

## What changes when a view can remember

[Frank McSherry's Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) describes a way to make a decision from the previous state and all the changes at one logical time. Two histories can end with the very same live inputs and different outcomes. A dataflow can keep just the state that tells them apart.

A **cut** here means a complete group of updates at one timestamp. A frontier past that time tells us the group is complete. Arrival order inside the group has no meaning. A +1 and a -1 for the same row in the same cut cancel. A row present for one complete cut counts, even if the consumer processes several cuts in one batch.

DDIR gives us three different ways to express time. Mixing them up would change what a workflow means.

| Mechanism | Question | Example |
| --- | --- | --- |
| Root `var` and `set` | What should the next time remember? | Keep the first accepted offer. |
| A nested recursive scope | What agrees within this cut? | Find all nodes reachable from the current roots. |
| `delay` | At which later time should this change count? | Wake a rule after a price has held for a minute. |

An ordinary join keeps reacting to both sides. To **freeze** a decision we publish the closing state now, carry it forward, and use the prior state to exclude keys that already won. A permanent input that remains true for a week must not cause a week of repeated charges. The runtime already does this for [approval choices](../src/mz_workflows/ddir/admission.ddp). Today those choices resolve an existing pending decision with preset alternatives and save the evidence. A standing rule can also bind a new value supplied by a future offer.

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

The smallest implementation is [first.ddp](../research/ddir/first.ddp). Its input is a live relation plus a timestamp pulse. A count guards uniqueness. An anti-join removes earlier winners. Only fresh candidates join the pulse. Feedback stores the ID, payload and time. No worker, OCC ticket or later recheck of the live price is involved in this local transition.

**Observed with Materialize.** The [live test](../research/ddir/first.py) subscribes to an indexed view, waits for its initial snapshot, pauses consumption, then writes the two price changes in separate transactions. It verifies the current price is already $9 before draining the subscription. In one run the offer appeared at 1797382771503 and disappeared at 1797382771519. DDIR kept $4 at the earlier time. The adapter uses the runtime's [cut reader](../src/mz_workflows/ddir/bridge.py) and a separate DDIR program. No Python workflow ran. The output was read from DDIR. Wiring that result into the normal SDK and SQL mirror is future work.

## Two variations worth separating

### Wait for a stable offer

[stable.ddp](../research/ddir/stable.ddp) records the start of each uninterrupted run of the same payload. Schedule a copy for start + duration. Retraction before that time schedules a matching negative change. At equality they cancel. A change from $4 to $5 and back starts a new run. Decide what equality means in the upstream projection. Including a constantly changing timestamp could prevent a match forever.

The [frontier test](../research/ddir/test_probes.py) starts two offers at time 1, withdraws one at 900001 and seals both inputs to 1000001 in a single request. The other offer produces one receipt at 900001. No intervening clock messages or polling are needed. The frontier still has to advance. If the source stalls, the rule waits.

This suggests composing a view of stable candidates with capture. A cool-down after an accepted event is another use of scheduled retractions. A race between approval, cancellation and expiry can first reduce eligible branches by explicit priority and then capture the winner. Declare the tie rule. Keep the existing atomic release or conversion of provisional holdings when a decision has resources attached.

### Admit at the moment of eligibility

[standing.ddp](../research/ddir/standing.ddp) goes further. It takes instructions and live quotes with a gross pallet limit. For each lane, subtract earlier bookings, gather current candidates in priority and ID order, and use `foldscan` to pass the remaining room to the next candidate. A large order can wait while a smaller one fits. Each winner gets the exact quantity, price and time. This single transition makes the internal allocation and the capture agree.

| Cut | Change | Result in the test |
| --- | --- | --- |
| 1 | Four spaces, price $6, limit $5 | All wait. |
| 2 | Price $4 | Nine pallets cannot fit. Order 2 takes three. Order 3 needs two and waits. Order 4 expires on this cut. |
| 3 | Orders and price disappear | Order 2 keeps its booking. |
| 4–5 | Orders return with a duplicate quote, then an unready source | No new booking. |
| 6 | Five spaces, price $5 | Order 3 takes the two remaining spaces. Order 2 cannot spend again. |

No terminal rejection is recorded on expiry. A lower ceiling does not unwind earlier bookings. This example assumes the input supplies a **gross** limit. For a current inventory sample that already reflects prior purchases, subtracting all bookings again would double count. Keep the [sample coverage rules](../src/mz_workflows/ddir/samples.ddp) for that case.

The fold is sequential inside each changed lane. Different lanes can run independently. Collecting a hot lane can revisit every candidate. This is incremental across lanes and cuts, with no guarantee of incremental work *within* a changed list. A multi-leg transaction cannot independently win half its legs. For example, two debits of 6 against 10 yield one success in serial order. Vetoing every debit on an overloaded account yields zero. Both respect the limit, with different business outcomes. Keep [ordered admission](../src/mz_workflows/ddir/admission.ddp) for the current policy.

Do not expose a free-standing balance mutator yet. To integrate, give standing requests and workflow requests one authority over each shared balance and define their order on ties. Two programs admitting against the same balance could each spend the last unit.

## A smaller runtime

### Match workers by rank

[Assignment](../src/mz_workflows/ddir/assignment.ddp) picks the oldest waiting owner and the lowest free slot, removes both and repeats inside a recursive scope. Neither choice changes the order of the rest. [rank.ddp](../research/ddir/rank.ddp) computes two sorted prefixes and joins them by position. If two slots are free, only the first two owners can match. Every selected job keeps the same snapshot, fairness and reservation rules.

`reduce(limit K, ...)` bounds the prefix passed to the ranking code. The backing arrangement still stores the queue. One group orders all owners, so this is still a global decision. K is a literal at program load. The installed listener admits workers dynamically. Establish a real pool bound or use an explicit dispatch batch size with more turns when work remains. An arbitrary cap could strand free slots on a quiet system.

### Keep OCC only where there is a race

A surprising property of the [pump](../src/mz_workflows/ddir/engine.py) is that it gives the [general resolver](../src/mz_workflows/ddir/resolver.ddp) a restricted set of transactions.

1. An assignment keeps its owner busy through its completion. Each accepted worker response writes one owner. Two valid concurrent responses cannot write that owner. A later assignment can start in the completion cut and sees that cut's changes.
2. Only ticket zero writes [source revision keys](../src/mz_workflows/ddir/admission.py), including withdrawals and readiness changes. Permanent proposals can read those keys. The source and owner namespaces are disjoint.
3. Competing final identities, absent output reads, pages and resource claims are resolved separately by admission. Ordinary results still pass through [graph validity](../src/mz_workflows/ddir/graph.ddp). A newly installed graph can already be stale.

Given valid pins and one completion per assignment, no returning worker can veto another worker in this first resolver. [guards.ddp](../research/ddir/guards.ddp) keeps just the most recent source change per guarded key. Reject a whole proposal if any of its keys changed after its pin, **including in this cut**. A change from A to B to A still invalidates it. This saves the recursive conflict loop and the persistent owner heads. The private `current` output becomes source versions only. The installed pump only trims that output.

This still performs optimistic validation. It relies on the scheduler for write exclusion. The [counterexample](../research/ddir/test_probes.py) sends two simultaneous writes to one owner. The general resolver retries ticket 2. The specialization accepts both. Before adoption, enforce one valid completion per active assignment, reject malformed pins and duplicate owners, and make the restricted write shape explicit at the input boundary. Keep the general resolver if we introduce speculative duplicate workers, shared writable nodes or multi-owner writes. The experiment does not retire old source keys or prove the new invariants.

### Keep the clocks straight

A DDIR worker epoch E is a snapshot pin. Source time M is in milliseconds. Multiple E can have the same M. A single E can also span a large jump in M. Scheduling a source deadline directly as an E would silently change when it fires. The vendored [language](../vendor/differential-dataflow/interactive/LANGUAGE.md#operators-that-read-time) supports multidimensional times, but root feedback needs a one-coordinate root. A pair of clocks does not solve this by itself.

For immediate capture, the existing pump already preserves distinct source changes. Install a rule before dispatch and stamp it with M. For scheduled source rules, try a second dataflow fed solely by the source subscription. Close it through the actual progress frontier, including idle progress. Drain outputs in timestamp order, feed each closed group into the workflow engine before dispatch for that time, and carry the original M in its payload. A feed can yield several expiry times. Never coalesce those into one final snapshot. A source-only stage cannot consume asynchronous worker decisions retroactively. Keep the current clock joins for worker-owned timers until there is a proven mapping.

### Other uses worth testing

| Idea | Why it could help | What would rule it out |
| --- | --- | --- |
| Use `lift` and strict/inclusive `half_join` on a one-time trigger | Compare the prior and closing values for a threshold crossing or pick a rate at event time. Keep only the resulting decision. | A delayed worker fetch needs an arbitrary older pin. A half-join reacts at the trigger's time. Keep `peek as-of` for worker reads. Test retractions explicitly since lifting them stamps their own update times. |
| Dispatch several funded jobs per lane | Scan a bounded priority prefix against remaining room, then reserve only actual assignments. [Budgets](../src/mz_workflows/ddir/budgets.ddp) allow one new job per shared lane per cut today. | Charging before matching leaks funds. Skipping a large request can starve it. Test under a full worker pool and shared cleanup budgets. |
| Consolidate keyed reads | The [quote benchmark](ddir-evaluation.md) used 687 peeks for 229 fetches. A tagged row could combine duplicate and value checks. Cache readiness at the assignment pin if small. | Missing keys in a blocked source still have to block. One fewer request may have little effect because the three peeks run together. Measure end-to-end time. |
| Advance a loop from saved edges inside DDIR | Recompose cached adjacent ranges when the outgoing and incoming states match. Invoke Python only for a missing transition. | Source history is irreversible. A workflow loop describes a computation that can change after an edit. Root feedback cannot stand in for replaying that computation. Check edits at the start, middle and end and suspension across a missing edge. |

## Measurements

Local Apple M4 Max, vendored release server. Values are milliseconds per cut, **median / p95**. The tables show the first run per configuration, with five warm-up cuts and 30 timed samples. A second run of the 4,096-owner case with one dataflow worker measured 23.21 ms versus 4.17 ms at the median. Times include the Python client, local server protocol, input sealing and [spin](../vendor/differential-dataflow/interactive/server/README.md). They exclude Materialize, mirror writes, worker code and server startup. These measurements compare operators within DDIR. They do not predict end-to-end latency.

| Dataflow workers | Free slots | Owners | Recursive pairing | Rank pairing |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 512 | 3.30 / 3.76 | 2.93 / 3.21 |
| 1 | 8 | 512 | 5.94 / 6.25 | 3.22 / 3.60 |
| 1 | 32 | 512 | 15.33 / 15.91 | 3.81 / 4.22 |
| 1 | 32 | 8 | 3.90 / 4.26 | 2.78 / 3.04 |
| 1 | 32 | 4096 | 23.08 / 24.30 | 3.97 / 4.32 |
| 4 | 32 | 4096 | 24.14 / 25.50 | 4.55 / 5.03 |

[Dispatch](../research/ddir/dispatch.py) loads the full graph, continuously returns assigned slots without a proof and drains the assignment tail inside the timer. The queue oracle checked every assignment across 700 cuts, including warm-ups and configurations omitted above. A separate randomized check changes drivers and includes partial returns and duplicate completions. The benefit grows when many slots are available. Four dataflow workers did not improve these small global reductions.

| Dataflow workers | Returning jobs | General resolver | Source guards |
| ---: | ---: | ---: | ---: |
| 1 | 8 | 1.67 / 1.97 | 1.34 / 1.59 |
| 1 | 64 | 7.43 / 8.17 | 5.67 / 6.34 |
| 1 | 256 | 26.57 / 27.47 | 20.64 / 21.75 |
| 4 | 256 | 25.69 / 28.04 | 20.40 / 21.81 |

[Guards](../research/ddir/guards.py) isolates the resolver. Four source keys change per cut. Jobs write distinct owners and check either zero or four source keys. A serial oracle checks exact accepted writes and retries outside the timer. The test uses synthetic valid pins. The public result and graph checks come from the separate integration run.

[Stable offers](../research/ddir/dwell.py) compares a clock join to `delay` on a source clock. With 10,000 unchanged offers on one worker, quiet cuts measured **1.05 / 1.15** versus **0.77 / 0.86**. Both captured all 10,000 offers at 37. This small improvement alone would be a weak reason to change clocks. The stronger result is the ability to skip empty times entirely and retain the exact deadline.

## Reproduce

Run from the DDIR checkout. The first group needs the vendored server only. The last two commands also need a local Materialize accepting the test connection or `MZ_URL`.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run pytest -q research/ddir
uv run python -m research.ddir.dispatch
uv run python -m research.ddir.guards
uv run python -m research.ddir.dwell

uv run python -m research.ddir.first
MZ_REQUIRED=1 uv run python -m research.ddir.check_runtime
```

The 13 research tests cover one and four workers, a serial model of 107 freight cuts, stable payloads, ambiguous keys, frontier jumps and the two-writer counterexample. The [integration harness](../research/ddir/check_runtime.py) substitutes both runtime experiments in process. All 22 selected DDIR tests passed, including an ABA race, admission, graph repair and provider delivery. The CLI starts a fresh interpreter and would load the installed program. The general resolver tests allow transactions outside the restricted contract. The harness excludes those two files.

## Order of work

1. Integrate rank matching with an explicit bound and a test for more connected slots than the bound. Compare time through the SQL mirror under backpressure.
2. Expose the first captured row as a workflow driver and indexed output. Hold every worker busy during the one-cut offer. Verify exactly one delivery request and its original terms after release. Include duplicate, blocked and withdrawn keys.
3. Validate the source guard specialization against the formal model and the full workload suite before removing any OCC machinery. Compare retained state with many short-lived owners.
4. Add stable intervals only after a source-time adapter passes the sparse frontier test with real subscription progress. Try standing allocation last, against a balance shared with ordinary final decisions.
