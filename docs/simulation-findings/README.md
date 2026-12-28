# Simulation findings

The [coverage audit](../plans/2026-12-27-simulation-coverage.md) used `6e518620` as its baseline. The campaigns below run the extended simulator against the unchanged framework. The JSON files here preserve diagnostic evidence outside test discovery. The [simulation guide](../simulation.md) describes the generated coverage.

## Worker departure and evaluation timeouts

**The timeout is valid under the current contract. The simulator expects too much of a healthy departure.** The [departure schedule](departure.json) still reports `clean leave` for worker 2. Removing the departure produces the same expiry at the same time. All 16 answers arrive, including the correct price of `3` for `c0-1`. No committed effect was lost or repeated. No runtime behavior or timeout assertion was changed during the investigation.

Run from the repository root. The first command after the build returns a failure and writes the journal.

```sh
eval "$(scripts/build_ddir.sh --release)"
uv run --locked python -m tests.simulation.search replay docs/simulation-findings/departure.json --journal /tmp/departure.log
uv run --locked mz-workflows replay /tmp/departure.log
```

The trace combines the journal with the simulator clock at [assignment and dispatch](../../packages/runtime/src/mz_workflows_runtime/engine.py), receipt by the worker and closure. Times are virtual milliseconds from startup.

| Time | Event |
| ---: | --- |
| 861 | The original worker was lost. Its price evaluation is eligible again after the [one-second retry delay](../../packages/runtime/src/mz_workflows_runtime/ddp/program/failures.ddp). |
| 1,814 | Last closed timestamp before a gap in source progress. |
| 1,861 | The dataflow assigns the retry to slot 13 at this logical timestamp. Its 1,000 ms lease runs until 2,861. |
| 2,194 | The listener receives `Leave` from peer 15, the worker for slot 13. |
| 2,830 | The next progress update closes the gap and retires the slot. While processing the earlier timestamps, the engine dispatches the retry with **31 ms left**. |
| 2,845 | Worker 2 receives the invocation with 16 ms left. The engine receives lookup batches at 2,854 and 2,869. |
| 2,873 | Progress crosses 2,861 without a finished reply in the queue. The engine expires the evaluation. |
| 13,193 | The engine dispatches the next attempt to another worker after the longer retry delay. The price is recovered. |

The [timeout contract](../protocol.md#when-a-worker-or-its-code-fails) measures elapsed time from the assignment timestamp. [DDIR](../../packages/runtime/src/mz_workflows_runtime/ddp/program/failures.ddp) computes the deadline from that timestamp. [Engine.close](../../packages/runtime/src/mz_workflows_runtime/engine.py) can dispatch work from several earlier timestamps as one progress update arrives. The protocol permits [work to cross a departure](../protocol.md#how-a-worker-leaves). Here the **logical** assignment preceded retirement, though its **physical** dispatch followed receipt of `Leave`. That distinction matters for shutdown latency.

| Variation of the same schedule | Outcome for the price retry |
| --- | --- |
| Keep all workers in schedule process 3, or move their departure to 3,050 ms | Same expiry at 2,873 ms. The departure check stays silent. |
| Set the subscription tick to 950 ms | Dispatch at 2,780, finish at 2,843, normal departure. Ticks of 900 and 500 ms also passed. |
| Set the lease to 1,100 ms or the [listener default](../../packages/runtime/src/mz_workflows_runtime/listener.py) of 30,000 ms | Finish at 2,893, normal departure at 2,911. |
| Set the tick to 1,200 ms | The runtime dispatches and expires two evaluations in the same turn at 3,030, including one on a worker that was staying. |

All ten variations returned all 16 answers. The risk is real when progress stalls for most of a lease. A worker can have no execution time and still incur a retry. Changing the start of the lease would change the contract. A simulation follow-up should verify the assignment deadline, whether a finish was already queued, and eventual recovery before accepting any expiry during departure. Keep rejecting premature closure.

## Saga investigation

**No violation of the [saga contract](../coordination.md) was observed.** The original audit injected a false `compensated` publication. The old checker accepted it. The runtime itself returned `blocked` for that refusal. A separate [historical lost refund](../../tests/simulation/regressions/a-refund-is-lost.json) came from the simulated clerk supplying a charge receipt for a refund. Commit `5f7d264f` corrected the clerk. On replay, the refund became unknown after a disconnect, settled successfully with a JSON `null` receipt, and only then produced `compensated`.

The original three-step workload gave each saga exclusive keys. A 96-schedule search passed but could never check reuse across owners. The [tour generator](../../tests/simulation/generate.py) now lets an independent workflow race a saga for a charge or a packing operation. The [checker](../../tests/simulation/checks.py) tracks the acquirer and settlement times, verifies reversal order and checks incomplete histories even when no final output exists. The [provider check](../../tests/simulation/run.py) also verifies who earned every attempted inverse, including refused attempts.

I compared the provider calls, delivery history and public outcomes across **398 trips** in 26 two-step schedules from `enumerate_moods()` and 96 three-step schedules from `explore(seed, "tour")` for seeds 1 through 96. The counts below describe trips, which can exercise several behaviors.

| Behavior | Evidence |
| --- | --- |
| A provider explicitly refuses a refund | All 19 charge refusals during reversal and all 12 packing reversals that were refused produced `blocked`. |
| A charge refund first has an unknown outcome | Of 115 such refunds, 32 led to `compensated`, 52 to `blocked` and 31 stayed unresolved without a terminal output. No saga continued reversal past an unresolved inverse. |
| A saga uses a receipt acquired by another workflow | 51 trips reached a shipping refusal with a shared receipt and attempted to undo their own step. 33 compensated and 18 blocked. No attempt targeted the other owner's acquisition. |

All 143 trips reporting `compensated` had provider evidence of successful reversals of their own acquisitions in reverse order. These are bounded observations for the Python simulator, with at most three forward actions and one competing consumer per trip.

Repeat the three-step search from the repository root after building the server. The CLI counts schedules reaching each situation, so these counts differ from the trip totals above.

```sh
uv run --locked python -m tests.simulation.search explore --family tour --start 1 -n 96 --shrink-seconds 0
```

## Changed messages, wrong digests and missing numbers

CI run 247 and nightly run 4 reported 18 schedules, which the search reduced to 19 smaller ones. The [plan](../plans/2026-12-27-simulation-failures.md) has the diagnosis. The runtime had one defect and the simulator had four.

| Finding | Classification and evidence |
| --- | --- |
| Two pools whose keys differ in U+0000 and U+FFFD had one public balance. | **Runtime defect.** The bridge replaced U+0000 before publication. Both [rule validators](../contracts.md#keys) refuse it now, also from a worker that does not. The `keys` family compares every publication with the ledger. |
| A claim or a hold with a changed key, amount or list of takes broke `balanced`. | Checker error. The runtime charged what the message asked for. The simulator expected one seat per claim. It now [derives each balance](../simulation.md#properties) from the accepted rules. |
| A changed first hello broke `no leaks`, or `right then` after a rollback. | Checker error. The digest that comes first counts for the session, and the simulator assumed that of a healthy worker. It now models admission and compares answers with the code that really ran. |
| Two reduced schedules had holds that waited forever. | Checker and reduction error. The reduction had dropped the row with the limit of the pool, which is another cause than the original one. A smaller schedule has to keep the unusual events of the original. |
| One nightly shard never saw a person withdraw a settlement. | Missing coverage. The `settlements` family reaches it in 12 to 16 of about 31 runs in each of seven windows of 2,965 schedules. |

After the changes all 37 schedules pass with their original event still present, and so do the controls without the changed messages. The provider calls of the 18 originals are the same as in the CI reports. So are the published versions, except for line numbers in failures. In three runs the last answer has the same value but settles 16 to 30 ms earlier or later.

The search then ran with fresh seeds and with the ranges that had failed. No property broke in 2,965 random schedules from seed 61000000, 3,200 from seed 2470000, every single fault, all 1,232 switches of builds and 320 healthy controls.

## A refused replacement

[#65](https://github.com/sjwiesman/mz-agents/issues/65) has no injected fault. An order held one unit and changed to three. The local grant moved to three, the provider refused to change its reservation, and the workflow answered `short`. The reservation of one unit stays, as [documented](../../README.md#declare-actions).

**Checker error.** The simulator allowed for a refused undo only. It now replays the delivery log. A reservation can differ from the grant if the provider refused what the grant is for and no change succeeded since. The `replacements` family reached this in 289 of 400 schedules, and a mutant that takes the refusal for a success breaks `balanced`.

## Other observations

| Observation | Classification and evidence |
| --- | --- |
| A changed first Hello pins a digest that no remaining worker can serve. | [Original schedule](initial-hello.json), from seed 26 before the generator changed. All subsequent workers offering different code are refused under the [build contract](../protocol.md#builds). The old drain reported a timeout. The simulator [models the digest of each build](../simulation.md#properties), names the work that waits for a worker and keeps every other check. |
| Two bookings took the last place. | Workload error in the first booking generator, seed 48. A conditional counter posts on settlement. Requests started at 354 and 362 ms, then counted at 493 and 519 ms. The limit rose from one to five at 1,271 ms. The workload now pairs the count with a reusable permit for work in flight. |
| Four market runs reported a second settlement. | Checker error in the pilot, seeds 51, 59, 67 and 75. Promotion intentionally preserves the operation. The checker now requires a single transfer with the same owner, resource, target and receipt. |
| Two graph runs never became idle. | Workload timing in the pilot, seeds 13 and 29. Observations expiring every second could require refresh before the graph settled. The generator now gives observations five seconds and includes quiet intervals long enough for expiry. |
| Large payloads never produced an answer during initial bring-up. | The simulator had omitted the packet application from registration. All three pilot runs failed progress. The workload now registers and the search observes multi-piece frames and frames larger than initial credit. |

## Errors in the original simulator

The [audit probes](../plans/2026-12-27-simulation-coverage.md#reproduce-the-audit) inject incorrect data into the mirror. They measure checker sensitivity. None of the synthetic publications came from the actual runtime.

| Blind spot | Result after extending the simulation |
| --- | --- |
| Scheduling corruption could hide a wrong price even when the offending frame was never sent. | The price change triggers `right then` and `same end` in both controls. |
| A successful hold could be published as short. | `balanced` detects the mismatch. |
| A blocked saga could be published as compensated. | `saga` detects the mismatch. |
| One unknown shipment suppressed stock checks for unrelated reservations. | `balanced` detects the wrong usage with and without the unknown shipment. |
| The 90-second drain deadline could precede a valid 100-second recovery. | Both observation budgets now see the repaired price at 111,202 ms. |
| Slow connections and departures were mutually exclusive. All generated schedules had a clerk. Healthy schedules could still kill workers. | In 10,000 generated shop schedules, 1,138 now combine slow connections with departure, 835 have no clerk and zero healthy controls retain a scheduled kill. |

## Campaigns and limits

- All 113 simulation tests passed, including publication mutations and journal replay at one, two and four DDIR threads.
- During development, 160 generated workloads and 400 shop runs produced the departure finding. 63 runs reached a departure on a slow connection, 45 observed a rival waiting during doubt and 11 started a lookup.
- The first 48 schedules from `pairs` passed. Six were single-loss controls. The other 42 split evenly between cuts and connection freezes after the first loss.
- `explore --start 1 -n 54` passed across nine families. Six runs returned large payloads, two exceeded initial worker credit, and twelve committed simultaneous edits.
- A follow-up search with `random --start 201 -n 80 --shrink-seconds 0` found the same departure failure at seed 236. The remaining 79 passed. The search saved the original schedule and a report with 52 publication versions and eight provider calls.

These initial samples use a model of Materialize and the Python SDK. At that point the [plan](../plans/2026-12-27-simulation-coverage.md) still had open work on real SQL projection comparisons, duplicate and null keys, process signals and multiple SDKs, incompatible deployments, conflicting simultaneous settlements, agent tool calls, and tracking retained state after long churn. Freezing a connection only blocks worker traffic. Nightly automation is deferred.

## Extended simulation campaigns

For the named workload families below, run `uv run python -m tests.simulation.search explore --family NAME --start 1 -n 16 --shrink-seconds 0`. Each campaign covers seeds 1 through 16. The replay and publication mutation checks also run at the family index.

### Agents and tools (`agents`)

All 16 schedules passed. Each exercised delegation, acting and proposing tools, recovery from invalid arguments and a model that exhausts its turn budget. The random search now rotates across all families even when their number shares a factor with the sampling interval of five.

### Externally managed inventory (`warehouse`)

All 16 schedules passed. Thirteen exercised manual settlement, including three where a purchase took effect after the runtime gave up. No overselling or stranded reservations surfaced. No count changed while a snapshot was in flight in this sample.

### Resource accounting (`accounting`)

All 16 schedules passed. The initial checker misread the correction time as the call end in seed 13. The ledger dates usage from the original end. In-flight holds also retain their admission price and cancelled assignments can temporarily hold capacity without a delivery record. The revised model checks measured or estimated postings separately from those holds. No framework failure remained.

### Deployment compatibility

All 32 seeds in `test_upgrades.py` passed (1,280 generated commands). No unsafe switch or catalog mutation on rejection surfaced. The catalog supplies open operations and worker counts directly, so these histories cover the runtime checks independently of SQL execution.

### Timers and readiness (`timers`)

All 16 schedules waited and then woke, with no premature or missing output detected. The initial mutation check re-read a deliberately corrupted old version after it had been restored. Checking each publication once and checking the final head separately resolved this simulator-only failure.

### Retention and cleanup

All eight histories in `test_maintenance.py` passed the pin and trim checks. Both maintenance strategies drained each history while preserving every latest version, including tombstones. This covers the runtime's cleanup commands. Actual database query execution remains out of scope.

### Java and TypeScript workers

`uv run python -m tests.simulation.sdk --start 0 -n 128` ran 1,390 invocations per SDK. Both matched the model on every request sequence and outcome. The 128 sagas finished with 51 successes, 69 compensations and eight blocked reversals. The histories also reached 290 paused states, 107 sleeps and 199 wakeups.

**Resolved Java build issue.** With JDK 26 and protoc 36.2, the SDK compiled but the first application threw `ProtobufRuntimeVersionException` (generated 4.36.2, runtime 4.35.1). Changing `PROTOC` could reuse incompatible classes. The [build](../../sdk-java/build.sh) now fetches the compiler matching the resolved Java dependency, checks explicit overrides before cache lookup and includes the compiler version and executable digest in the class cache key. The campaign passes with the default compiler. A 36.2 override fails before a cached build can load.

### Combined verification

All 161 tests under `tests/simulation` passed in six local shards, including the publication mutations and journal replays. The SDK campaign runs separately. The samples found no new confirmed framework defect. Real Materialize and network behavior remain outside this campaign.

## Input repair during worker loss

**Resolved simulator timeout.** [CI run 52195168041](https://github.com/sjwiesman/mz-agents/actions/runs/52195168041/job/161403837522) found this in `recovery 2430150`. The price changed at 11,409 ms, before the runtime recorded the third loss at 11,470 ms. The repair prevented a visible failure. The simulator stopped at 102,409 ms even though the next legal retry was at 111,470 ms. The runtime published the correct answer, `6`, at 111,909 ms.

The simulator now derives retry deadlines from loss records even when no failure is published. The recovery sweep observes the crashes of a control run and moves repairs across each one. Mutations shorten the pauses or suppress wakeups to check both failure modes.

Replay the generated workload and the [minimized schedule](repair-during-loss.json) with the release server.

```sh
uv run --locked python -m tests.simulation.search explore --family recovery --start 2430150 -n 1
uv run --locked python -m tests.simulation.search replay docs/simulation-findings/repair-during-loss.json
```

Both schedules passed and their journals replayed identically with one, two and four DDIR threads. All 20 recovery seeds from 2430140 through 2430159 and all 163 simulation tests passed.

## Process isolation across a build rollback

**Resolved framework defect.** [CI run 245](https://github.com/sjwiesman/mz-agents/actions/runs/52199556411/job/161417959440) on `3f6fafef` found `alone` in seed 2450283 (`original-7b2781259b04.json`). The [protocol](../protocol.md#who-is-to-blame) requires the next attempt after two consecutive process deaths to run alone. Neither order was deleted and neither evaluation answered between the two deaths.

| Virtual ms | What the original runtime saw for order `o1` |
| ---: | --- |
| 191 | Build 2 starts the evaluation. |
| 239 | Rollback to build 1 restores a suspended evaluation waiting for a provider. The order is still present. |
| 259 | The first process loss arrives. The evaluation is neither running nor requested at this cut. |
| 286 | A provider reply makes the evaluation necessary again. |
| 349 | The next process loss arrives. The engine counts only one death. |
| 1,349 | The next attempt starts without isolation. Order `o0` has the same problem at 1,498 ms. |

The old join to `concerned` dropped the first death because the running assignment ended during the gap in evaluation demand. [blame.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/blame.ddp) now checks driver presence and source readiness for owners with a loss. The provider reply does not count as an answer from the evaluation.

The original retries happened to have no neighbors. The [diagnostic schedule](rollback-isolation.json) adds an unrelated order at 1,355 ms. Before the fix process 11 accepted it on slot 19 while `o1` still ran on slot 18. After the fix the order starts at 1,443 ms when `o1` releases the process. Both affected orders retry alone and return `11`. The unrelated order returns `2`.

```sh
uv run --locked python -m tests.simulation.search random --start 2450283 -n 1 --shrink-seconds 0
uv run --locked python -m tests.simulation.search replay docs/simulation-findings/rollback-isolation.json
uv run --locked python -m tests.simulation.search explore --family isolation --start 70 -n 30 -j 2
```

The same CI run also found `progress` in recovery seed 2450010. This repeats the [simulator timeout](#input-repair-during-worker-loss) fixed in `1dfe1991`. The old simulator stopped at 102,418 ms. The earliest legal retry was at 111,430 ms. The current simulator observed the correct answer `3` for `c` at 112,032 ms.

The job was cancelled before artifact upload. Both regenerated originals match the schedule hashes printed by CI. Their journals and the diagnostic variant replay identically with one, two and four DDIR threads.

**Verification.** Before the fix four generated rollback schedules allowed another job to share the retry. Two further schedules lost history on a duplicate driver and a temporarily blocked source. After the fix all 30 isolation schedules from seeds 70 through 99 passed. Twelve ran a previously suspended job alone under contention. Three saw a loss in the same cut as suspension. Three each exercised ambiguous keys, unconfirmed absence, retirement with losses, and deletion during an assignment.

The [blame model](../../formal/spec/Blame.tla) checked 52,767 distinct states. Its eight mutations violated the expected invariants or liveness property. The [Lean proof](../../formal/lean/Isolation.lean) covers unbounded sequences of cuts.

All 179 simulation tests and 13 DDIR assignment tests passed locally. The 34 TLC models held, all 176 mutations produced their expected violations, and the Lean audit passed. Real Materialize and network checks remain in CI.
