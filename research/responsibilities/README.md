# What can an agent still promise?

December 20, 2026 · [Design and API recommendation](../../docs/plans/2026-12-20-responsibilities.md) · [Previous experiments](../agents/pressure.md) · [Tests](test_responsibilities.py)

The [five-layer prototype](../harness/README.md) turns these results into reusable Python functions and tests them against the installed SDK.

There is one item in the east depot. A transfer to the west may have succeeded. Neither depot can promise pickup. **The supplier can still promise one delivery from either location.** Two agents reading that fact independently can also promise the same item twice.

This is the problem I would build the harness around. A specialist can find alternatives. The owner of the stock, money or attention has to decide which promises can coexist. A receipt can change the answer long after the original agent returns.

We tested five applications, four ways to run them and separate stress cases for decisions that interact. All business data, effects, clocks, preferences and provider behavior are synthetic. Only the [50 structured model requests](observations.json) used an external service. The results below are paired comparisons on authored fixtures. We used published work to choose pressure points and did not run the cited benchmarks.

## A simulated month

[Five policies](cases.py) · [Environment and admission checks](world.py) · [Execution strategies](runner.py) · [Read tracking in DDIR](route.ddp)

Twelve subjects per application run for 720 hourly steps. At each step, the environment settles due receipts and applies edits together. Each runner chooses which subjects to evaluate. A changed decision may cause a local action. The environment generates future receipts from the actual actions taken by that runner. Every strategy must match the full scan on every input delta, changed decision and ordered effect, including intermediate transitions.

| Responsibility | Changed fields | Evaluations using explicit subscriptions | Evaluations tracking actual reads | Changed decisions | Observed outcomes |
| --- | ---: | ---: | ---: | ---: | --- |
| Get someone to a destination | 8,868 | 2,342 | 275 | 260 | 54 bookings, 24 refunds, 30 arrivals and 6 misses across 36 trips |
| Keep a service healthy | 5,330 | 1,665 | 1,401 | 1,290 | 174 canaries, 130 promotions, 44 rollbacks of trials, 62 escalations |
| Keep buyers supplied | 11,754 | 3,000 | 1,860 | 1,340 | 380 purchases of 720 units filled 360 daily goals |
| Protect an executive's attention | 13,977 | 4,815 | 3,450 | 3,300 | 390 interrupts, 420 digests, 150 expired messages, 240 clarification requests and 240 ignored |
| Install and supervise child agents | 16,514 | 4,850 | 1,603 | 1,365 | 222 installations and 414 internal drafts |

In this monthly travel fixture a ticket at the destination check counts as arrival. The separate [journey simulator](journey.py) models physical movement. In procurement a published price drops on a schedule, even without a counteroffer. The [market experiment](market.py) makes concessions part of the decision. The two assistant simulations also use different workloads. Do not add the results across experiments.

### Is it simpler or faster than Python?

| Runner | Policy evaluations | Distinct fields read across evaluations | Median seconds | What the runner does |
| --- | ---: | ---: | ---: | --- |
| Python scan | 43,200 | 157,070 | 0.147 | Evaluates everyone every hour |
| Python event handlers and SQLite | 16,672 | 65,838 | 0.698 | Subscribes to 46 named fields. Persists snapshots, deltas and a simulated outbox atomically. Closes and reopens eight times. |
| Python reverse index | 8,589 | 42,753 | 0.098 | Replaces the subscribed keys after each evaluation. In-memory only. |
| Standalone DDIR | 8,589 | 42,753 | 1.083 | Maintains the same dependencies using a dataflow and one synchronous advance and lookup per hour |

All four produced identical histories for **56,443 field changes and 3,352 local effects**. Both tracking implementations peaked at 378 active read edges. Most fare changes do no work while a ticket is held. Service cases have less room to improve. A timer or source the policy never reads cannot wake it.

The times are three local serial runs with the release server. They include setup and simulated receipts. The DDIR range was 1.067–1.290 seconds. Only the SQLite runner pays for durable snapshots. The installed SDK is measured separately below. In this harness, adding about 27 microseconds of equal serial cost to each evaluation would erase DDIR's median time gap to the scan. It could never erase the gap to the Python index, which does equal evaluation work. These calculations assume fixed overhead and no batching or concurrency. **Evaluations are not model calls.** All policies reuse the recording. A general claim about engine throughput or provider cost would require a different experiment.

[Changing a policy](audit.py) exposed an authoring difference. A new travel clearance is lifted at hour 2. The developer adds the check to the policy and forgets the event subscription. The event handler waits until an unrelated fare change at hour 4. Both tracking implementations book at hour 2. Updating the manual list also fixes it. On the original trace, removing one subscription at a time would expose only 14 of the 46 omissions through 1,689 missed transitions. Other changes may be masked by simultaneous inputs. The remaining subscriptions are unproven.

**Choice by workload.** Keep a simple function for diagnosis and filtering. Derive subscriptions for branchy, evolving monitors. Use the application's transactional store for contested purchases, human attention and charge limits. A faster scheduler cannot turn a local promise into a valid allocation. This study compares a hand-built durable handler. It leaves comparisons with a fully managed workflow service and a pure SQL implementation open.

### What survives a failure?

[Installed replay](installed.py) · [Reconstruct decisions and branch](audit.py) · [Current runtime limitations](../../README.md#where-ddir-differs-from-sql)

* **Simultaneous success and revocation.** A canary succeeds in the same hour the operator withdraws permission. Our first shared policy promoted it. Agreement across runners missed the error. The revised policy requires current permission, generation and failure. The environment checks the promotion independently. At hours 2, 4 and 11 the installed SDK publishes `canary_scale`, `undo` and `escalate`. A separate test forces a wrong diagnosis through the simulator and verifies the failed canary is undone.
* **Installed path.** We replayed one subject per application at hours 0, 2, 4, 11, 24, 60, 62, 76, 210 and 360 through Materialize, DDIR and a WebSocket worker. The SDK tracks actual `ctx.rows` reads. We compared all five visible results at each sample, using 44 evaluations. Input changes between samples coalesce. The SDK receives simulated inputs and publishes decisions. It performs no external actions.
* **Disconnect.** Replacing the idle worker before hour 4 failed with `ProtocolError: invalid command`. The [listener](../../src/mz_workflows/runtime/engine.py) gives each connection a lifetime slot. This is a real limit of this branch. The negative control is reproducible below.
* **Rebuild.** Starting fresh installations with complete public snapshots at hours 4 and 76 reproduced all 50 sampled outputs in 45 evaluations. This restores read-only decisions under the same code and recording. It gives no guarantee for a lost send, an in-flight timer or a prior permission. SQLite reopen tests clean checkpoints. The earlier [abrupt process experiments](../agents/crash.py) exercise a different local journal.
* **Explanation.** Replaying the first traveler's evidence shows a refund credited at hour 63 and a replacement authorized at 76. Removing that one renewed grant changes the outcome to missed while retaining the refund. The [full trace](../../docs/plans/2026-12-20-responsibilities.md#one-trace-that-changes-the-api) requires the original code, ordered events and model recording. Evidence timestamps are reconstructed on demand.

## Travel with missed connections

[TravelPlanner](https://arxiv.org/abs/2402.01622) motivates the constraint problem. We added execution and recovery in [1,000 paired networks](journey.py). Each has four direct flights, four first legs and seven onward choices. A traveler has 440 to spend, a deadline at slot 14 and a nonstop, accessibility or lowest-price instruction. Ambiguous instructions are excluded. Delays can break connections. A cancellation refunds only that leg. All four strategies see the same schedules and realized disruptions.

| Strategy | On time | Late | Total spent | Above-minimum choices under a lowest-price instruction |
| --- | ---: | ---: | ---: | ---: |
| Cheapest itinerary once | 663 | 62 | 196,854 | 0 |
| Cheapest feasible rebooking from current location | 814 | 82 | 233,878 | 0 |
| Favor reliable paths when permitted, then rebook | 914 | 43 | 310,364 | 0 |
| Always favor reliability, then rebook | 950 | 23 | 340,178 | 204 |

The last policy is a negative control. It buys 36 more on-time arrivals than the constrained reliability policy but violates explicit instructions. Counts of overrides are choices, not distinct travelers. The reliability heuristic knows the delay distribution and scores slack on the chosen path. It cannot see realized delays. It does not value every possible future recovery. The simulated customer permits extra spend within the cap unless lowest price is explicit.

## Service recovery and delegation

[AIOpsLab](https://arxiv.org/abs/2501.06706) motivates scoring service recovery as well as diagnosis. Our service simulator changes incident generations, delays evidence and sometimes recovers during investigation. An incorrect diagnosis fails its trial. Even a correct trial can fail on a fixed schedule. This tests who can promote, retract or escalate a trial. It does not measure diagnosis on production telemetry.

[Automated Design of Agentic Systems](https://arxiv.org/abs/2408.08435) asks how a system can design other agents. Our [builder](judgment.py) emits a source, comparison, threshold, tool, action and boundary test. A [supervisor](delegation.py) executes a small interpreter. No generated Python or SQL runs. Of eight requests, five passed the independent task contracts, one produced no program and two described out-of-scope work involving payroll, sending or spawning.

Changing “above 500” to “at least 500” and adjusting the generated test made the incorrect program pass its own test. A separate contract rejected it. The supervisor binds the tenant, slot, generation, code, expiry and exact source revision. Of 24 combinations of edits, replacement, withdrawal and delay, one reply remained current. Lookup by name and predicate alone would also accept five stale replies. Charged work stays charged through 20 upgrades across two child slots. The parent issued only four calls under its lifetime cap. The monthly simulation separately models two credits per daily child.

The hand-authored contracts already know the expected rules. This tests enforcement and stale execution, leaving open how to review novel programs whose correct behavior is unknown.

## Attention, preference and experience

[LongMemEval](https://arxiv.org/abs/2410.10813) includes knowledge updates and abstention. [PM-Bench](https://arxiv.org/abs/2607.12385) evaluates prospective memory. Our [assistant](attention.py) measures the cost of using an old answer. One hundred people get eight messages per day for 30 days. Their preference for routine VIP mail changes every ten days. A stale version arrives two days later, and the current one is repeated on the fifth day after the switch.

| Preference rule under the same two-page cap | Wrong person-days / 3,000 | Unwanted pages |
| --- | ---: | ---: |
| Keep the first answer | 1,000 | 465 |
| Keep the most recently received answer | 600 | 254 |
| Share one profile across users, intentionally unsafe | 1,300 | 412 |
| Keep each person's highest revision | 0 | 0 |

The pooled profile belonged to a different person on 2,178 days. A coincidentally correct answer can hide an isolation failure. A signed revision order is an assumption of the fixture. Two legitimate authors who disagree need a conflict policy.

With correct preferences, sending every desired page would produce 8,899 pages, 3,195 during protected time. We then impose focus blocks and two pages per person per day. A useful urgent decision earns 5, a requested routine VIP interruption 1, and an unwanted page costs 3.

| Policy | Pages | Critical messages reached | Points |
| --- | ---: | ---: | ---: |
| First eligible | 4,368 | 3,104 | 16,784 |
| Reserve the last slot until 18:00 except for urgent decisions | 4,163 | 3,321 | 17,447 |
| Use the frequency of later urgent mail on completed prior days | 4,184 | 3,301 | 17,388 |
| Best possible with future knowledge under the same limits | — | — | 18,260 |

The learned rule uses aggregate counts from prior days only. The simple reservation rule wins on this fixture. A further 4,042 clarification proposals are unpriced. Delivering all of them would undermine the experiment's attention budget. A product should count questions, approvals, pages and reminders against the same person's time.

**Five memory contracts emerge.** Keep append-only history of what happened. Keep versioned evidence of what was observed, including its scope. Treat a current belief as a derived answer subject to invalidation. Keep active commitments and spent budget through a change of mind. Learn from completed experience only within its permitted audience. A stale observation can be useful history while being ineligible to authorize anything.

## A procurement organization under scarcity

The [SCML one-shot tutorial](https://scml.readthedocs.io/en/master/tutorials/02.develop_agent_scml2024_oneshot.html) motivates concurrent negotiation. In our [market](market.py), 1,000 buyers can each choose among six of 20 suppliers. Each supplier has 34 units a day. A buyer can hold one tentative offer. Rejected or displaced buyers can try the next supplier. A supplier can lower a posted price to a buyer's cap down to a known floor. Orders become binding only after the round converges.

| Selection rule, 30 days | Orders | Buyer value minus price | Buyers never served | Longest consecutive miss | Max rounds in a day |
| --- | ---: | ---: | ---: | ---: | ---: |
| Posted price, multiple rounds | 19,956 | 818,190 | 244 | 30 | 12 |
| Negotiated price, single choice | 10,212 | 502,710 | 305 | 30 | 1 |
| Negotiated, retry, highest value first | 20,400 | 927,468 | 259 | 30 | 13 |
| Negotiated, retry, longest wait first | 20,400 | 835,249 | 0 | 1 | 18 |

Prioritizing wait eliminated starvation in this sample for about 10% less buyer surplus. Every buyer obtained at least 15 units in that arm. The simulator is synchronous, uses fixed disclosed valuations and counts one unit per buyer per day. These results give no guarantee for strategic bids, message loss, contingent bundles or other demand distributions. The objective is a product decision even when total utilization is identical.

## Can we act with thousands of unresolved receipts?

### Which facts are worth resolving first?

[Python oracle and query scheduler](certainty.py) · [DDIR proof maintenance](certainty.ddp)

Five thousand jobs each require a threshold of successes from three to nine distinct checks. A thousand shared checks begin unknown. A job succeeds once enough successes are known and fails once even all remaining successes cannot save it. Otherwise it waits. Decisions share checks and a tenth of the checks are unusually popular. The experiment reveals 25 results at a time, charging equal cost for each.

| What to look up | Settled by 100 | By 250 | By 500 | By 750 | Sum of jobs still waiting after each batch |
| --- | ---: | ---: | ---: | ---: | ---: |
| Random | 579 | 1,352 | 2,552 | 3,722 | 96,658 |
| Most unresolved consumers | 1,956 | 2,707 | 3,681 | 4,544 | 57,632 |
| Favor checks that could decide a consumer immediately | 1,956 | 2,782 | 3,778 | 4,559 | 55,780 |

All arms finish all 5,000 at 1,000 lookups. Most of the gain comes from resolving shared questions first. The final rule cuts remaining wait by another 3.2%. For that arm the DDIR answers matched the Python oracle after every batch. Introducing a conflicting receipt for every check withdrew every proof. Tests compare the rule to every completion of every five-bit partial assignment across five thresholds.

### What can we promise before we know?

[Inventory experiment](inventory.py) · [Tests against exhaustive outcomes](test_responsibilities.py)

For each supplier, a missing receipt is either a no-op or an entire signed change to east and west stock. A transfer of one unit from east to west contributes `(-1, +1)`. It can reduce guaranteed east stock by one. It cannot reduce combined stock at all. For each constraint, sum the worst change of each operation, keeping the transfer legs together.

Check east-specific demand against guaranteed east stock, west-specific demand against guaranteed west stock, and all demand against guaranteed total stock. With two depots, fungible units and permission to route flexible promises **after** receipts settle, these three inequalities suffice. In any realized state, allocate the fixed orders first. The last inequality leaves enough total capacity to split the flexible orders. No probability estimate is needed.

One hundred suppliers start with 20 units at each depot, 16 pending transfers or withdrawals and 50 incoming requests each. Most requests permit either depot. Each supplier admits in arrival order.

| Admission policy | Promises / 5,000 | Suppliers with an infeasible portfolio in the realized state |
| --- | ---: | ---: |
| Check each request against the original bounds independently | 5,000 | 100 |
| Reserve jointly but add the two depot minima | 2,400 | 0 |
| Reserve jointly and retain each transfer's identity | 3,710 | 0 |
| Know all receipts first, same order | 3,856 | 0 |

The tests compare the three-inequality rule against explicit split enumeration for 64 small transfer histories and 512 demand triples each. The larger run evaluates one realization per supplier. The informed arm is a comparison under the same arrival order. It does not optimize over all possible requests. The proof depends on complete operation footprints. A transfer that can debit before credit, a route that must be chosen now, or an unstated third constraint changes the problem.

This suggests a composable interface for uncertain actions. Preserve an operation's identity, possible effects and resolution method. Let the resource owner decide what can still be guaranteed jointly. Expose the blocking facts so a specialist can choose the most useful lookup. Avoid treating a missing receipt as either automatic failure or a reason to halt every unrelated action.

## Reproduce

Use Python 3.13 or newer and the [vendored DDIR build](../../vendor/README.md) from the repository root. Use `scripts/build_ddir.sh --release` and the export it prints for timing. The replay tests need no API key, Materialize or external business service.

```sh
uv run --isolated --locked pytest -q research/responsibilities
uv run --isolated --locked python -m research.responsibilities.runner
uv run --isolated --locked python -m research.responsibilities.audit
uv run --isolated --locked python -m research.responsibilities.certainty
for experiment in judgment journey attention delegation market inventory
do
    uv run --isolated --locked python -m research.responsibilities.$experiment
done
```

The following installed probes need a local Materialize on port 16875 or `MZ_URL` for a scratch instance. Each creates and drops its own disposable database. The optional `--mode disconnect` negative control intentionally exercises unsupported reconnection and can exit with an error.

```sh
uv run --isolated --locked python -m research.responsibilities.installed
uv run --isolated --locked python -m research.responsibilities.installed --mode rebuild
```

[Model prompts and hand labels](judgment.py) use six travel requests, six service incidents, six vendor statements, twelve messages under each of two preferences and eight child definitions. All 42 categorical answers matched the authored labels. These are small, deliberately legible cases, reused across the simulations. They offer little evidence about model quality in deployment. The recorded `gpt-5.4-mini-2026-03-17` answers used 6,638 input and 907 output tokens. Only request fingerprints, typed answers, role, model and usage are stored.

An optional **paid** fresh collection writes a separate file. Supply `OPENAI_API_KEY` or `OPEN_AI` in the local environment file. The command makes up to 50 requests with retries disabled. The other modules continue to use the checked-in recording for comparability.

```sh
uv run --isolated --locked --extra openai --env-file .env python -m research.responsibilities.judgment --live --tape /tmp/responsibilities-replicate.json
```
