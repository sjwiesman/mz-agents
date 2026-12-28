# Where the simulator can miss a bug

See the [findings and implementation status](../simulation-findings/README.md) for the current results. The measurements below describe the original branch. Nightly automation is deferred.

**Plan for `ddir-runtime` at `6e518620`.** Start with the checks that decide whether a run passed. They accepted four deliberately wrong publications and flagged one valid recovery as stuck. More search time alone cannot fix either problem.

The [simulator](../simulation.md) already runs the real listener, engine, DDIR program and Python worker with its Rust core. Its [seven paths](../../tests/simulation/generate.py) cover prices, observations, committed and idempotent actions, holds, a saga and a final decision. There are 12 saved schedules, 33 required [situations](../../tests/simulation/run.py) and 36 [mutants](../../tests/simulation/test_mutants.py). Of the mutants, 17 target job order or progress. None names `stable`, `in stock` or `no leaks` as the property that must catch it.

This audit covers behavior and fault combinations. The [existing strategy](2026-12-24-testing-strategy.md) covers the wider test suite. Keep the [single-session contract](../protocol.md#sessions). Test worker recovery and safe failure of the session without assuming the runtime can resume after losing its in-memory state.

## 1. Fix the checks first (P0)

For the first four probes I changed one value entering the simulated [Materialize mirror](../../tests/simulation/materialize.py) in memory. Each original run passed. Each run with a wrong value also passed. These are blind spots in the test harness. They do not establish that the runtime produces those values. The fifth probe changes only the time allowed for recovery. [Reproduction](#reproduce-the-audit) follows the plan.

| Scenario and observed result | Why it passed in [run.py](../../tests/simulation/run.py) | Required property |
| --- | --- | --- |
| Change a price from 3 to 99. The ordinary run catches it twice. Add corruption at send 999 to a worker that sends nine frames and both failures disappear. | `World.run` filters earlier failures when **any** corruption is scheduled. Only `contained` and `in stock` survive that filter. `effects()` runs afterwards. | Require `right then` and `same end` with or without the unreachable fault. Repeat with a no-op mutation and a rejected frame. |
| The charge succeeds. Shipping and the refund are both refused. Replace `blocked` with `compensated`. | `end` checks that travel produced an answer or has a reason to wait. `effects` cannot tell whether the saga reported the right outcome. | Check status, failed action, compensation and receipt against the ordered provider record. A refused refund leaves the charge in place. An unknown refund suspends the saga. Only a successful refund permits this compensation. |
| A one-unit reservation succeeds against two available units. Change `held` to `short`. | [shop.expected](../../tests/simulation/shop.py) permits both. `holds` checks that a reported hold exists in the provider, but misses the converse here. | Compare the requested SKU, units, actual reservation and result. Keep the existing [refused replacement](../../tests/simulation/regressions/refused-change-keeps-the-room.json) as a control. An older grant can survive a refusal. |
| Change used stock from one to zero. The checker catches it until an unrelated shipment is unknown and nobody settles it. | `holds` returns before reconciling **any** stock when any owner is blocked. | Require `balanced` in both runs. Limit uncertainty to the affected operation and resource. Continue checking independent owners and the known portion of shared totals. |
| Three crashes, price repaired at 14 s, no clerk, calm at 15 s. The run reports `progress` at 105 s. With a longer observation window it returns 5 at 111.202 s. | `settle` allows 90 s after calm. [Failure policy](../../packages/runtime/src/mz_workflows_runtime/ddp/program/failures.ddp) can require 100 s after the third loss even when the suspect input is repaired. | Derive the next eligible cut from observed losses, edits and retry rules. Assert no early attempt, recovery when due with a free worker, and failure if the wakeup is removed. Include the [idempotent retry cap](../protocol.md#when-a-worker-or-its-code-fails) of five minutes. |

Deliver in two changes.

1. **Scope exceptions and track time.** In [network.py](../../tests/simulation/network.py) record which fault actually changed bytes, reached the listener and affected an assignment. Preserve all earlier failures. For an accepted lie, exempt only conclusions dependent on the untrusted fact. Check containment, protocol isolation and unrelated work throughout. Track pending obligations per owner, including justified waits and due times. Keep a separate wall-clock watchdog for a frozen loop or synchronous [DDIR read](../../tests/simulation/clock.py).
2. **Strengthen the business checks.** Record owner, target, prior receipt, operation, build, attempt and effect order at the provider. Check both directions between payments, reservations, delivery outcomes and public results. Compare each publication at its logical epoch, including retractions. Remove unconditional `no fee` from price checks. Check grants against capacity **when granted**. A limit falling below an existing hold is legal. Using the historical maximum can hide a new overgrant. Check terminal bindings for disappearance as well as change.

**Exit test.** Generate publication mutations across workloads in `test_mutants.py` and require clean controls. Add mutations that retract a terminal decision, grant above a reduced limit and strand a healthy slot. Require a named detector for every existing property. Exercise the long recovery with the normal checker and with its wakeup disabled. Require a specific discrepancy for each mutation, even if the run also times out.

## 2. Reach the missing combinations (P0)

I generated seeds 1–10,000 with [scenario](../../tests/simulation/generate.py) and inspected the schedules before execution. Of these, 3,334 set a slow link, 3,333 scheduled a departure and **zero combined them**. These use mutually exclusive residues modulo three. All 10,000 enabled the clerk. Even `healthy(seed)` retained a scheduled kill during scaling in 2,214 cases. It also retains data edits that can crash a worker. Keep a distinct fault-free control.

I also **ran seeds 1–300**. All passed and reached 31 of 33 situations. The sample missed `a failure was refused` and `a person took an answer back`. This is a sample, so either may occur in longer runs. Of 40 runs with scheduled corruption, seeds 30, 59 and 216 never recorded `corrupt at send`. The filter in section 1 still applied to all 40.

**First new schedule.** Start with `NARROW` in [test_mutants.py](../../tests/simulation/test_mutants.py) and set worker 0's `until` to 320 ms and `calm` to 2,000 ms. In one run both sides waited to write, a job reached a leaving worker, two workers lost jobs and all 12 answers arrived. Require the crossing of job and departure, backpressure in both directions, a clean leave and no missing or duplicate effect. Then cut the connection before and after the receipt, and repeat during activation. Track the worker and process in each observation so unrelated events cannot satisfy the check.

- Replace the exclusive switches with independent, seeded choices plus a small deterministic table of required combinations. Include no clerk, a late clerk, and a genuine no-fault control. Keep old JSON schedules loadable. Change the generator without changing the meaning of saved schedules.
- The [fault search](../../tests/simulation/search.py) enumerates worker 0 of a one-worker baseline. The switch sweep samples every 23 ms separately. Add bounded second strikes on the recovery path, including a sibling, replacement and new build. Derive event counts again **after** the first fault. Target a late finish after reassignment, a reply at lease expiry and a crash between authorization and settlement.
- Count requested, triggered, effective and checked cases separately. `Peer.act` counts a hit before checking for a running process. `stall` sleeps the affected coroutine. Add a distinct whole-process freeze that stops every lane and resumes with stale replies. Preserve the worker-only stall to test isolation.
- Go beyond the eight [corruption choices](../../tests/simulation/corrupt.py) sampled per send in the fault sweep. Use a scripted peer to replay a stale assignment, omit a middle batch, contradict a prior declaration or finish twice while a sibling works. Verify no partial publication, no successor released and the right failure scope for a bad worker frame versus an unreadable process packet.
- For each required combination, save one small schedule and assert that the relevant transition still occurred on replay. Shrinking must preserve that transition, the affected logical operation and the failure category. A different stalled row is a different failure.

## 3. Exercise framework behavior under faults

Use small fixtures alongside [shop.py](../../tests/simulation/shop.py). Add a fixture name with a default of `shop` to [Schedule](../../tests/simulation/schedule.py). Start with deterministic barriers at named events, then let the random generator compose them. The linked tests already cover parts of each rule. The missing coverage is their interaction with the running worker, network, source clock and recovery.

### First end-to-end case (P0) — a lost booking and a waiting rival

Build the [two-booking scenario](2026-12-24-testing-strategy.md#first-scenario-to-build) with one slot, a live limit of one, a waiting counter rule and an independent quote. The shop currently puts seats and stock in separate pools, gives external calls no shared admission rule and has no lookup handler. Use [doubts](../../tests/ddir/test_doubts.py) and [unknown outcomes](../../tests/ddir/test_unknown.py) as controls.

1. Kill A's worker on either side of the effect. Hold back settlement. Check a single send, an unknown operation, capacity still charged, B waiting for that capacity and the quote finishing on the replacement worker. Let a drain return with only those justified waits.
2. Resolve A negatively after confirming it never acted. B must start once. In the successful variant B must wait until the limit rises. In both cases resolve A's reader exactly once and check the published balance at each change.
3. Race a manual settlement with a lookup before, at and after the same cut. The first definitive answer wins, with manual priority on a tie. A late reply cannot alter accounting or release another assignment. Use consistent provider evidence in ordinary runs and a separate precedence test for conflicting reports.

Plant early release, missed wakeup, double settlement and wrong tie priority separately. Check the first divergent cut and operation. [Line](../../tests/simulation/line.py) checks dispatch order using DDIR's own ready set. Derive B's eligibility independently from the scripted requests, limit and external history so a missing ready job is visible.

### Remaining work in order

| Priority and existing tests | New simulation and expected behavior | Fault the check must catch |
| --- | --- | --- |
| P0 · [Time](../../tests/ddir/test_timeline.py) and [stream validation](../../tests/ddir/test_stream.py) | Gate source progress, fence reads and publication independently. Edit A→B→A after a pin. Split facts across cuts, lose the worker before finish, then deliver an old finish after a successor wins. Preserve pinned reads, reject stale permanent decisions, clear provisional facts and publish each epoch atomically. | Accept an obsolete finish, release a fence one cut early or let drain miss a reader due at the next timestamp. |
| P0 · [Shared admission](../../tests/ddir/test_mixed.py) and [decisions](../../tests/ddir/test_admission.py) | Mix an allocation, a call and a decision on one pool. Cross a limit drop with replacement, promotion, usage omitted vs zero, a window expiring and a provider loss. Add overlapping pages and a review vote at expiry. Compare ordered grants, waiting reasons, balances, bindings and history per cut against the serial model. | Let a newcomer pass an eligible waiter, charge a transfer twice, bind half a page or forget a one-cut vote. |
| P1 · [Graph](../../tests/ddir/test_graph.py), [loops](../../tests/ddir/test_loop_edits.py) and [waits](../../tests/ddir/test_waits.py) | Switch a branch with a suspended child, change a workflow output, freeze a step and expire an observation on idle input. Race a grouped wait with one missing member against loss and slot reuse. Run the same pure loop at budgets 1 and 128 against a plain interpreter. | Mix receipts from two pins, disclose part of a group, reopen a seal, retain a withdrawn child or lose a continuation. |
| P1 · [Provider lifecycle](../../tests/ddir/test_providers.py) and [sagas](../../src/mz_workflows/saga.py) | Withdraw immediately before and after authorization. Promote a hold without another send. Overlap a stock sample with a purchase and follow it with a clean one. Refuse step three of a saga with both owned and reused receipts. Lose each undo separately. | Log a skipped call, retire overlapping purchases, reverse another owner's effect or compensate past an unresolved inverse. |
| P1 · [Builds](../../tests/ddir/test_upgrade.py) | Vary compatible declarations as well as price multipliers. Change an observation version, remove an undo handler under forced activation and roll back with a call in flight. Check the original operation settles once and outstanding cleanup resumes only on a capable build. Exercise rejection of incompatible deployments against the real deployment API. | Reuse a stale observation, send under a missing handler or turn a prior non-idempotent action into a repeatable one. |
| P1 · [Packets](../../tests/runtime/test_packets.py), [processes](../../tests/ddir/test_processes.py) and [agents](../../tests/conformance/embedded/agent_workflow.py) | Run a scripted tool call beside a short quote over one slow link. Cross the 64 KiB piece and 1 MiB credit boundaries, stop reading one lane, then lose the process after the action. Compare provider operations, credit, sibling progress and shutdown. | Leak credit, starve a healthy sibling or execute a committed tool twice. |

## 4. Check the simulator against the real boundaries

- **Materialize.** The [stand-in](../../tests/simulation/materialize.py) stores one row per key, commits edits individually, fixes live fields at boot and omits the `members` projection in [inputs.sql](../../packages/runtime/src/mz_workflows_runtime/inputs.sql). Add atomic batches and signed changes for duplicate, missing, null and restored keys before relying on page or source tests. Compare projections and public state at matched closed cuts against real SQL, including failure rows and settlement retractions. Allow wall times to differ across runs.
- **Real SDKs.** Extend [process fault tests](../../tests/conformance/embedded/faults.py) in Python, Java and TypeScript with a busy sibling, loss during a multi-piece send and shutdown during a provider call. Compare each provider log to the public outcome. Use real signals for whole-process suspension and real sockets for ping and close behavior.
- **Cleanup and replay.** The [simulation replay check](../../tests/simulation/test_simulation.py) uses a single healthy seed. Replay a faulted journal from each family at 1, 2 and 4 DDIR threads and compare fingerprints. Rerun the schedule under two hash seeds to check the listener and fake world too. Hold a pin over repeated fixed-key churn, then release it. Check the trim floor advances, temporary wait queries and staging clear and no tasks survive teardown. Exclude intentional history and final bindings from leak counts.

## 5. Make coverage a CI requirement (nightly work deferred)

1. **Every change.** Keep the [current tests and ten-minute search](../../.github/workflows/ci.yml). Require coverage of the P0 interactions, general mutations and the existing saved regressions. A fixture must fail if its intended race disappears. Keep the random lane exploratory for rare combinations.
2. **Scheduled search.** [nightly.yml](../../.github/workflows/nightly.yml) defines fault and switch sweeps and three 90-minute random searches with `--sometimes`. At audit time the default branch `main` at `a63416b7` lacked that workflow. Put a scheduler on the default branch that checks out `ddir-runtime` separately, or use an external trigger. Verify a scheduled run against the intended SHA before counting it as coverage. Keep the branches separate.
3. **Measure completed checks.** Persist counts by fixture, fault phase, outcome, concurrency and property on success as well as failure. Require every designated interaction at least once across the scheduled matrix. Keep deterministic witnesses for rare cases. Report missed targets and incomplete shards separately from passing runs. Track completed runs per minute before increasing the time budget.
4. **Keep failures reproducible.** Save the original schedule immediately, then the minimized schedule, first divergent cut, provider trace, seed, revision and journal. Today [search.py](../../tests/simulation/search.py) writes schedules after search and shrinking, so a hang can lose the evidence. Record the in-flight case outside the child and bound shutdown. Keep each reproducer for diagnosis and expand the general simulation coverage for its failure class.

Run database-backed tests one file at a time with `MZ_REQUIRED=1`. Keep the existing formal checks for semantic changes. Use the [simulation guide](../simulation.md) for replay and shrinking.

## Reproduce the audit

Run from the repository root at the audited commit. The probes change only the test double in memory. Each prints the original value, its replacement and the properties that detected it. An empty list after a replacement means the wrong value survived. The last two runs vary only the time allowed for recovery.

To repeat the 300-run sample, build the release server as below and run `uv run --locked python -m tests.simulation.search random --start 1 -n 300 -j 3`. The search prints aggregate reach. To identify missed corruptions per seed, compare the scheduled faults against `run(s).reached["corrupt at send"]`.

<details>
<summary>Run the publication and recovery probes</summary>

```sh
eval "$(scripts/build_ddir.sh --release)"
uv run --locked python - <<'PY'
from dataclasses import replace
from unittest.mock import patch
import json
from tests.simulation.generate import PATHS, order, price, refund, stock, trip
from tests.simulation.materialize import Materialize
from tests.simulation.run import run
from tests.simulation.schedule import Fault, Mood, Schedule

original = Materialize.insert

def probe(schedule, key, column, wrong):
    changed = []
    async def insert(self, db, rows, history):
        batch = []
        for row in rows:
            if row[:3] == key and row[column] is not None:
                changed.append(row[column])
                row = (*row[:column], wrong, *row[column + 1:])
            batch.append(row)
        await original(self, db, batch, history)

    assert not run(schedule).broken
    with patch.object(Materialize, "insert", insert):
        result = run(schedule)
    assert changed and wrong not in changed
    print(changed, "->", wrong, sorted(result.properties))

order_x = ("live", "fulfil", "x")
s = Schedule(PATHS["price"])
probe(s, order_x, 4, '"99"')
probe(replace(s, faults=(Fault(0, "send", 999, "corrupt"),)), order_x, 4, '"99"')
probe(Schedule((stock(2), order("x", "hold"))), order_x, 4, '"short"')
s = Schedule((trip("x"),), moods=refund("x", "refuse"))
wrong = dict(status="compensated", failed_action="ship", reason="no ship for x")
probe(s, ("live", "travel", "x"), 4, json.dumps(wrong))
s = Schedule((stock(2), order("x", "hold"), order("y", "ship", at=400)), clerk=0)
for moods in ((), (Mood("ship", "y", "unknown"),)):
    probe(replace(s, moods=moods), ("balances", "used", "stock/a"), 14, 0)

s = Schedule((price(-2), order("x", "price"), price(5, at=14000)), clerk=0, calm=15000)
for budget in (90000, 120000):
    with patch("tests.simulation.run.PATIENCE", budget):
        result = run(s)
    print(result.ended, result.answers, sorted(result.properties))
PY
```

</details>

<details>
<summary>Count generated combinations and exercise a slow departure</summary>

```sh
eval "$(scripts/build_ddir.sh --release)"
uv run --locked python - <<'PY'
from collections import Counter
from dataclasses import replace
from tests.simulation.generate import scenario, healthy
from tests.simulation.run import run
from tests.simulation.test_mutants import NARROW

counts = Counter()
for seed in range(1, 10001):
    s = scenario(seed)
    leaving = any(w.until for w in s.workers)
    counts.update(slow=bool(s.rate), leaving=leaving, both=bool(s.rate and leaving),
                  unattended=not s.clerk, corrupt=any(f.action == "corrupt" for f in s.faults),
                  healthy_kill=any(w.killed for w in healthy(seed).workers))
print(counts)
first, *others = NARROW.workers
s = replace(NARROW, workers=(replace(first, until=320), *others), calm=2000)
r = run(s)
print(r.broken, len(r.answers), r.reached)
PY
```

</details>
