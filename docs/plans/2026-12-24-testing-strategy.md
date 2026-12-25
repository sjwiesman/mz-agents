# How we test the DDIR workflow runtime

Proposed plan for `ddir-runtime` · 24 December 2026 · baseline `c6908f9d`

**First, make a lost wakeup fail a test even when the rest of the system is busy.** Give every accepted unit of work an expected next event, record what could unblock it, and check that the event happens when its prerequisites hold. Apply the same discipline to safety. A duplicate provider send is a failure even if the final SQL answer looks right.

Start by fixing test selection and building one end-to-end example of this approach. Retain existing tests until a replacement catches the same failures. No finite suite can guarantee zero bugs. The practical goals are to prevent repeat incidents, discover new failure schedules before merge and make every hang diagnosable from one run.

For the first two changes, see [the rollout](#rollout-and-merge-criteria) and [the booking scenario](#first-scenario-to-build). For a failure in progress, see [how to classify a stall](#detect-hangs-without-guessing-from-elapsed-time) and [what to capture](#what-a-failed-run-must-leave-behind).

## Why start here

| Evidence from this checkout | Consequence for the plan |
| --- | --- |
| `pytest --collect-only -q tests research/ddir` collected 688 cases. The union of paths in [CI](../../.github/workflows/ci.yml) selected 669. [Doubts](../../tests/ddir/test_doubts.py) contributed 13 missing cases and [unknown outcomes](../../tests/ddir/test_unknown.py) six. Both files passed locally with the release server. | Select from discovery and reconcile executed test IDs. A passing local regression can otherwise disappear from the merge checks. |
| [Mixed ledger tests](../../tests/ddir/test_mixed.py) compare 32 fixed seeds against a model at each cut. [Desk](../../tests/ddir/desk.py) uses the [direct program](../../research/ddir/direct.py), which replaces intake, validation and dispatch with an adapter. | Keep this fast comparison. Run selected histories through the installed program and the Python pump as well. A synthetic completion cannot demonstrate that a real worker got a reply. |
| Fixes `549ad25e`, `fc384eab`, `301278c0` and `ec850d1c` include a refused undo occupying a worker, hidden rivals, lost queue positions and unjustified refusals. | Exercise interactions between ownership, availability, time and contention. Check the losers and the next request after a winner leaves. |
| [The sandbox](../../examples/sandbox.py) waits for [Drain](../../src/mz_workflows/runtime/engine.py). An idle runtime can still have blocked work. Some integration tests use sleeps to put events in order. Commit `97fc88d2` records sensitivity to server speed. | Verify the reason for each wait independently. Drive races with controlled events. Keep real deadlines in a small integration suite. |
| [Formal checks](../../formal/MODEL.md) already include progress properties and negative cases. [The runner](../../formal/spec/check.py) allows terminal states with TLC's `-deadlock` flag. | Preserve valid termination. Explicitly check whether outstanding obligations can get stranded at the boundaries between models, then replay counterexamples against code. |

These are observed gaps and past fixes. Classify each new report from its trace before attributing it to a particular subsystem.

## Define what must finish

Use the [protocol](../protocol.md) and [branch semantics](../../README.md#where-ddir-differs-from-sql) as the contract. A *cut* closes a source timestamp. Progress through frontier F closes times strictly below F. A single frontier jump can cause multiple dispatches and mirror transactions. Check each logical transition, including transient violations.

For each owner, assignment, operation and outstanding read, track its identity, creation cut, next required transition, enabling conditions and last relevant change. Derive obligations from test inputs and observed acceptances. Never let the implementation's own waiting list define which work exists. Reconcile the following states at every checkpoint.

| Verdict | Evidence required |
| --- | --- |
| Completed or withdrawn | Expected result, refusal, invalidation or cancellation is visible. All associated obligations are settled or explicitly tracked separately. Withdrawal cannot erase an already sent call. |
| Legitimate wait | Identify the exact missing input, readiness, timer, review, capacity, active holder, unresolved operation or source fence. Verify it against the scenario. Supply the missing condition in a paired test and require resumption. |
| Runnable or in flight | Name the assigned slot, predecessor, expected reply or next eligible cut. Follow it until it changes state. A free slot and eligible job cannot coexist past the matching step without explanation. |
| Session stopped | A fatal protocol error, exchange disconnect or runtime timeout surfaces to the caller. Outstanding tasks and subprocesses exit. No partial invocation publishes. Record any previously sent external operation separately. |

Progress assumes a finite workload that eventually stabilizes, advancing subscription frontiers, fair scheduling, available workers and eventual answers wherever the scenario promises them. A permanently missing price or an unresolved effect can legitimately wait forever. Test safety during that wait and progress of unrelated work. The current contract uses one uninterrupted installation and fixed connections. Restart, reconnect and exactly-once effects after a crash would require separate designs.

### Detect hangs without guessing from elapsed time

1. **Generate churn, then stop it.** Stop new submissions, release test barriers, settle scripted effects, restore promised inputs and capacity, and advance source time through all due timers, fences and delayed receipts. Leave declared permanent blockers in place. Run a second variant that releases each blocker.
2. **Check each obligation.** Model the next matching, authorization, settlement, visibility and publication steps. Assert exact cut boundaries where specified. For finite scenarios derive a step budget from the remaining scripted transitions, bounded retries and required cuts. For example, a local grant at T requires its receipt at T+1, even inside a jump. A worker reply requires the first *new* cut covering its fence. Do not impose one global number of cuts on arbitrary workflows.
3. **Explain a stall.** Build a graph of who waits for whom from the recorded obligations. Include slots, resources, worker replies, queue capacity, DDIR requests, tail frontiers and mirror commits. A closed cycle with no enabled exit, future timer or external release is a deadlock candidate. A missing producer with no cycle suggests a lost wakeup. Repeated equivalent states without reducing work suggest livelock. Track each continuously eligible owner's age to catch starvation while others finish. Exclude irrelevant clock ticks from state equality and preserve relative deadlines and queue order.
4. **Catch a frozen process too.** Run each risky scenario under an independent parent watchdog. A stalled event loop cannot run its own timeout. On a missed heartbeat, dump the last checkpoint and thread stacks, request asyncio task stacks if responsive, then bound teardown and reap the test process group. Record a stopped subscription or slow dependency separately. Fail an unexplained timeout even if a rerun passes.

Use `Drain.wait()` as one observation. Fail a premature drain if an expected next-cut effect has yet to reach a runnable reader. Also fail a drain that never returns after the model reaches idle. A successful drain with a documented blocked owner is valid.

## First scenario to build

**One slot, two competing bookings and one independent quote.** Extend [the waiting rival case](../../tests/ddir/test_doubts.py) and [the timeout workflow](../../tests/ddir/test_unknown.py). Use a shared counter with a live limit initially set to one. Both bookings wait while the count is at least the limit and add one on success. Give them distinct operation identities. A hard refusal would terminate the rival.

| Controlled event | Check before allowing the next event |
| --- | --- |
| Authorize A, record the external send, then return an unknown action outcome. | Exactly one send. A's operation remains unresolved and counts against capacity. Its worker slot becomes reusable after settlement of the reply. |
| Submit B and the unrelated quote. Advance several idle cuts. | B waits on the actual balance. The quote publishes through the same slot. A is never resent. A drain may return with A and B blocked. |
| Supply a definitive negative settlement for A after the fake provider confirms it did nothing. | Correct the accounting once. B becomes eligible, gets the slot, passes fresh authorization and sends once. The suspended reader of A sees the resolution. |
| Repeat from the unknown state with a successful settlement instead. | A's booking remains counted. B stays blocked. Raise the limit to two and require B to proceed. |
| Race manual settlement with a contrary lookup in the same cut, then deliver a late reply. | Manual settlement wins the tie. A late answer cannot change the result, spend again or free a successor's slot. |

Run exact ties with controlled cuts. On real Materialize record actual cut ordering and check the corresponding outcome. Count sends at the scripted provider independently of delivery logs. Inject a missing wakeup, a leaked slot and a second send separately. Require three distinct failures with the responsible operation and first divergent event. This is the acceptance test for the harness.

## Build one replayable scenario format

Keep these proposed helpers under `tests/scenarios/`. Start with a small vocabulary for the example above. Add events only as a second scenario needs them.

1. **Record inputs and choices.** Version a JSON trace with the app fixture, build and binary revisions, seed, worker counts, ordered source diffs, frontiers, fence values, barrier releases, worker facts, provider outcomes and cancellations. Refer to assignments by symbolic names bound at runtime. Store expected transitions separately from observations. Use synthetic payloads and redact credentials and provider data.
2. **Control the ordering.** Put test barriers at enqueue/dequeue, stage/finish, fence/close, grant/authorize/send/settle, peek/trim, publish/commit and teardown. Pick an enabled event deterministically. Preserve per-connection order and source monotonicity in valid cases. Generate malformed inputs in separate rejection tests. Avoid sleeps as a way to establish order.
3. **Compare independently.** Use plain Python state machines for queue order, ledger accounting and expected effects. Recompute small graphs from source history with no cache. Reuse [the serial interpreter](../../tests/ddir/functions/serial.py) where its assumptions fit. Keep expected results independent of the production compiler, validation logic and mirror encoder. Compare public state, intermediate deltas, waits and external sends. Permit multiple legal outcomes only where the contract leaves a tie open.
4. **Minimize failures.** Save the full event sequence before reducing it. Remove unrelated owners, cuts and messages, then shorten timing gaps and amounts while preserving prerequisites and the same first failed assertion. Commit the smallest reproducer to `tests/scenarios/regressions/`. Provide one local replay command that needs no random search. A seed alone cannot capture scheduling.

Run each history at the lowest layer that can falsify its claim. Promote every critical cross-component scenario through the applicable layers.

| Layer | What runs | What it can establish |
| --- | --- | --- |
| Pure contract | SDK, scripted agent, codec, policy and reference model | Canonical values, valid transitions, arithmetic, limits and invalid input handling |
| Dataflow | DDP function harness and direct program against the serial model | Decisions, balances, ranking, timers and rivals at each cut |
| Installed program | Real vendored server with `engine.program`, `engine.INPUTS`, staged facts and explicit source cuts, then the real pump with controlled I/O | Intake, validation, dispatch, backpressure, reply fences, pin retention and drain behavior |
| System | Isolated Materialize, listener, WebSocket workers, scripted provider, SQL reader and CLI | Actual ordering, atomic publication, cancellation, packaging and cleanup. Replay the causal order and validate observed timestamps. |

Enumerate small schedules first. Start with two owners, one or two slots, two resources and one fault. Explore all legal orders within a published step bound, including simultaneous events. Then use seeded stateful generation for longer histories. Bias toward transitions and event pairs rarely reached. Compare equivalent executions under split worker batches, sparse versus dense advances with identical timed inputs and fences, and different DDIR thread counts with fixed ticket order. Never assume swapping competing tickets preserves the winner.

## Coverage by failure mode

P0 covers hangs, wrong commitments, unauthorized work and loss of state. P1 adds breadth and operational limits. Keep existing checks in both groups running throughout. For every P0 row require a passing example, a negative or blocked example, a recovery or explicit stop, a controlled race and a deliberately broken implementation that the check catches. Link those cases to the row in a machine-readable inventory.

| Priority and area | Cases to exercise | Independent check |
| --- | --- | --- |
| P0 · Source and pins | Empty initial snapshot, duplicate progress, idle jump, change and restore before finish, trim during delayed fetch | Reads match the assignment pin. An intervening edit invalidates a guarded permanent write. Timers fire at the correct time or cancel at equality. |
| P0 · Pump, DDIR and worker slots | Fill the 64-entry event queue with staged work, delay a tail or mirror write, release it, race stale replies with slot reuse | Every input seals, every tail advances beyond the cut, every accepted request completes or fails explicitly. One active assignment per slot and at most one writer per owner. |
| P0 · Protocol and temporary waits | Split batches at flush boundaries, corrupt an ordinal, disconnect before finish, cancel group load/feed/peek/drop, reuse the query name | No partial evidence, stale completion or partial group answer escapes. Pinned reads need no new source cut. Cleanup succeeds or the session stops visibly. |
| P0 · Ledger and admission | Opposite pool order, impossible head request, blocked rival, released capacity, missing/negative price, zero usage, integer limits, overlapping pages and review expiry ties | Recompute signed postings and reservations. A refusal has a real cause. No phantom place, partial page or double settlement. Respect grandfathered holds after price or limit changes. |
| P0 · Effects and sagas | Withdraw before and after authorization, lose a response, refuse an undo, race promotion and replacement, overlap stock sampling with a purchase | Compare a separate provider journal with operation IDs, receipts, balances and history. No resend on uncertainty, no unearned compensation, no stale sample credit. A refused undo cannot occupy a worker indefinitely. |
| P0 · Graph and readers | Equal versus changed child result, blocked child, branch switch, frozen step, gap repair, local receipt and restock at the same time | Compare live values and validity with fresh evaluation plus explicit seals and receipts. A reader wakes when its evidence changes. A stale diagnostic value never appears as current. |
| P0 · SQL publication | Delay commit, fail between mirror and history writes, run maintenance while reading, exercise both retraction modes | At each transaction boundary a reader sees a complete old or new output state. Input lag is legal. Check rollback, then verify maintenance preserves current answers. |
| P1 · SDK, agents and CLI | Invalid schema, manifest mismatch, malformed tool response, budget exhaustion, delegation, loop batch sizes 0/1/128, wheel in a clean environment | Script models and providers. Check the actual tool calls, usage, allowed side effects and terminal errors. Keep live model variability outside correctness gates. |
| P1 · Retention and scale | Hold a long pin during fixed-key churn, release it, repeat group waits, then run a hot key beside cold owners | Check read floors, live object counts, outstanding requests, queue depth, worker age and process memory after warmup. Separate intentional delivery history and permanent bindings from transient growth. |

Start the concurrency matrix with one and two application slots crossed with one and two DDIR workers. Add four slots, more owners than slots, sparse frontiers and large frames nightly. Vary one factor at a time on a saved failure. Extend [the retention probe](../../scripts/ddir_retention.py) and [runtime measurements](../../scripts/compare_runtime.py) for sustained runs.

## Connect the proofs to the running system

Keep Lean for general claims about convergence, ordering and accounting. Keep TLC for bounded interleavings. Record each theorem's assumptions alongside the scenario that exercises them. In particular, the ledger's no-delay result has restricted conditions. Do not apply it to arbitrary churn, live prices or rules with additions.

Add a small composed TLC model of a source fence, two owners, one slot, an effect, a blocked rival and the reader awaiting publication. Allow explicit idle and external-wait states. Assert that outstanding internal work has an enabled transition or a named prerequisite. Under fair progress and eventual replies, check that each eligible owner advances, so an infinite loop of unrelated work cannot satisfy the property. Disable one wakeup and one slot release in separate mutations. Require the intended counterexample. Translate the shortest traces into scenario fixtures and check the same faults in the implementation.

For semantic changes update [MODEL.md](../../formal/MODEL.md), TLC and Lean together. A proof about an abstract transition does not check a missing Python queue write. Keep implementation mutants in temporary test copies or fault hooks, outside the shipped wheel. A mutant counts as caught only when the intended assertion fails. A build error or unrelated timeout earns no credit.

## Rollout and merge criteria

The order below is a proposal. Owners are roles. Each changeset has an exit test so work can proceed without committing to a calendar before measuring CI cost.

| Order | Owner and work | Exit test |
| --- | --- | --- |
| 1 · Close coverage gaps | CI maintainer adds the two missing files immediately, then classifies all collected cases by dependencies. Replace file lists with discovery plus markers. | Every collected ID has a required lane. Compare the union of executed IDs with collection in the same locked environment. Adding an unclassified test or skipping a required dependency fails CI. Keep the CLI check in both maintenance modes. |
| 2 · Make hangs actionable | Runtime maintainer adds the watchdog, event recorder and first booking scenario. | A frozen event loop yields a useful artifact. All three injected booking faults fail for the expected reason. The unmodified run drains or records exactly the intended wait. |
| 3 · Explore schedules | Runtime and dataflow maintainers build replay, reduction and the independent progress checks. Start with slot release, next-cut visibility, reply fences and opposing reservations. | Each P0 row has its required examples and mutant. A fresh checkout reproduces each saved failure with one command. Reintroducing the historical undo and rival bugs fails the suite. |
| 4 · Verify across boundaries | Formal and integration maintainers add the composed model, installed-program replay, real SQL observations and a separate worker process. | Model counterexamples have executable regressions. The same legal histories agree across applicable layers. A worker crash cannot leave CI waiting indefinitely. |
| 5 · Sustain reliability | Rotating test owner runs longer searches, resource checks and a weekly review of escapes and flaky cases. | A scheduled failure produces a minimized regression or a tracked investigation with owner and next action. Retire duplicate tests only after comparing failure detection. |

### CI lanes

- **Every change** runs discovery, formatting and type checks, generated binding and fixture checks, SDK/protocol, Rust server, wheel and planner checks, deterministic DDIR cases, the saved regression corpus, bounded schedules, existing Lean/TLC checks and real system scenarios. Use the optimized vendored server. Run Materialize engine tests one file at a time with `MZ_REQUIRED=1` and disposable databases. Preserve examples and both maintenance paths. Shard independent jobs using measured durations.
- **Nightly** rotates recorded seeds, extends the schedule bound, injects cancellation and backpressure, runs the larger concurrency matrix, checks implementation mutations and repeats fixed-key workloads. Report completed runs and actual transitions reached. A timed-out search is incomplete.
- **Before a release or vendor update** replay the corpus on the candidate binary, run planner round trips and the full matrix, repeat a sustained load and teardown test, and compare latency, backlog and retained state with the prior passing build on the same hardware. Block promotion on unexplained safety, progress or cleanup failures.

Keep deterministic regressions required from day one. Run new randomized and timing-sensitive jobs in observation mode until reproducible. After the first week, set runtime and memory budgets from comparable measurements. Preserve first-failure artifacts on any rerun. A flaky test needs an owner, an expiry and an equivalent deterministic check before it can leave a required lane.

### What a failed run must leave behind

Save the replay input, first expected/actual difference, last successful cut, source frontier, pending fences, per-tail upper bounds, outstanding DDIR request tags, oldest pin, slot epochs, queue occupancy, provider journal, relevant SQL rows and task/process stacks. Keep a bounded trace outside the failing process and collect diagnostics before database cleanup. Do not depend on a query to a stalled server to produce the report.

For every escaped bug, capture the smallest failing history on the affected revision, identify which assumption or boundary escaped, add a test that fails before the fix and passes after it, then vary one neighboring event order. If the old revision cannot run, reproduce the defect with a targeted mutation and record the limitation.

Review four numbers weekly. Track escaped safety and progress defects by class and repeat count, the fraction of failures replayable from the saved artifact, the fraction of P0 obligations with all required checks, and first-run failures that pass unchanged on retry. Also report PR duration and time to first useful diagnosis. Target zero repeat escapes, zero silently omitted tests and 100% of P0 obligations covered. Report actual counts alongside percentages. Code coverage can guide exploration but cannot certify progress.

## Reproduce the baseline today

From the repository root, use the local Materialize test instance on port 16875 or set `MZ_URL` to a disposable test instance. The last command needs the [formal toolchain](../../formal/MODEL.md#running-the-checks). These commands collect the inventory and exercise the two omitted files and related model checks.

```sh
uv sync --locked --all-extras
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run --locked --all-extras pytest --collect-only -q tests research/ddir
MZ_REQUIRED=1 uv run --locked --all-extras pytest -q tests/ddir/test_doubts.py
MZ_REQUIRED=1 uv run --locked --all-extras pytest -q tests/ddir/test_unknown.py
formal/spec/check.sh Unknown Mut_UnknownCite Mut_UnknownResend Contest Mut_ContestRefusal Timeline Mut_SourceFence
```

Compare collected node IDs with the union of the pytest directory and file selections in CI. Count a repeated CLI case once for inventory purposes and track its two maintenance modes separately. For TLC expect the three base models to hold. The four mutations must respectively violate `Drains`, `OneBooking`, `Drains` and `Fresh`.
