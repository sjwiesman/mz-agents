# Preserve process isolation while an evaluation waits

**Implemented on `ddir-runtime`.** See the [verification results](../simulation-findings/README.md#process-isolation-across-a-build-rollback). Keep the process death count with the evaluation owner, identified by workflow and driver key, through periods when it has no runnable work. After two process deaths without an intervening reply, the next attempt must have a process to itself from assignment until release.

## Why the count disappears

In [run 245](../simulation-findings/README.md#process-isolation-across-a-build-rollback), a rollback restored an order waiting for a fee. The runtime processed a worker death at 259 ms, after the rollback and before the fee arrived at 286 ms. The order still existed. At that instant it had neither an entry in `evaluations` nor a running assignment because [the completion removed it from `held`](../../packages/runtime/src/mz_workflows_runtime/ddp/program/inputs.ddp). The join to `concerned` in [blame.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/blame.ddp) discarded the death in the same cut.

The next death counted as the first. In the [diagnostic variant](../simulation-findings/rollback-isolation.json) the scheduler let unrelated work join the retry six milliseconds after it started. Correct final answers alone cannot detect this risk.

## Contract

Apply the [existing isolation rule](../protocol.md#who-is-to-blame) to each logical job. A cut contains all changes at one logical timestamp.

| Event | Expected process death history |
| --- | --- |
| A started assignment loses its process | Count once for the job identified by the assignment ID, including a loss reported during suspension. |
| A worker times out, sends a broken reply, or never starts | Preserve the count. |
| The job answers, including an application error | Clear the count. A provider reply for a different job cannot clear it. |
| An input changes, a person retries, a build changes, or an evaluation waits | Preserve the count. A waiting job reserves no idle process until it is eligible. |
| The driver is ambiguous or its source cannot establish absence | Preserve the count until the source can establish withdrawal. |
| The driver is confirmed absent or the owner has a terminal binding | Keep isolation while an assignment is still running. Once the owner is retired and no assignment remains, discard its history. A later use of the key starts clean. |

Treat deletion and reinsertion in one cut as an edit. If the key returns while the old assignment is still running, the owner has never reached a cut with confirmed absence and no assignment. Preserve its history and apply the old assignment's outcome normally. Check this boundary explicitly in the model and simulator.

## Implementation sequence

### 1. Make the simulator check the whole lifetime

- [x] In [run.py](../../tests/simulation/run.py) and [line.py](../../tests/simulation/line.py), reconstruct expected isolation from assignment IDs, worker outcomes and driver history at each closed timestamp. Use the workload's driver bindings. `World.rows` currently covers only three workflows, and the latest table snapshot can be ahead of a cut. Replace the blanket exemption for deleted keys with an explicit retirement decision.
- [x] Compare that independent count with a simulation-only probe of the retained deaths, including the first loss. Compute expected process reservations from the independent history. Check actual process membership at assignment and every later join, including simultaneous starts. Count an isolated retry as covered only when it actually runs alone.
- [x] Extend the [generators](../../tests/simulation/generate.py) to vary build activation and rollback, provider waits, input edits, retry requests and competing arrivals on shared processes. Move losses before, into and after a pause, including the cut where demand disappears. Also generate pauses after a death has already been recorded.
- [x] Require witnesses for the same owner losing two processes without answering, resuming under contention, and finishing alone. Include controls for an intervening answer, silence, withdrawal and reuse, and waiting without tying up a process. Exercise service retries with open doubts. Where the source model lacks readiness or duplicate events, extend it to distinguish temporary unavailability from withdrawal.

**Before changing the runtime**, show that generated histories expose the missing count and unsafe sharing. Keep the saved schedules as diagnostic inputs outside test discovery. Land the runtime correction and any otherwise failing coverage together so each landed commit stays green.

### 2. Change retention in the dataflow

- [x] In `blame.ddp`, start with jobs that have a previous count or a fresh process loss. For evaluations, retain those entries while the owner is present, absence is unconfirmed, or an assignment is still held. Use [input presence and readiness](../../packages/runtime/src/mz_workflows_runtime/ddp/program/inputs.ddp) and [terminal binding semantics](../../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp). Follow [root withdrawal](../../packages/runtime/src/mz_workflows_runtime/ddp/program/nodes.ddp) but account for first attempts that have no saved root yet. Keep at most one count per affected job.
- [x] Preserve the existing service lifetime keyed by resource, including offers, candidates, unresolved doubts and running work. Verify that the evaluation change leaves provider retries and unknown outcomes intact.
- [x] Keep the existing isolation threshold and process selection in [assignment.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp). Keep question-specific backoff, retry and parking in [failures.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/failures.ddp). Two process deaths across different questions require isolation even when the current question has only one strike.
- [x] Check that retirement removes stored counts, paused owners create no runnable demand, and healthy owners with no losses add no death records. Document the lifetime and a worked example in the DDP file and protocol.

### 3. Verify the rule and its boundaries

- [x] Extend [Blame.tla](../../formal/spec/Blame.tla) and its configuration with bounded suspension, resumption and retirement. Allow demand to disappear during an assignment. Keep the independent `cost` history and check `Apart`, `Innocent` and `Drains` with explicit resumption assumptions for live jobs. Update [MODEL.md](../../formal/MODEL.md) and add a Lean result that temporary demand changes preserve isolation until reply or retirement.
- [x] Add mutations that discard a new loss during suspension, forget an earlier loss on a pause, retain a retired owner's count, or admit a neighbor to an isolated process. Require a specific failing invariant for each and green unmodified controls. Update existing text mutations to match the revised DDP rules.
- [x] Use the release DDIR server for the full simulation suite and a bounded generated campaign across the new combinations. Report reached combinations and mutation verdicts. Replay the journals for seed 2450283 and the diagnostic variant with one, two and four DDIR threads. Require matching fingerprints across thread counts for each schedule, correct answers, isolation for both affected orders and eventual progress for the competing order.
- [x] Run `formal/spec/check.sh`, `formal/lean/check.sh` and the repository formatting, type and lint checks. Leave real Materialize and networking coverage to the existing CI jobs. Record results and any additional defects in the [findings log](../simulation-findings/README.md).
