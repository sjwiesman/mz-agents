# Check what workers send, what the engine admits and what readers see

**Proposed for `ddir-runtime` at [7fb542c6](https://github.com/sjwiesman/mz-agents/commit/7fb542c6099707bb889487d0084b22bba56e879d).** Keep the [trusted local worker contract](../protocol.md). Check the evidence the runtime can verify independently. Preserve failures in the application, ledger and public views as separate observations so a bad worker cannot hide a second defect.

## Failure inventory

**18 of 16,724 schedules broke a property.** [Push CI](https://github.com/sjwiesman/mz-agents/actions/runs/52205139622) and [nightly](https://github.com/sjwiesman/mz-agents/actions/runs/52205139586) finished. All failures came from simulation searches. Both reporters succeeded. The 22 labeled issues represent 19 distinct minimized schedules because a schedule can break several properties. The counts below use the original reports.

| Search | Schedules | Failed | Findings |
| --- | ---: | ---: | --- |
| [Push CI](https://github.com/sjwiesman/mz-agents/actions/runs/52205139622/job/161437202757) | 528 | 2 | Seed 2470159 broke `balanced` and `same end` ([#34](https://github.com/sjwiesman/mz-agents/issues/34), [#36](https://github.com/sjwiesman/mz-agents/issues/36)). Seed 2470443 broke `no leaks` ([#35](https://github.com/sjwiesman/mz-agents/issues/35)). |
| [Every single fault](https://github.com/sjwiesman/mz-agents/actions/runs/52205139586/job/161436973126) | 3,240 | 3 | All three claim positions broke both seat checks. [#52](https://github.com/sjwiesman/mz-agents/issues/52), [#53](https://github.com/sjwiesman/mz-agents/issues/53), [#54](https://github.com/sjwiesman/mz-agents/issues/54), [#55](https://github.com/sjwiesman/mz-agents/issues/55) |
| [Every switch of builds](https://github.com/sjwiesman/mz-agents/actions/runs/52205139586/job/161436973109) | 1,232 | 0 | No violation. |
| [Random 1](https://github.com/sjwiesman/mz-agents/actions/runs/52205139586/job/161436973154) | 2,965 | 4 | Claims 41002534 [#37](https://github.com/sjwiesman/mz-agents/issues/37) and 41002956 [#40](https://github.com/sjwiesman/mz-agents/issues/40). Slots 41000503 [#38](https://github.com/sjwiesman/mz-agents/issues/38) and 41002693 [#39](https://github.com/sjwiesman/mz-agents/issues/39). |
| [Random 2](https://github.com/sjwiesman/mz-agents/actions/runs/52205139586/job/161436973092) | 4,916 | 5 | Claim 42000132 [#41](https://github.com/sjwiesman/mz-agents/issues/41). Stock 42003869 [#42](https://github.com/sjwiesman/mz-agents/issues/42). Versions 42001081 [#43](https://github.com/sjwiesman/mz-agents/issues/43), 42004491 [#44](https://github.com/sjwiesman/mz-agents/issues/44) and 42002331 [#45](https://github.com/sjwiesman/mz-agents/issues/45). |
| [Random 3](https://github.com/sjwiesman/mz-agents/actions/runs/52205139586/job/161436973122) | 3,843 | 4 | Claim 43000824 [#46](https://github.com/sjwiesman/mz-agents/issues/46) and [#51](https://github.com/sjwiesman/mz-agents/issues/51). Stock 43002331 [#47](https://github.com/sjwiesman/mz-agents/issues/47). Slots 43001309 [#48](https://github.com/sjwiesman/mz-agents/issues/48). Version 43000379 [#49](https://github.com/sjwiesman/mz-agents/issues/49) and [#50](https://github.com/sjwiesman/mz-agents/issues/50). |

All 18 originals reproduced locally with matching properties, details and fingerprints. Removing only the `corrupt` actions cleared every original. None repeated the isolation failure. All 19 distinct reductions replayed as well. Each issue includes its schedule and replay instructions. For the originals, download the `schedules-*` artifacts linked in the issues and run `uv run --locked python -m tests.simulation.search replay FILE` after building the [release server](../simulation.md#run-it). Use each adjacent `.report` to compare versions, provider calls and outcomes.

## What the failures establish

### A worker can change the request

The [shop](../../tests/simulation/shop.py) normally takes one unit from `seats/all` for every winning claim. In the CI failure the submitted take named `seats/root`. In the three single-fault runs it named `seats/allx`. Every original report shows two units on `all` and one on the other key. The application reported three winners. The [compiler](../../packages/runtime/src/mz_workflows_runtime/rules.py) applies the declared limit of two **per key**. Neither key exceeded that limit.

The shop hardcodes `all`. These traces require an injected change, and give no evidence that racing ordinary shop workers can exceed the limit. A real application could produce the same split by using inconsistent spellings of one event ID. The [artifact](../../src/mz_workflows/sdk/export.py) stores pool limits and rule settings. The [worker](../../src/mz_workflows/sdk/driver.py) executes the policy that chooses the key and amount.

The [simulator](../../tests/simulation/run.py) recognizes an accepted altered reply for some individual answer checks. Its aggregate checks still assume all claims requested one unit on `all`. Dropping those checks whenever any frame changes would hide real overbooking, undercharging and publication loss.

Across **eight claim failures**, six changed keys, one duplicated a take and one doubled its amount. The last two consumed both units for one winner. **Two stock failures** changed the rule independently of the hold payload. One removed a two-unit charge and the other changed a one-unit charge to two. The stock checker sums payload quantities. Trace the effective rule separately from the payload and verify what DDIR posts at each grant, replacement and release. A discrepancy in application intent alone does not prove incorrect ledger arithmetic.

### A first greeting can exclude later workers

The first `Hello` in #35 changed the digest from `1` to `1x`. The worker died, build 2 took over and [admission](../../packages/runtime/src/mz_workflows_runtime/engine.py) correctly refused later workers offering `1` for build 1. [The protocol](../protocol.md#builds) pins the first nonempty digest per build and language for the session. The simulator converts a nonnumeric digest to version 1 when counting eligible workers. It therefore expects a slot for a worker that cannot join. Its [earlier treatment of forged digests](../simulation-findings/README.md#other-observations) only covers the active build and exits the drain early.

**Four slot failures** involved nonnumeric pins. **Four answer failures** involved the simulator looking up a version under `python` when a worker declared another language or supplied a nonnumeric digest. In 43000379 the same build admitted code 4 as `python` and code 2 as `root`. The latter completed `n0`. Its answer was 2, while the simulator expected 4. A per-language digest check cannot guarantee equivalent implementations across languages. Track which worker supplied each result, and flag incompatible implementations as a separate deployment assumption. Keep checking the build at the answer’s epoch.

### Shrinking and required coverage

The minimized schedules in #40 and #42 lost the stock row for `a`. They also reported `progress` when a hold [waited for a missing fact](../../packages/runtime/src/mz_workflows_runtime/ddp/functions/decide.ddp). The wait persisted after removing corruption. Restoring the missing stock with either 1 or 8 units cleared the progress complaint, retained the original failure with corruption, and passed without it. The original reports had no progress violation.

All three random shards independently missed `a person took an answer back`. This alone fails [nightly](../../.github/workflows/nightly.yml) even if the other findings are resolved. A local sweep of 288 schedules varied initial mail failure, manual response time, progress ticks and a second fault around the repeated call. All passed. Three reached withdrawal with manual delays of 1,050 or 1,100 ms and a 20 ms tick. The shop generator currently selects 100, 1,000 or 3,000 ms. The witness is reachable but unreliable under the current mix.

### Two different keys can publish as one

**Separate framework defect found locally.** With no frame faults, vary the shop policy to take one unit per request from a generated key. Use three requests at 0, 100 and 200 ms with keys A, A, B and a limit of two per key. Compare the raw DDIR balances before [`storable`](../../packages/runtime/src/mz_workflows_runtime/bridge.py) with the public keys after conversion. With A ending in U+0000 and B ending in U+FFFD, the engine produces amounts 2 and 1 for distinct keys. The bridge substitutes U+FFFD for U+0000, so both map to the same public identity. Reversing the two suffixes produces the same collision. Five control pairs, including composed and decomposed Unicode and keys containing slashes, retain separate identities.

The SDK accepts both keys. The collision occurs before database I/O. [`mirror_heads`](../../packages/runtime/src/mz_workflows_runtime/bridge.sql) selects only the latest version per public identity. This experiment uses the simulated database. It establishes a loss of identity at publication and does not establish an overdraw in DDIR.

## Would a checksum help?

The current [fault injector](../../tests/simulation/network.py) edits a serialized protobuf field and passes the reserialized frame to the SDK transport. An integrity check computed there would cover the new bytes. A check computed earlier could detect accidental changes between computation and verification. It cannot establish that the sender chose the intended key, amount or digest. Neither check detects a later collision in the bridge.

Keep the wire format unchanged for these findings. Model damaged transport bytes separately from well-formed worker mistakes. If a deployment requires a specific digest or an invariant charge, it needs an independent declaration. A deployment can supply allowed digests by build and language, and an artifact can describe a mandatory rule derived from the pinned input. A digest reported by a worker remains a claim about the code it runs. Enforcing arbitrary Python policy independently would require a larger change to the trust model. Treat that as a separate product decision.

## Implementation order

Use one commit per step. Generate histories and faults for the class of errors. Keep saved examples for diagnosis outside test discovery. For each step demonstrate the failure or blind spot before the change, then verify that the stronger checks reject deliberate defects.

### 1. Preserve identity at publication

- [x] Generate keys in [the workloads](../../tests/simulation/workloads.py) that differ in one character, including controls, the replacement character, separators, Unicode normalization and repeated prefixes. Vary order, updates, releases and simultaneous grants. Compare distinct accepted identities and amounts at each commit with public heads and history, including tombstones.
- [x] Reject U+0000 in keys before they enter accounting or trigger a provider call. Enforce the rule for takes, additions and references in the shared [rule validator](../../packages/contracts/src/mz_workflows_contracts/rules.py) on the runtime side. The wire accepts frames from older and custom workers too. Audit other paths to the mirror and delivery log for keys that bypass it. Keep U+FFFD legal. Restrict replacement to free-form diagnostics. Preserve valid JSON escaping. Document the key restriction and align the SDKs and portable contract checks.
- [x] Verify that rejection is contained to the bad request, no partial grant or external action escapes, and unrelated work completes. A mutation that maps two keys to one must fail even when both accounts have equal balances. Check compatibility with deployed artifacts before changing the accepted domain.

### 2. Trace worker proposals through admission

- [x] In [the network](../../tests/simulation/network.py) and [the observer](../../tests/simulation/run.py), record original and delivered fields by connection, worker, assignment and batch position. Distinguish faults that never fire, identical bytes, rejected messages, accepted completions and winning proposals. A set of changed bytes or a permanent flag on an owner can implicate a later clean attempt. Discard staged facts on loss or rejection.
- [x] Independently replay the shop’s accepted rules against per-key balances. Use assignment and proposal identity to match the binding that actually won. Count repeated takes, explicit zero, empty rules, refusal, and alternative keys. Check the available capacity before the decision, the winning or fallback outcome and atomic ledger deltas at every publication. Any unexplained balance, excess grant, missing charge or extra debit fails, even for an altered proposal.
- [x] Extend the same comparison to stock allocations. Track the requested payload, actual charge and provider reservation separately. Check holds, edits, failed replacements, releases and promotions on shared SKUs. Confirm cumulative usage and history in the same publication, including after a supply drop.
- [x] Keep the original one-seat application check for unaffected claims. For a valid changed request, report the difference from application intent and the resulting effect. Derive the expected outcome for competing clean claims from remaining capacity. Reapply strict checks on the next clean attempt. Reject structurally invalid evidence even if the balance happens to look right.
- [x] Broaden [generation](../../tests/simulation/generate.py) across fields and message types. The single-fault search currently tries eight selectors per send. Use field coverage and actual delivery counts to exercise more variants within the search budget. Include valid and rejected changes, repeated messages, multiple workers, and the same owner retried after a bad batch. Inject missing and duplicate ledger changes, an over-capacity grant and a changed clean answer alongside an unrelated fault.

### 3. Model which workers can serve each build

- [x] Independently reconstruct the first nonempty digest observed at the protocol’s admission point for each deployed build and language. Check the runtime’s acceptance and rejection decisions against that model. Keep digests opaque. Use the worker’s actual code version for application answers. Exercise predeployment fences, empty digests, a full build, reconnects, crashes, switches and rollbacks.
- [x] Count only compatible continuing workers toward each build’s slot requirement. A forged pin can prevent progress even on the active build. Record which work is blocked and why. Keep checking other builds, unrelated work, open jobs, effects, and safety throughout. Restore progress obligations when service returns. Remove the blanket early return in `World.settle` once these checks cover it.
- [x] Require witnesses for a rejected conflicting worker, a matching replacement, and a build that becomes active again. Mutate the runtime to accept a conflicting digest, drop a compatible slot, leave a job open, or change the pin on rollback. Each must still fail.

### 4. Distinguish legitimate waits from stalled work

- [x] Generate absent, late, withdrawn and restored inputs for prices and pool limits. Infer blockers independently from the workload and accepted rules. Require the correct waiting reason, no premature grant, and eventual completion or visible failure once inputs return. A missing input for one owner cannot excuse a stall elsewhere.
- [x] Keep the original report and identify any new properties introduced by shrinking. Where possible, preserve the original trigger and avoid introducing unrelated violations. Include both original and reduced observations in diagnostics without changing the existing issue identity.

### 5. Exercise settlement withdrawal on every shard

- [x] Add a rotating generated family for repeated idempotent actions. Vary the first failure, delivery delay, worker loss, progress cadence and manual settlement time around the one-second retry boundary. Include a negative settlement while a repeat is out, an effect with a lost reply, withdrawal of the obsolete answer, and settlement with a receipt. Include controls where refusal stands or the repeat answers normally.
- [x] Check that a premature refusal never frees an unresolved resource, a late success is reflected once, and the final answer matches provider history. Require the existing witness in every shard. Measure reachability across multiple seed ranges within the shortest observed window of 2,965 schedules. Keep the random search alongside this rotation.

## Verification

Local diagnostic probes varied all 53 selectors of a claim batch and all 23 selectors of the first greeting across four build histories. Eleven claim selections broke the old seat checks, including changed keys, missing or repeated takes and altered quantities. Eight greeting histories broke `no leaks`. Eight corresponding rollback histories reached the early return. A temporary comparison of accepted takes with final balances exposed the NUL conversion and agreed with the four original claim failures’ ledgers.

For a healthy control, start at seeds 2470000, 41000000, 42000000 and 43000000. From each range take the first 80 shop schedules with at least two requests and two workers, skipping every fifth seed as the random search does. Apply `healthy_control`. All 320 passed the existing checks and the proposed final balance and slot comparisons. On copies of these observations the comparisons detected all 640 changes to a balance (zero or three) and all 461 removals of a required slot. These probes do not establish intermediate correctness or replace engine mutations.

- [x] Replay all original and minimized schedules from both runs with the vendored release DDIR server. Compare the original property, trigger and journal fingerprint before the fix. Remove the relevant fault for a control. After the fix check the resulting state and observations, including accepted changes and refused digests. A green exit alone is insufficient.
- [x] Run the simulation suite, generated campaigns above and [mutations](../../tests/simulation/test_mutants.py). Run DDIR admission and publication checks. Update the [formal model](../../formal/MODEL.md), TLC and Lean for any semantic change. Run repository checks and the existing SDK conformance jobs when changing the contract.
- [x] Repeat the push and nightly campaigns on the same commit, with fresh seeds as well as the original ranges. Check coverage by workload and verify the reporter reconciles each minimized finding. Keep the existing time limits and coverage requirements. No new real Materialize or network test environments are required.

**Result, 2026-12-28.** The [push CI](https://github.com/sjwiesman/mz-agents/actions/runs/52337951810) passed on `dd17da0f` and the [nightly search](https://github.com/sjwiesman/mz-agents/actions/runs/52336572796) on `c7a64481`. The two commits have the same runtime and generators. The nightly tried 8,133 random schedules, every single fault and every switch of builds, and found nothing. So the reporter had no new finding to reconcile, and only its [tests](../../tests/simulation/test_reporting.py) cover that.
