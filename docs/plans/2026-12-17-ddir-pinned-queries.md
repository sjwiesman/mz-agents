# Resolve pinned questions in DDIR

The [runtime](../../src/mz_workflows/runtime/engine.py) keeps one scalar workflow program installed. Its indexed outputs answer pinned questions. A short-lived [wait query](../../src/mz_workflows/runtime/ddp/waits.ddp) imports the receipt index for multi-member groups. [Intake](../../src/mz_workflows/runtime/ddp/program/intake.ddp) derives dependencies when the existing finish fence closes. Reads require no request clock, workflow reload or extra source fence.

This follows [worker protocol v2](2026-12-17-ddir-fact-stream.md). The worker messages and SDK are unchanged. The private DDP inputs now carry wait group bounds, observations and withheld positions. Deploy the runtime and bundled program together. User values remain JSON.

## Which clock has to advance?

A Materialize progress cycle means waiting for the subscription to close another source timestamp. A local DDIR command, a request frontier advance and a socket round trip can all cost time without requiring a new source timestamp. Count these separately.

| Operation | Source progress needed | Where the decision belongs |
| --- | --- | --- |
| Assign a new job | A closed source cut, possibly already covered by the current advance | Scalar DDIR assignment |
| Read a row, call a helper, check a seal, reuse a range | Zero additional cuts | An indexed DDIR answer |
| Look up a receipt, resolve an entire wait group, determine acquisition rights | Zero additional cuts | Pinned receipt index and temporary group join |
| Stage facts | Zero waits for closure | Existing unsealed inputs |
| Check historical links, terminals, waits, page membership and unwind order | Use the existing fenced finish | Scalar DDIR intake and validation |
| Authorize an external operation | Keep the fresh pre-send fence | Scalar DDIR delivery |
| Settle a send, skip or transfer | Keep the separate post-reply fence | Scalar DDIR settlement |
| Validate usage, compute mirror changes | Use the settlement or decision cut | Scalar DDIR outputs |
| Observe a local receipt from time t | Must cover t + 1, possibly in the same progress jump | Scalar DDIR feedback |
| Drain through a caller's fence | Cover the fence and any outstanding work or local feedback | Scalar DDIR quiescence, then Python confirms mirror commit |

A pending result at pin 10 stays pending even after a receipt appears at 12. End the attempt with its dependencies. Only a new assignment can use the later receipt. Never advance the main engine to an invented timestamp to answer a read.

## What the program can precompute

| Question | Keyed output at the assignment pin | Empty result |
| --- | --- | --- |
| Row | `rows(source, key)` returns a value or a blocked key | Check `blocked(source)`. Empty there means missing |
| Ordinary helper | `reuse(owner, question)` returns a valid live value | Execute |
| Step | `steps(owner, question)` returns a seal in preference to a reusable live value | Execute and suspend |
| Range | `range_reuse(owner, descriptor)` returns the transition boundary | Descend or execute under the SDK budget |
| Receipt | `receipts(resource, target, kind, scope)` returns a result or refusal with operation identity and any compensation grantee | Pending if both private and shared keys are absent |

The [graph](../../src/mz_workflows/runtime/ddp/program/graph.ddp) removes readable values under a blocked source. That means one peek for an existing row. Changing source-wide readiness can retract or restore many indexed values. The fallback handles keys that never existed. An encoded JSON null still has four bytes. A missing payload has none.

Only a sealed step lets its caller proceed immediately. An unsealed hit saves an execution but requires the same suspension and validation as an executed step. An ordinary call with the same arguments remains reactive.

[Receipt visibility](../../src/mz_workflows/runtime/ddp/program/receipts.ddp) is shared with invalidation. A successful shared commit carries a compensation grantee only for the acquiring saga and a registered forward action. The relay compares that capability to the active owner before retaining the callback payload. For a single member it issues two exact peeks together. A multi-member query joins both scopes in DDIR. Both paths reject duplicate copies and conflicting scopes. It avoids materializing owner copies of shared receipts.

## What becomes known during execution

The worker supplies a particular group of handles. The relay verifies every grant and canonical argument before reading the group. It sends an empty answer for every member if any member is missing. Otherwise the worker would see partial values, refusals or compensation capabilities before it may consume the group. The SDK restores repeated handles in caller order.

The [relay](../../src/mz_workflows/runtime/waits.py) uses a fixed program name per slot. It feeds positions and authorized keys in batches, closes the local input, peeks at the pin and drops the temporary program. A pending result lists only missing positions. Every other position becomes a `hidden` fact, with no receipt or observation data. Each fact carries the first position and size of its group. DDIR validates group coverage, positions, declarations and suspension. It derives dependencies from these staged facts at finish. A pending group keeps the missing members alone. A complete group consumes all terminal answers, including refusals. Independent declarations and earlier groups remain intact. The relay emits no prices for hidden observations.

The finish cut may contain later settlements or expirations. DDIR uses the current state for invalidation and scheduling only. It never substitutes a later answer for the one seen at the pin.

## Tests and limits

- [Pinned integration tests](../../tests/ddir/test_pinned.py) use a stationary scalar frontier for dependent reads, calls and mixed groups. They exercise interleaved pins, trim, blocked sources, missing values, duplicate keys, JSON null, private and shared answers, repeated handles, refusal, grant ownership, late settlement, expiry and malformed groups.
- [Graph tests](../../tests/ddir/test_graph.py) exercise selective range repair and simultaneous sealed and reactive reads against Materialize. [Intake tests](../../tests/ddir/test_stream.py) cover malformed streams, cancellation of provisional state, deadlines and reversal order.
- [Waits](../../formal/spec/Waits.tla) checks group disclosure and dependencies under arbitrary changes before finish. Mutations leak a partial answer, consume a partial group or use a later receipt. [Lean](../../formal/lean/Model.lean) checks the selection rule for arbitrary group lengths.
- A local replay of eight recorded source and ticket sequences matched public deltas, assignments and seals. The private grantee on the successful inverse was deliberately cleared. The operation and receipt stayed unchanged.
- [Retention check](../../scripts/ddir_retention.py) held an old snapshot for 901 turns of a 2,000-turn run. The server rejected reads below the new floor after release. Resident memory was approximately 66 MiB at turns 1,000, 1,001, 1,500 and 2,000 in that run. This measures a fixed set of changing keys. It gives no bound on growing source data or a pin held forever.

The [width-two experiments](https://github.com/sjwiesman/mz-agents/blob/c6908f9dd287ba48b75d83e41379b90a432c9355/research/ddir/test_pinned.py) remain research only. A scalar import holds the second coordinate at zero. The server's [trim rule](../../vendor/differential-dataflow/interactive/src/server/progress.rs) then prevents request history compaction. The [scalar wait query](../ddir-ephemeral-queries.md) uses the existing assignment pin. Dropping the query releases its import. The workflow program continues trimming through the oldest active pin. The [lifecycle tests](../../tests/ddir/test_waits.py) exercise cancellation, trim and slot reuse.

## Remaining decisions in the pump

- [ ] Emit quiescence from DDIR after accounting for active jobs, immediate reassignment, runnable demand, pending authorizations, partial streams and next-timestamp feedback. A future timer alone does not prevent a drain. Python waits for the caller's source fence and mirror commit before acknowledging. Remove the allocation-tail heuristic from `pump`.
- [ ] Check reported usage against the outstanding reservation inside [settlement](../../src/mz_workflows/runtime/ddp/program/delivery.ddp). Gate release, charges, receipts, history and settlement together on a valid reply. Overrun fails closed. An omitted measurement keeps the full charge and explicit zero releases it. Keep unknown external outcomes distinct from definitive refusals.
- [ ] Have DDIR emit publication-ready changes for replacements, withdrawals, immutable releases, balances and history. Preserve a single version per key and timestamp, including a simultaneous negative and positive change. Python binds columns and commits all tables atomically. Keep retention and database maintenance in the transport layer.
- [ ] Review `Stream`, `Policy`, `deliver`, `pump` and `publish` against the [runtime boundary](2026-12-17-ddir-runtime-boundary.md). Retain application schema checks, callback execution, capability checks, connection management, source fences, snapshot retention and atomic writes.
