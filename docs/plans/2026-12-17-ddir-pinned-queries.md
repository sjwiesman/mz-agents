# Resolve pinned questions in DDIR

Follow-up to [worker protocol v2](2026-12-17-ddir-fact-stream.md) at `df807edc`. This branch permits breaking the worker wire, DDP inputs, internal SQL and server interface. Keep a fixed program for every deployment. User values remain JSON. Changing the syntax of SDK row reads is independent of this plan.

**Priority order.** DDIR determines the answer and the dependencies it creates. Preserve the exact assignment snapshot and safety fences. Minimize the number of times the worker waits for source progress. If a rule needs a later cut, implement the rule in DDIR and measure the wait.

## Which clock has to advance?

A Materialize progress cycle means waiting for the subscription to close another source timestamp. A local DDIR command, a request frontier advance and a socket round trip can all cost time without requiring a new source timestamp. Count these separately.

| Operation | Source progress needed | Where the decision belongs |
| --- | --- | --- |
| Assign a new job | A closed source cut, possibly already covered by the current advance | Scalar DDIR assignment |
| Read a row, call a helper, check a seal, reuse a range | Zero additional cuts | An indexed DDIR answer or a pinned DDIR query |
| Look up a receipt, resolve an entire wait group, determine acquisition rights | Target zero additional cuts, including arbitrary group members | Pinned DDIR query |
| Stage facts | Zero waits for closure | Existing unsealed inputs |
| Check historical links, terminals, waits, page membership and unwind order | Use the existing fenced finish | Scalar DDIR intake and validation |
| Authorize an external operation | Keep the fresh pre-send fence | Scalar DDIR delivery |
| Settle a send, skip or transfer | Keep the separate post-reply fence | Scalar DDIR settlement |
| Validate usage, compute mirror changes | Use the settlement or decision cut | Scalar DDIR outputs |
| Observe a local receipt from time t | Must cover t + 1, possibly in the same progress jump | Scalar DDIR feedback |
| Drain through a caller's fence | Cover the fence and any outstanding work or local feedback | Scalar DDIR quiescence, then Python confirms mirror commit |

A pending result at pin 10 stays pending even after a receipt appears at 12. End the attempt with its dependencies. Only a new assignment can use the later receipt. Never advance the main engine to an invented timestamp to answer a read.

## Feasibility checks completed

The vendored [server](../../vendor/differential-dataflow/interactive/server/README.md#server-command-reference) supports an optional exact key on a retained snapshot. Its [peek implementation](../../vendor/differential-dataflow/interactive/src/server/read.rs) builds a temporary dataflow. There is no general predicate or group argument to `peek`. But a second DDP program can import published arrangements in the same process and supply its own request input.

- [x] [Row probe](../../research/ddir/pinned.ddp) imports the production `mw::rows` and `mw::blocked` outputs. With the engine stopped at 10, five questions distinguish a present value, an absent key under a blocked source, ordinary absence, JSON null and a duplicate key. After advancing to 12, a new question at 12 sees 5 and a later question at 10 still sees 4.
- [x] [Group probe](../../research/ddir/pinned_waits.ddp) imports `mw::receipts`. It joins both visibility scopes and suppresses ready members of a partially pending group. After settlement at 4, a two-member group returns just the missing position. A single ready member returns the receipt. Asking again at 3 returns pending.
- [x] Check retention behavior. Dropping and reloading the query program preserves a retained old pin. After moving both producer floors to 12 and reloading, a read at 10 fails. The probe also reproduces a limit on trimming request history described below.

Run `scripts/build_ddir.sh` or set `MZ_WORKFLOWS_DDIR_SERVER`, then `uv run pytest -q research/ddir/test_pinned.py`. The [tests](../../research/ddir/test_pinned.py) use the actual engine with deterministic source edits and no live Materialize connection. They demonstrate feasibility. They do not establish bounded memory or production latency.

## Phase 1. Establish the read contract and baseline

- [ ] Capture the current [stream](../../src/mz_workflows/runtime/stream.py) and [provider](../../src/mz_workflows/runtime/providers.py) behavior at fixed cuts. Record question order, pin, answer bytes, trusted evidence, operation IDs, tickets, commands, deadlines, history and public deltas. Include concurrent slots at different pins and a stalled source.
- [ ] Define typed request and answer records. Use assignment ID, active occurrence and request ordinal for correlation. Give each group member a position. Keep the local request number separate from source times, declaration IDs and arbitration tickets.
- [ ] Keep protocol checks before disclosure. Python verifies the connection, live grant, authorized callable or source, local handle and canonical arguments. It executes registered callbacks for keys, budgets and allocations. DDIR receives only trusted terms. A worker cannot select an owner, pin, charge or acquisition.
- [ ] Define one answer for each authorized request. Reject missing, duplicate or contradictory responses as protocol errors. Never silently read at the latest timestamp after losing a pin. Keep tags explicit in production, including pending, refusal, missing, blocked, JSON null, empty text and zero usage.

| Question | DDIR result | Python logic to remove |
| --- | --- | --- |
| Read(source, key) | Present(value), Missing, Blocked | Combining source-wide and per-key availability in `Stream.fetch` |
| Call(owner, question) | Reuse(value), Execute | Interpreting lookup misses as execution policy |
| Step(owner, question) | Sealed(value), Reuse(value), Execute | Sequential seal and reuse lookups in `Stream.lookup` |
| Range(owner, descriptor) | Reuse(boundary), Execute | Choosing between cached and executable ranges |
| Wait(group, members) | Ready(ordered answers), Pending(missing positions) | Shared and private lookups, group readiness and dependency selection in `receipt` and `Stream.group` |
| Compensation(forward declaration) | Earned(operation, target, receipt), Denied | Deciding ownership and maintaining an independent acquisition history |

## Phase 2. Choose the cheapest DDIR path for each question

**First cutover.** Build a step lookup from [seals and reuse](../../src/mz_workflows/runtime/graph.ddp). A seal wins for a step. An ordinary call to the same helper remains reactive. Use a keyed peek for an already materialized answer. A finite index can represent a miss by a documented empty result with a single fixed decoding, or use the query path for an explicit Execute result. Keep the exact original question and pin. Compare both paths before choosing.

**Parameterized queries.** Use a second program of width two for questions that need supplied keys, missing rows, owner-specific joins or arbitrary groups. Keep the [main program](../../src/mz_workflows/runtime/engine.py) scalar. Its root feedback, timers, tails and public timestamps keep their existing meaning. The query program is read-only with respect to engine state.

1. Import only retained scalar lookup arrangements. A producer edit at t appears at `[t, 0]`. A point `[p, n]` includes exactly the imported edits through p.
2. A single request writer allocates increasing local sequence numbers. Batch independent questions when useful. Insert all members at `[pin, n]` and retract the same rows at `[pin, n+1]`. Seal the request input to `[oldest retained pin, n+1]`. The first coordinate must never jump past a slower assignment. If there are several local inputs, advance every contributing frontier.
3. Peek the keyed result at `[pin, n]` using the binary format. Await local completion only. The server supports scalar tails only. Group feed and seal with `open` and `shut`, then issue a separate peek. Correlate replies by request ID and keep the source pump free to advance.
4. Return the worker answer and relay DDIR's selected typed evidence to the existing staging path. The scalar program cannot import a wider trace. Preserve ordering and count the bytes of this round trip. Use only trusted DDIR output for evidence.
5. Hold the assignment snapshot until every dependent read finishes or is cancelled. Bound outstanding questions and bytes. On a failed read or lost pin, fail the exchange and discard provisional state.

Do not materialize the cross product of owners and shared receipts or enumerate possible absent keys. The row probe shows why a key that has never existed still needs a source readiness check.

### Retention is the production gate

A retracted request disappears from the next answer, but its history can remain readable. The server's [trim rule](../../vendor/differential-dataflow/interactive/src/server/progress.rs) requires a single floor below every commanded frontier point. With frontiers `[13, 0]` and `[10, 5]`, trimming to `[10, 4]` fails. Moving only the source floor cannot compact the second coordinate. Importers also own independent holds.

- [ ] Start with bounded generations of the query program. Limit each generation by bytes and request count, stop admission to it, drain replies, drop it and reload against the retained scalar arrangements. Keep at most one retiring generation alongside the current one. Never trim a producer past the oldest live or in-flight pin. Test cancellation, reload while the source is idle, and teardown with pending requests.
- [ ] Measure import setup, historical replay, request churn, source churn, compaction, memory and tail latency over many rotations with a long-held old pin. Include a large mostly unchanged source. Require stable memory after release and no per-request entanglement with future source edits beyond the bounded generation.
- [ ] If rotation costs dominate, evaluate a generic server operation for short-lived parameterized DDP reads over retained arrangements, or a safe product-time compaction extension. Keep workflow rules in DDP. A server change needs its own progress, read-floor and cleanup tests.

### When an extra source cut is acceptable

Prefer a direct indexed answer, then a local request advance. For an unsupported query, first try a separate scalar DDIR program fed a bounded set of unmodified keyed candidates read at the original pin. Python forwards all scopes and explicit completion markers. DDIR resolves the candidates. Measure the extra traffic.

If that is insufficient, submit the question and trusted pinned candidates to the main program at its next open time. Batch independent questions into one cut. Preserve the original assignment and evidence, even if newer edits arrive. A join at the later cut sees the later state even when the request carries an earlier pin. Require a complete pinned input or retained version history. An incomplete answer must never be interpreted as absence.

Record each such exception by question type, why the local path failed and its measured cost. Wait for ordinary subscription progress only when needed. Never block the subscription loop on the response it must drive. A stalled source may stall this fallback. Keep the rule in DDIR even when a new cut adds latency.

## Phase 3. Move waits, ownership and historical validation

- [ ] Resolve individual receipts as one-member groups using the same visibility rules as [receipt invalidation](../../src/mz_workflows/runtime/receipts.ddp). Check multiplicity before deduplication. A fully ready group includes definitive refusals. Preserve repeated handle semantics and the worker's requested order. A pending group records only missing waits. Include mixed observations and actions, shared commits, owner-specific refusals and expired observations.
- [ ] Have DDIR derive compensation rights from a successful owned forward operation and the registered inverse. Return a scoped right for the earlier declaration. On reversal, validate that right before invoking any inverse callback. Python may retain a scoped token or trusted payload needed by a callback. DDIR checks the earned prefix, failure point and reverse order at finish.
- [ ] Move relational suspension checks to [validation](../../src/mz_workflows/runtime/validation.ddp) at the existing finish. Include step position, wait membership, timers relative to the assignment pin, allowed range descent, and continuation after blocking. Retain early grant checks when continuing would disclose data or run a callback. Preserve the [intake gate](../../src/mz_workflows/runtime/intake.ddp) for every downstream relation.
- [ ] Replace the wire once if the new answers need it. Update both peers, version rejection, fixed protobuf bindings, fixtures and vectors together. Delete superseded peeks and Python decisions after replay parity. No compatibility graph or deployment-time code generation.

## Phase 4. Remove the remaining decisions in the pump

- [ ] Emit quiescence from DDIR after accounting for active jobs, immediate reassignment, runnable demand, pending authorizations, partial streams and next-timestamp feedback. A future timer alone does not prevent a drain. Python waits for the caller's source fence and mirror commit before acknowledging. Remove the allocation-tail heuristic from `pump`.
- [ ] Check reported usage against the outstanding reservation inside [settlement](../../src/mz_workflows/runtime/delivery.ddp). Gate release, charges, receipts, history and settlement together on a valid reply. Overrun fails closed. An omitted measurement keeps the full charge and explicit zero releases it. Keep unknown external outcomes distinct from definitive refusals.
- [ ] Have DDIR emit publication-ready changes for replacements, withdrawals, immutable releases, balances and history. Preserve a single version per key and timestamp, including a simultaneous negative and positive change. Python binds columns and commits all tables atomically. Keep retention and database maintenance in the transport layer.
- [ ] Review `Stream`, `Policy`, `deliver`, `pump` and `publish` against the [runtime boundary](2026-12-17-ddir-runtime-boundary.md). Retain application schema checks, callback execution, capability checks, connection management, source fences, snapshot retention and atomic writes.

## Acceptance

- [ ] Pause source progress immediately after assignment. Finish a chain of dependent reads, calls, seals and grouped waits against the fixed pin. Assert zero new source closures and zero `mz_now()` calls for those queries. Publication must remain fenced. Test any documented slower path separately.
- [ ] Replay identical edits, IDs, ticket order and pins against the baseline. Compare answers, trusted dependencies, repair choices, authorizations, operations, balances, seals, drain timing and timestamped public deltas. Exercise same-cut replacement, stale responses, changed-and-restored inputs, cancellation, source-wide blocking and late provider replies.
- [ ] Report source cuts waited on, local seals, peeks, bytes, p50 and p95 latency, throughput and peak memory for single requests, large groups, many dependent turns and interleaved pins. Use the default DDIR worker count and vary application slots. Compare against the existing direct peeks before switching each family.
- [ ] Run SDK, protocol, DDIR, planner, live Materialize and example tests. Update the [formal model](../../formal/MODEL.md), TLC and Lean together for semantic changes. Include the pinned-read invariant under interleaved requests and delayed progress, and run both formal check scripts.
