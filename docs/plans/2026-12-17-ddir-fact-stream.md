# Stream worker facts into DDIR

Proposed follow-up to the [typed runtime boundary](2026-12-17-ddir-runtime-boundary.md). This is an alpha wire break. Replace both peers together. Keep the workflow authoring API, Materialize views, native timestamps and application JSON. Use fixed, handwritten engine records. No per-application schemas or deployment-time code generation.

## Target

Python must be able to forward a fact and forget it. Only DDIR needs to know which facts form a valid workflow graph. Preserve **one assignment, one pinned snapshot and one atomic decision**, even when an invocation calls many helpers.

Today a miss runs a child on the [SDK stack](../../src/mz_workflows/sdk/worker.py). The SDK also saves every child in [RoundResult](../../proto/mz_workflows/protocol/runtime.proto). [Ledger.verify](../../src/mz_workflows/runtime/evidence.py) resolves slots into a second graph of proofs. The [input encoder](../../src/mz_workflows/ddir/inputs.py) scans those proofs for cited handles, collapses repeated questions and expands the graph into rows. Streaming individual node traces while retaining the ledger would leave the second graph intact.

| Component | State it needs | State to remove |
| --- | --- | --- |
| Worker | Live user stack, current values and effect handles, bounded outgoing batch | Completed traces, local node indexes and an invocation-wide result tree |
| Runtime | Connection, assignment pin, sequence counter, active function grants and bounded transport queues | Read and answer archives, child maps, proof lists, range forests and saga replay |
| DDIR | Provisional facts per assignment, validated graph, reservations and output history | Dependence on Python proving relationships before a join |

A worker may execute a child immediately on a lookup miss. Scheduling every miss as a separate assignment would add source fences and could change the snapshot seen by the parent. Keep the stack for execution. Drop completed child frames as they return.

## 1. Break the worker protocol first

### 1a. Establish the contract and a replay

- [ ] Capture representative executions at `de6d0a6a` before changing either peer. Record source cuts, assignments, pinned lookup answers, operation IDs, fact order and timestamped public deltas. Include a helper used twice, an equal-answer repair, a suspended loop, a saga, an atomic page and a single decision awaiting review.
- [ ] Require a new protocol version on `Hello` in addition to the manifest. Reject a missing or mismatched version before assigning a slot. Replace `RoundResult`, `Trace` and positional `Slot.local` outright. Keep one protocol in the shipped runtime.
- [ ] Use a typed assignment ID (connection slot and assignment epoch) and an ordered stream of bounded fact batches. The runtime binds the connection, owner, pin and root from the assignment. A worker cannot nominate a ticket, owner, source timestamp, operation ID or resource charge. Keep worker and trusted runtime facts on separate input paths.

| Proposed message | Meaning |
| --- | --- |
| `Invoke` | Run the assigned question with a root grant at the pinned epoch. |
| `Read`, `Call`, `LookupReceipt` | Ask under a live function grant and site position. A call miss grants access to that exact child. |
| `Declare`, `Use`, `Wait`, `Step` | Record one ordered site or one member of a wait group. Refer to existing grants and declarations by assignment-local ID. A fetched answer need not have been consumed. |
| `Return`, `Suspend`, `Transition`, `Finalize` | Close one occurrence with a typed terminal fact. Carry page members, review choices and demand terms as separate facts. Only executable leaves return transition results. |
| `Finish` | End the stream with its final sequence number. This is the only worker event eligible for a publication ticket. |

Keep reads and lookups synchronous at the pin. The runtime checks a request against its active grant, emits a trusted fact and responds directly. No request waits for a staging cut. Keep only active declaration bindings needed for receipt lookups and release them when the declaring frame closes. A worker can cite earlier IDs, but only DDIR can match them to prior facts. Reject worker-supplied copies of trusted answers.

Use explicit variants for missing, blocked, pending, refusal and success. Preserve exact JSON bytes, including `null` and `""`. Distinguish an occurrence ID from a reusable question. Two calls can ask the same question at different positions. Repeated uses cite the earlier answer without resending its payload.

### 1b. Build the DDIR intake before switching the worker

- [ ] Stage facts by assignment ID and occurrence in a new DDP module ahead of [nodes](../../src/mz_workflows/ddir/nodes.ddp) and [admission](../../src/mz_workflows/ddir/admission.ddp). Use the existing source cuts. Batches need no new Materialize timestamp query. At finish, combine previously staged facts with this cut's facts, including a final batch that arrived with the finish.
- [ ] Fence only the finish with the existing post-reply Materialize read. Assign its ticket in closed-batch order. Check the exact active assignment, contiguous sequence, one terminal per occurrence and a single root matching the assigned question. Check deadlines against the pin and allow only one suspension reason per occurrence. Include helper and range repair roots. Validate multiplicities before applying distinct.
- [ ] Derive a valid ticket relation. Gate **all** graph replacements, reads, seals, declarations, admissions and allocations on it. An unfinished stream must never influence demand or external authority. A well-formed stale proposal still follows the normal resolver and returns its slot. A malformed stream fails closed with a protocol error. No part of the ticket survives.
- [ ] Retract staging on acceptance, stale rejection or abort. A timeout or disconnect must discard provisional state or terminate the private server, preserve the prior decision and prevent a late frame from settling a successor. Bound queued bytes and in-flight facts per attempt. Apply backpressure and fail explicitly on oversized attempts. Never keep an unbounded Python list until the next progress event.

**First vertical test.** A parent asks a helper for a price at 10. The helper reads West and returns 4. DDIR receives the child facts at 11. At 12 the parent uses that answer twice and returns 8. Before finish there is no new live result, helper reuse or action. After a finish fenced at 13, DDIR sees one helper and two ordered sites. Repeat with all facts at 13, a source change between 11 and 13, and a disconnect before finish. Compare against the recorded execution at the same cuts.

### 1c. Replace graph verification and remove the old path

- [ ] Move the checks below into DDIR with negative tests for each. Validate grants **before** Python reads a source, looks up a receipt or runs application policy. A later graph rejection cannot undo a disclosure. Use the active call stack for nested authority and retire a child grant on return. DDIR owns the historical links.
- [ ] Have the SDK emit sites as execution proceeds, flushing before a dependent lookup, at a bounded batch size and at finish. Keep `ctx.all` grouped. Record exactly which fetched answers were consumed or awaited. Bind declarations once on the trusted side and use declaration IDs for later receipt queries. Keep trusted key, partition, price and allocation callbacks and schema validation at the application boundary.
- [ ] Delete `Ledger.verify`, `Proof`, `FinalProof`, `Completion.proofs`, `Completion.cached`, `Ranges`, `proof_facts` and the worker's trace accumulator. Retain per-value validators. Replace Python graph fixtures with fact streams. Do not ship a translator that rebuilds the old result.

| DDIR responsibility | Required rejection or behavior |
| --- | --- |
| Grants, edges and root reachability | Reject a missing or foreign reference, orphan, cycle, unauthorized local miss or conflicting answer. Join by occurrence before grouping by question. Preserve the existing last-equivalent-occurrence rule using explicit completion order. |
| Ordered dependencies | Reject use before declaration, duplicate resources, continued execution after blocking, inconsistent waits and a step proposal for the wrong final child. Derive driver evidence from the assignment. |
| [Ranges](../../src/mz_workflows/runtime/spans.py) | Check scope, descent, contiguous state, gaps and stopping. Compose structural answers from leaves and cached boundaries. Keep canonical application state and scalar descriptor checks in Python. |
| [Sagas](../../src/mz_workflows/saga.py) | Derive the owned forward receipts and reverse order from positions. Reject an unearned inverse, foreign acquisition or continuation after a failed reversal. |
| Final workflows | Enforce pure root, complete read coverage and page membership. Bind fallback, review and demand to the pinned driver. Keep result decoding and identity-preserving schema checks in Python. |

## 2. Simplify assignment

- [ ] Make [assignment](../../src/mz_workflows/ddir/assignment.ddp) emit typed evaluate and service commands keyed by assignment ID. Remove the empty-function sentinel, service-as-owner encoding and nested tuple unpacking in [the pump](../../src/mz_workflows/ddir/engine.py).
- [ ] Let DDIR join finishes to its busy assignments and derive owner, question, slot release and uniqueness there. Remove the Python owner set and full-job equality checks only after proving exclusivity. Keep a connection-to-active-ID mapping for response routing, snapshot retention and drains. A mismatched frame cannot release a slot.
- [ ] Replay late connections, duplicate returns, a hot owner, a sparse progress jump and immediate reassignment at the same cut. Retain the minimum active read pin until completion. Check that idle drains cannot overtake partial streams or pending local receipts.

## 3. Simplify delivery

- [ ] Preserve the source fence before send. Turn [delivery](../../src/mz_workflows/ddir/delivery.ddp) into a command tail with one explicit send or no-send disposition per authorization. Route positive changes by assignment ID. Remove the per-check future, delivery peek and inference from an empty lookup.
- [ ] Send only handler arguments, stable operation identity and the usage bound. DDIR keeps the full reservation, including the offer, promotion clock and prior receipt. Python validates the outcome against the registered handler and forwards one typed reply. Keep the fenced acknowledgment for skips and transfers.
- [ ] Test withdrawal on either side of authorization, stale responses, promotion without a provider call, zero versus absent usage, stock failure and unknown outcomes. Never turn an ambiguous external outcome into a definitive refusal or an automatic retry.

## Acceptance

- [ ] Compare the old and new timestamped assignments, public answers, balances, seals, delivery history and provider sends at identical source cuts. Vary frame boundaries and application slots using the default DDIR worker count.
- [ ] Grow completed sibling count at fixed depth, payload size and batch size. Measure peak Python allocations separately for worker and runtime, DDIR staging after cleanup, frames, bytes, peeks and latency. Inspect retained objects for completed nodes or edges. Allow live application values and bounded caches. A graph-shaped dictionary or a growing serialized reply buffer fails the goal.
- [ ] Regenerate the fixed protobuf bindings with `scripts/gen_proto.sh`, update [frame fixtures](../../tests/protocol/fixtures.py), [identity vectors](../../tests/protocol/vectors.py) and protocol documentation. Run protocol, SDK, DDIR, examples, planner and retention checks. For semantic changes update the [formal model](../../formal/MODEL.md), TLC and Lean together and run both check scripts, including the mutation verdicts.

Start with the helper replay and DDIR staging gate. Do not change scheduling or provider dispatch in the protocol cutover. That keeps timing differences attributable to one change at a time.
