# A transport-only Python runtime for DDIR

Implemented on `ddir-runtime` from `c31db739`. The [fact stream](2026-12-17-ddir-fact-stream.md) supersedes the worker wire and delivery interface described here. This continues the [runtime plan](2026-12-15-ddir-runtime.md) with [native source time](../../formal/MODEL.md#native-source-time).

**Materialize → DDIR → user code → DDIR → Materialize.** Python moves facts along those links. DDIR decides what to run, which evidence holds, what can be sent, what settled and what to publish. User code supplies computations, policy functions and external results. The same handwritten DDP program serves every application.

A useful test for a change is to replay the same closed source changes and validated application replies directly into DDIR. At every timestamp the assignments, permissions, receipts, balances and published rows should be reproducible without a Python implementation of any engine rule. Include the original ordering, external IDs, connection events and source fences in the replay.

## What crosses each boundary

| Direction | Facts carried by the runtime | Decision made at the destination |
| --- | --- | --- |
| Materialize → DDIR | Signed keyed rows, readiness, fixed projections, progress and deployment facts | Determine availability, revisions, eligibility and work |
| DDIR → application | Pinned invocations, answers to permitted reads, authorized provider requests | Execute registered functions and external calls |
| Application → DDIR | Verified traces, declarations, policy outputs and definitive replies tied to assignments | Validate live evidence, arbitrate claims, settle effects and schedule repairs |
| DDIR → Materialize | Timestamped changes to answers, bindings, balances and delivery history | Serve public views and feed application views back as inputs |

The relay owns connections, framing, exact request correlation, backpressure, timestamp fences, pin retention and atomic publication. It can reject malformed or unsolicited frames. It cannot select a winning receipt, calculate a charge, grant a promotion or infer a decision status. Keep verification of handles, grants and canonical values at the trusted protocol boundary until an equivalent check replaces it. Moving a decision to another Python module does not achieve this goal.

## Type the engine once

Use named DDP records and enums for every fixed engine shape. Keep application values as exact JSON bytes even when Pydantic knows their schema. No generated DDP, schema compiler, generated application codecs or per-workflow types. Pass application names, registrations and field selectors as data. Keep the existing listener pool bound and source adapter plumbing.

| Domain | Static shape to represent in DDIR | Opaque leaves |
| --- | --- | --- |
| Source and graph | Row and readiness guards, root versus helper versus range, ordered witnesses, read and completion variants, deadlines and seals | Source values, helper arguments, workflow and helper results |
| Final admission | Owner, business key, admission ID, review request, choices, status, timestamps and resolution evidence | Original driver, proposed and fallback values, branch results, reviewer row |
| Policy and accounting | Capacity and partition key, debit or credit, budget lane, limit, window, sample key, units, expiry and balance | Application arguments used by policy functions |
| Delivery | Assigned offer, grant or skip, usage, outcome, receipt, operation identity, compensation acquisition and history | Action targets, receipts, observable arguments and results |
| Loops | Span descriptor, scope, depth, range, stop or continue, exclusive end and gap | Initial and current state, inputs and returned state |

Reuse [existing types](../../src/mz_workflows/runtime/ddp/types.ddp), including the read, node, job and operation variants in the individual programs. Replace packed keys, prefixed answers, magic integers and empty-value sentinels inside the rules. Distinguish an observed outcome from an effect operation ID. Distinguish missing usage from measured zero, failed samples from empty stock, and missing values from JSON `null` and `""`.

Use explicit tags and fixed tuples where the [codec](../../src/mz_workflows/runtime/codec.py) requires them. Decode once on entry to DDP and encode once on exit. Represent repeated entries such as review branches and page members as keyed rows with positions where order matters. The current codec treats lists as UTF-8. Avoid depending on a general list codec. Preserve existing fingerprints, byte equality, operation IDs and ordering wherever a key participates in arbitration. A change in tuple sort order can change a winner.

## Implementation sequence

Each step removes a named responsibility from the relay. Keep the public SDK and SQL views stable. Start with internal representations that fit the current worker wire.

### 1. Replace packed guard keys

- [x] Use `RowRevision(RowKey)` and `Readiness(Text)` as the two guard variants. Change both `edits` and `checks` in [resolver.ddp](../../src/mz_workflows/runtime/ddp/program/resolver.ddp) together.
- [x] Carry source and key directly from the pinned reads and signed source changes. Remove length prefixes and reserved scope strings from the DDIR path through [inputs.py](../../src/mz_workflows/runtime/inputs.py) and [evidence.py](../../src/mz_workflows/runtime/evidence.py). Keep one edit per changed guard at a cut. Derive edits before projecting away values or consolidating by key.
- [x] Extend [test_guarded_publication](../../tests/ddir/test_resolver.py) and [test_aba_before_binding](../../tests/ddir/test_admission.py). Compare guarded winners with the current resolver on Unicode and punctuation, same-key replacements, deletions, change-and-restore, readiness transitions and an edit at the reply cut. Use the default DDIR worker count. Vary application slots when testing scheduling.

This first change keeps the existing pulse timing and isolates representation from the later change in who derives guards.

### 2. Register policy and project source facts

- [x] Install budget limits and windows, action capabilities, inverse relationships, observation TTLs, capacity sources, sampling links and final workflow metadata once. Join them to declarations in DDIR. Remove repeated lookups of `app.limits()`, lane prefix parsing and construction of stock argument JSON from the pump.
- [x] For fields inside opaque source rows, use fixed Materialize projections over the existing input adapter and registration rows. Supply raw limit and price candidates, review labels and page length plus indexed member keys alongside the original signed row in one subscription. Preserve the same timestamp, multiplicity and readiness. Prove the projections agree with today's extraction on malformed, missing, null, fractional and out-of-range values before switching. A bad row must neither crash the stream nor produce usable supply.

### 3. Derive admission and publish typed bindings

- [x] In DDIR, derive revisions from raw changes, including withdrawals, and derive checks from reads and capacity dependencies. Validate whole pages, pair results by position against the pinned membership and derive negative final reads. Keep all rows of a ticket together. Never eliminate an invalid page member by filtering it out.
- [x] Replace `Proposal.body` and `Decision.body` with typed fields and choice rows. Preserve review metadata for public history after active choices expire. Publish explicit direct, pending and resolved states. A shortage bypasses review. Remove the serialization in `finalize`, the immediate parse in `decision` and the status inference in [bridge.publish](../../src/mz_workflows/runtime/bridge.py).
- [x] Publish typed balance and binding columns through append-only mirror relations. Preserve tombstones, maintenance and the existing JSON projections for SQL consumers. Test the trading desk's feedback through `final_bindings` and `pending_decisions`, including a one-cut vote while every worker is busy.

### 4. Share read and receipt rules

- [x] Derive a keyed read result for present, duplicate, unfinished and stale keys in [graph.ddp](../../src/mz_workflows/runtime/ddp/program/graph.ddp). Retain a source-wide readiness lookup for keys with no row. Use the same facts to validate saved reads. An absent key on a loading source is blocked.
- [x] Derive indexed receipt visibility in [receipts.ddp](../../src/mz_workflows/runtime/ddp/program/receipts.ddp) for owner-scoped holds and refusals, shared permanent results and shared commit refusals. Match the exact target and lifecycle. Use these relations for both pinned fetches and proof invalidation. Remove the candidate scan and ownership predicate in [providers.answers](../../src/mz_workflows/runtime/providers.py).
- [x] Test every visibility case with both a fetch and a saved dependency. Include a failed replacement alongside its surviving hold, successful null, identical success and refusal text, equal refresh, expiry at equality and a different operation returning identical bytes.

### 5. Authorize and settle from the assigned offer

- [x] Retain the complete offer and its reserved costs under `AssignmentId` until completion. The relay requests a delivery check by ID at the first fresh closed cut covering its fence. DDIR compares the assigned offer with current authority and emits one send or skip. Compare against the offer before excluding busy resources. The assignment itself would otherwise disqualify every send. Preserve the assigned spending bound. Remove Python's offer comparison and limit scan.
- [x] Relay only the external operation ID, assignment ID, result or refusal, and optional usage. Use a typed count or failure for samples. DDIR derives the record, holding start, expiry, charge, reconciliation and delivery history from the assignment and settlement timestamp. Reject invalid usage and stale or duplicate replies before they can free a slot or change state.
- [x] Unify local and external history as typed output changes. A skip releases the reservation without a charge or history. A send settles against the original assignment even after withdrawal. Test withdrawal on both sides of authorization, delayed duplicates, unknown versus zero usage, promotion after replacement and overlapping purchases and samples.

For example, a hold assigned at 100 can lose authority at 104. A delivery check fenced at 105 and closed at 120 must skip it. If the check instead authorized the send before withdrawal, the reply at 120 must still settle, and DDIR may need to issue an undo. The relay handles the same message types in both cases.

### 6. Complete promotions inside DDIR

- [x] For an external hold, preserve the second authorization point. After a fresh fence, DDIR can copy the exact receipt and original operation ID without a provider call or a Python settlement. Preserve the distinct history of the transfer. Local allocation promotions already settle in DDIR.
- [x] First preserve current slot ordering and the later settlement cut using relay progress acknowledgments. Then evaluate freeing promotions from worker slots as a separate scheduling change. Specify resource exclusion, fairness and cancellation before changing who competes for a slot. The [freeze experiments](2026-12-14-freezes.md) show why making the copy irrevocable at assignment changes behavior.

Promotions keep their slot through the progress acknowledgement. Removing it would let a queued transfer overtake an older evaluation, and would require independent resource exclusion until the acknowledgement. Preserve the existing queue and cancellation cut unless a scheduling change is modeled separately.

### 7. Finish the application boundary

- [x] Keep arbitrary key, budget partition, cost and allocation callbacks in trusted application code. Bind their outputs to the exact registered function, build, owner and payload or driver pin. Let DDIR aggregate demand, enforce limits, check credit backing and derive releases. Ordinary worker traces must never grant themselves credits, keys, prices or authority. Establish a trusted application execution path before removing today's independent recomputation. A manifest digest alone cannot establish that trust.
- [x] Translate the fixed SDK span, boundary and saga acquisition formats at the protocol edge. Keep user state, targets and receipts opaque. Derive proof edges, earliest consumed positions and seal requests from verified ordered references. Preserve saga ownership and reverse-order checks.
- [x] Separately test composing structural ranges in DDIR with only transition bodies running in application code. Preserve nested scope, early stop, suspension, batch limits and equal-answer repair. The SDK currently does this composition, so it need not block removal of runtime policy.

## Implementation boundary

[Deployment](../../src/mz_workflows/runtime/deployment.py) installs the SQL schema and prepares persistent DDIR inputs from the matching manifest. The [bridge](../../src/mz_workflows/runtime/bridge.py) attaches them once to the first closed snapshot, including an empty one. The [pump](../../src/mz_workflows/runtime/engine.py) takes closed cuts and worker events without access to the application registry.

[Input encoding](../../src/mz_workflows/runtime/inputs.py) preserves signed source changes and persistent worker slots. Authorizations, workflow proofs, final proposals and provider settlements last one epoch. Each completed assignment releases its original slot, including skipped deliveries. The [Materialize adapter](../../src/mz_workflows/runtime/inputs.sql) projects fields alongside signed rows. A fresh scratch schema is required because the subscription and mirror columns changed. Public views and worker protobuf stay compatible.

- [Pinned evidence](../../src/mz_workflows/runtime/evidence.py) checks grants, exact handles, canonical encodings, range traces and saga reversal order. The trusted process invokes registered callbacks against the pinned driver or payload and rejects invalid quantities and overflow. It reuses action bindings only for the same function and exact declaration in one invocation. DDIR aggregates the terms and owns credit backing. An unbacked transfer emits a policy error before the pump can dispatch or publish that cut. Accepting arbitrary worker quotes would let a worker grant itself spending authority.
- [Page validation](../../src/mz_workflows/runtime/evidence.py) checks result arity and compares the original driver identities with the typed SDK arguments to catch a decoder that changes their order. Only DDIR checks page eligibility, including the size limit and distinct nonempty keys.
- [Composition](../../src/mz_workflows/runtime/ddp/program/nodes.ddp) follows the final verified child recursively. A [replay](../../tests/ddir/test_program.py) supplies only leaf results and links for a nested stop and a suspended right child. Canonical span bytes identify lookups. The SDK traverses changed ranges to discover children and the ledger verifies the trace. Scheduling individual transitions without that traversal remains separate work.
- A [delivery command](../../src/mz_workflows/runtime/ddp/program/delivery.ddp) is a keyed pulse at the authorization cut. An empty lookup requires only a fenced completion. DDIR distinguishes a skip from a transfer, computes receipt and stock lifetimes and emits a common history for local and external operations.

### Replay against the starting revision

One slot runs `claim:Z` at 1 and a hold at 2. The driver survives or is withdrawn at authorization time 3. Completion is at 4. The target is a JSON string of 256 ASCII letters, the resource is 64 ASCII bytes and the operation ID is 32 ASCII bytes. Both versions produced the same assignment and live deltas through 4.

| Closed schedule | Delivery lookups before → after | Input bytes before → after |
| --- | --- | --- |
| Successful hold | 3 → 1 | 5,951 → 3,741 |
| Withdrawal before authorization | 3 → 1 | 3,285 → 3,666 |

The count includes newline-terminated `feed` commands, startup registrations and pulse retractions. It excludes seals, tails and responses. The authorization pulse adds input on cancellation. A definitive reply no longer echoes the assigned payload. This measures one trace and makes no latency claim.

## How to verify progress

Start with [program contracts](../../tests/ddir/test_program.py), [source time](../../tests/ddir/test_timeline.py) and [assignment](../../tests/ddir/test_assignment.py). Extend field order, tag and planner round-trip checks with every new representation. Replay the same schedules before and after each move. Compare timestamped outputs, including explicit skips and history, with a fixed supply of external IDs. Record peeks, bytes fed back and worker assignments per scenario to detect a shift in cost.

Build the vendored server with `scripts/build_ddir.sh` and make `ddir-plan` available alongside it for planner checks. Run the affected DDIR tests and examples against Materialize with `MZ_REQUIRED=1`. Check that a single frontier jump can still close several output times, a local receipt at t + 1 sees simultaneous source edits, all assignments retain their own pins, and each time's mirror changes and history commit together. Keep the [timing and admission invariants](../../formal/MODEL.md) in the test oracle.

For semantic changes update the model, TLA+ and Lean together and run both formal check scripts. If the worker wire changes, update the protocol, bindings, frames and vectors together. Update the README comparison when observable behavior changes.

**Done** means the pump can forward closed inputs, dispatch typed commands, correlate replies and publish complete timestamped changes without reading application JSON or branching on business outcomes. Every remaining Python decision should be identifiable as transport validation, a trusted application computation or a documented gap against this goal.
