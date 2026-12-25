# Make workflow state explicit in DDIR

**Proposed for `ddir-runtime`.** Fix the lost zero in `mw.waiting_requests` first. Then carry presence, alternatives and named records between the runtime and DDIR. Start with a small end-to-end change to provider usage before migrating the larger rules.

This continues the [runtime boundary design](2026-12-17-ddir-runtime-boundary.md), [worker fact stream](2026-12-17-ddir-fact-stream.md) and [shared ledger](2026-12-22-ledger-implementation.md). The implementation lives in [the runtime package](../../packages/runtime/src/mz_workflows_runtime/) and its [DDP program](../../packages/runtime/src/mz_workflows_runtime/ddp/).

## Scope and decisions

**The codec is private to `packages/runtime/`.** An SDK author in any language must be able to implement a worker from the [portable contracts](../contracts.md), [Protobuf schemas](../../proto/mz_workflows_contracts/) and [worker protocol](../protocol.md) alone. Keep the SDK, public API, application artifacts, fingerprints, protocol version, generated bindings and worker messages unchanged throughout this plan.

```text
Worker in any language
    ↕  WebSocket frames, Protobuf presence and oneofs, contract-defined JSON
Runtime relay and provider adapter
    ↕  Private DDIR terms and CORGIAR2 frames
Vendored DDIR server
```

Translate at the runtime adapters in both directions. Python class names, object representations, tuple layouts, exception types and serialization conventions must never determine worker-visible values, identifiers or control flow. Keep DDIR variant ordinals, record layouts and diagnostic details internal too. Workers should never need the Python SDK, runtime code or DDIR definitions to interpret a frame. If a new distinction genuinely needs to cross the worker boundary, propose it separately as a language-neutral contract change.

Alpha flexibility applies to DDIR inputs, outputs, SQL projections and internal test fixtures. Delete superseded encodings and their readers together. Install changed SQL schemas in a fresh database using the existing application artifact. No dual readers, migrations of old state or compatibility flags.

Preserve the workflow semantics. The same inputs at the same cuts must select the same work, authorize the same operations, charge the same balances and expose the same evidence. The deliberate observable changes are the zero fix and more precise diagnostics. Document any additional behavior change separately.

| Domain question | Representation | Example |
| --- | --- | --- |
| Can a value be absent independently? | Built-in `Option(T)` | `None` means the provider gave no usage figure. `Some(0)` releases the entire estimate. |
| Which mutually exclusive case occurred? | Enum carrying just that case's evidence | A read is present, missing or blocked. An unresolved operation differs from a refused one. |
| Which values belong together? | Struct, with the option around the whole record when appropriate | A previous hold has a target, receipt, operation and start time together. |
| Is this a relation with no matching row? | Keep the relational representation | A missing price blocks admission. A zero sum can disappear through consolidation. |

Keep short-lived join pairs, ordinary predicates and unit-valued sets simple. Keep the driver's position `-1` because it sorts before explicit reads. Keep canonical JSON bytes, including `null` and `""`, distinct from absence. Empty refusal text is valid. Preserve the existing `ReadResult`, `NodeResult`, `CountResult`, `Audience`, `Outcome` and `Expectation` distinctions.

## Implementation order

Each numbered step is independently testable. Steps 0 and 1 establish the regression tests and transport. Steps 2–5 can then land by domain. Finish the shared ledger conversion in step 6 before removing the last text keys in step 7.

### 0. Fix the observable bug and record the baseline

- [ ] Reproduce the read-only counter wait in [test_ledger.py](../../tests/ddir/test_ledger.py#L1185) through the installed SQL view in [test_admission.py](../../tests/ddir/test_admission.py). Assert that a balance check taking zero units reports `needs = 0`, a positive take reports its amount, and waiting for a worker or a field reports SQL `NULL`.
- [ ] In [bridge.sql](../../packages/runtime/src/mz_workflows_runtime/bridge.sql#L187), replace unconditional `nullif(needs, 0)` with a projection conditioned on the balance reason. Once step 6 carries typed reasons into the mirror, remove the temporary projection and read the nullable quantity directly.
- [ ] Record representative per-cut outputs for the cases below. Compare decoded business values, assignment order, operation relationships, signed changes and times across revisions. Record server memory, plan size and elapsed time for the same mixed workload and pin-retention run. Keep the seed, worker count and build profile fixed.

### 1. Carry native sums between the runtime and DDIR

The [DDIR language](../../vendor/differential-dataflow/interactive/LANGUAGE.md#L349) already supports options and enums. The [server](../../vendor/differential-dataflow/interactive/server/README.md#L201) accepts injected terms. The workflow [codec](../../packages/runtime/src/mz_workflows_runtime/codec.py) only writes integers, strings, lists and tuples, and its binary reader rejects sum descriptors.

- [ ] Add a tagged term, a sum shape and validation of the selected payload to the codec. Support nested options, tuples and lists of typed policy terms. Keep text decoding specific to byte lists. Preserve the difference between a missing lookup row and a returned row whose payload is `None`, including in [point lookups](../../packages/runtime/src/mz_workflows_runtime/server.py#L134).
- [ ] Exercise the vendored server with feed, peek, tail, retraction and an imported arrangement. Check mixed variant order, empty lanes, repeated tags, nested values, zero, empty text and malformed frames. Verify that a typed absent value can be constructed on a branch with no present rows. DDIR needs a shape for the `Some` lane. Bare `() inject None` is insufficient.
- [ ] Migrate one complete path through [providers.py](../../packages/runtime/src/mz_workflows_runtime/providers.py), inputs, delivery, dispatch and the ledger. Map an absent Protobuf `Outcome.usage` to DDIR `None` and an explicitly reported zero to `Some(0)`. Keep the optional usage bound on the DDIR-to-runtime command. The runtime rejects negative reports and reports above a present bound. Verify no report, explicit zero, exact bound and overrun independently. Review settlements carry no usage.
- [ ] Put shared declarations in files loaded by [programs.py](../../packages/runtime/src/mz_workflows_runtime/programs.py), the standalone wait query and any isolated function harness that needs them. Pin the mapping between Python variants and DDIR lanes in round-trip tests. Remove hand-maintained ordinal conversions from business rules.

### 2. Type invocation facts and validation

- [ ] In [stream.py](../../packages/runtime/src/mz_workflows_runtime/stream.py#L297), intake and validation, preserve the worker's terminal choice in `CallEnd`. Give returned values, final proposals, suspension, timer, work limit, freeze and pause distinct variants. Retain the existing checks that a blocked child was last, a freeze has a child, a pause saw an unknown outcome and a pending group disclosed nothing. Validate facts before deriving a saved node.
- [ ] Replace `UseSite.status` with `UseResult`. Distinguish pending, acquired success with its operation and receipt, another owner's success, refusal and uncertainty. Decode observation evidence separately. Only acquired successes may authorize compensation. Reuse the existing `Acquisition` structure once the declaration supplies the target.
- [ ] Name `ClosingInvocation` and the staged fact record so ticket, count, handle, ordinal and site position remain identifiable. Separate a saved root question from a helper with encoded arguments and from a dispatched evaluation carrying the driver. Use an explicit root handle. Carry `Option(Millis)` for a saved deadline. Derive graph and guard evidence from the same typed read.
- [ ] Preserve a `ValidationError` per reason and site where available in [validation.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp#L136). Project distinct invalid tickets for exclusion. Report useful reasons through the pump without publishing application payloads. Multiple failures must still release the slot once.

### 3. Type provider settlements, receipt evidence and waits

- [ ] Decode provider results once into `Outcome`. Replace the truthiness test on `success` with explicit accounting for success, refusal and unknown. An unknown provisionally charges the call, prevents resend and allows a later correction at the original settlement time.
- [ ] Give the shared [settlement row](../../packages/runtime/src/mz_workflows_runtime/ddp/program/delivery.ddp#L123) named fields for history operation, resource, offer, outcome and receipt operation. A promotion logs its own ID and retains the acquiring operation. Model `Offer` context as create, existing hold, sample or inquiry. Group previous hold data in `PreviousHold`. A lookup needs the disputed operation and its own timing even when there was no prior hold. Give undo a targetless variant.
- [ ] Replace the [`:unknown` suffix](../../packages/runtime/src/mz_workflows_runtime/ddp/program/doubts.ddp#L87) with definitive or in-doubt operation evidence on both the saved and current sides of the comparison. Keep the real operation ID. Name manual and lookup findings and give manual findings explicit precedence. Verify that settlement wakes a waiter exactly once even when the ID is unchanged.
- [ ] Share `ReceiptKey`, `Audience` and the typed answer between [receipts.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/receipts.ddp) and [waits.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/waits.ddp). Use `Option(Owner)` for the grantee. Return ready answers by position, missing positions or ambiguity as variants. Delete dummy answers, the error position and the empty shared owner. Keep singleton and grouped lookup semantics identical at the same pin.
- [ ] Separate observation lifetime from promotion delay. Use optional times for each and for receipt expiry. Immediate adoption is a present zero delay. Preserve the initial hold time on replacement. Give the scheduler a typed payload for service and evaluation while keeping job identity independent of changing arguments.

### 4. Type decisions and review evidence

- [ ] In [admission.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp), use `Option(Review)` including its optional timeout. Derive pending status from the review. Group the optional shortage answer and its optional deadline so a deadline always has a fallback. Denied entries carry no review.
- [ ] Introduce `Resolution` with selected label, result and evidence. Distinguish a vote with its JSON body from expiry without a vote. Derive nullable SQL proof from the variant. Preserve the original admission time, the resolution time and the rule that timeout wins a simultaneous vote. Exercise a real vote selecting the label `expired`.

### 5. Name shared records and stock state

- [ ] Use `RequestKey` for resource, owner, kind and target wherever quotes and refusals match offers. Use `QueueEntry` for arrival, deferral and optional reservation delay in bids, allocations and calls. A missing reservation delay never reserves. Zero reserves immediately. Preserve place across retries and target changes.
- [ ] Replace the five-field [unsettled stock tuple](../../packages/runtime/src/mz_workflows_runtime/ddp/program/samples.ddp#L60) with `PendingDebit` containing units, settlement time and a named sampler with arguments and TTL. Carry `CountResult` from the provider adapter. A failed sample clears no debit. A reliable zero can clear one. Preserve overlap checks against the original read pin.
- [ ] Name `PostingKey`, `TimedPosting` and `PoolBinding`. Keep duration and absolute expiry separate. Use optional expiry until a posting splits into permanent and timed collections. Only a concrete expiry reaches `delay`.

### 6. Convert the ledger as one shared contract

- [ ] Replace numeric move causes in [decide.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/functions/decide.ddp#L63) with `Granted | Reserved | Refused int`. Only refusal carries a condition. Introduce `BalanceSide` and `OnFailure`. Keep account and request identities generic in the reusable function. Change producers, consumers and the isolated ledger harness together.
- [ ] Replace the scan's padded read and move rows with separate variants. Keep the explicit ordering key so a request reads before its own move. Verify both high and low balances, tentative holds, overtaking, refusals and penalties against the independent [serial model](../../tests/ddir/functions/serial.py).
- [ ] Replace `Rule.part` with condition, size and posting variants in [rules.py](../../packages/runtime/src/mz_workflows_runtime/rules.py) and [rules.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/functions/rules.ddp). Preserve fixed increases, fixed reductions and live pricing through aggregation. Separate grant, hold, conditional refusal, provider completion and review label events. Keep arbitrary labels as data. Update allocation resizing, decision penalties, call settlement, reasons and waiting together.
- [ ] Give `WaitReason` variants their own fields. Balance carries an account and a quantity, field and missing carry a name, worker and impossible need no payload. Use optional place and action identity. Publish SQL nulls only for inapplicable fields. Re-run step 0 through the new representation.

### 7. Retire packed identities

- [ ] Replace `release:pool/key`, `view.field/key`, sampled keys, the unit fact and `@usage` with typed account, fact and rate variants. Reuse `Partition`. Distinguish ordinary and undo balances. Keep resource digests and application identifiers opaque.
- [ ] Change deployment inputs, joins, allocation reconciliation and the mirror together. Remove prefix construction and SQL string parsing from [bridge.sql](../../packages/runtime/src/mz_workflows_runtime/bridge.sql#L144). Format names only for display. Check keys containing separators, equal display names across domains, and independent undo capacity.

## Verification and completion

DDIR [erases struct field names](../../vendor/differential-dataflow/interactive/LANGUAGE.md#L71). Use named construction and destructuring at joins. Preserve field order wherever it affects sorting. Test equal-time job and party priority, competing offers under `min`, read-before-move order and manual settlement precedence. Make business priority an explicit sort key if changing a payload can change the winner.

| Change | Required evidence in `tests/ddir/` |
| --- | --- |
| Transport and intake | New codec round trips, `test_program.py`, `test_stream.py`, `functions/test_validation.py`, `test_graph.py` |
| Dispatch and receipts | `test_assignment.py`, `test_pinned.py`, `test_waits.py`, `test_providers.py`, `test_doubts.py`, `test_unknown.py` |
| Decisions, accounting and mirror | `test_admission.py`, `test_calls.py`, `test_ledger.py`, `functions/test_ledger.py`, `test_mixed.py`, `test_install.py` |

Update [direct.ddp](../../tests/ddir/direct.ddp), isolated function programs and [retention inputs](../../scripts/ddir_retention.py) alongside each changed shape. The direct program bypasses intake, validation and dispatch, so also exercise the installed program. Keep expected results independent of the production encoder. Run Materialize tests against scratch databases, one file at a time.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
for suite in tests/ddir/functions/test_*.py tests/ddir/test_*.py; do
    MZ_REQUIRED=1 uv run --locked --all-extras pytest -q "$suite" || exit 1
done
uv run --locked --all-extras pytest -q tests/protocol
uv run --locked python -m scripts.ddir_retention
```

- [ ] Run the [contract tests](../../tests/protocol/test_contract.py) against the unchanged [binary frames](../../tests/protocol/frames.txt) and [identity vectors](../../tests/protocol/vectors.json). A fixture difference blocks the change. Trace it back to the runtime adapter and fix the mapping.
- [ ] Exercise the installed runtime with a minimal WebSocket worker using only generated Protobuf bindings and contract-defined payloads. The worker must run without importing the SDK, runtime or DDIR codec. Check the handshake with an existing artifact fingerprint, missing versus blocked versus JSON `null` reads, explicit zero versus omitted usage, and an empty refusal. Compare decoded fields, presence and selected oneofs. Reorder a private DDIR enum in a test and update its private mapping to verify that worker-visible behavior and identifiers stay identical.
- [ ] Update DDP walkthroughs, row examples and public SQL documentation. For semantic changes update the [formal model](../../formal/MODEL.md), TLC and Lean, run both formal check scripts and inspect mutation verdicts.
- [ ] Compare the final run to the baseline. Investigate changed winners, missing or duplicated deltas, retained state after pin release and material cost regressions. Record results and any remaining intentional encodings. A step closes when its behavior tests pass and the old representation has no remaining consumers.
