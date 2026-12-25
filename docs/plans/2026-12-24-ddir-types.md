# Make workflow state explicit in DDIR

**Implemented for `ddir-runtime`.** Steps 0 to 7 are complete. The approved plan below stays as the record of intent, and the [closeout](#closeout) has the results and the intentional exceptions.

Fix the lost zero in `mw.waiting_requests` first. Then carry presence, alternatives and named records between the runtime and DDIR. Start with a small end-to-end change to provider usage before migrating the larger rules.

**The plan was reviewed against [`origin/ddir-runtime` at `74c2bb54`](https://github.com/sjwiesman/mz-agents/commit/74c2bb542f8eb7fdce05b61857aaa22d7675e1d0).** At that revision Java distinguishes observations from computations, exposes outcomes on sealed effects and models [agent runs](../../sdk-java/api/com/materialize/workflows/AgentRun.java) as `Answered` or `Stopped`. It also [decodes typed tool results](../../sdk-java/api/com/materialize/workflows/ModelRequest.java) from existing JSON. These binding changes require no new DDIR variants or protocol fields. The migration order stands. Step 0 separates runtime tests from both SDK cores.

This continues the [runtime boundary design](2026-12-17-ddir-runtime-boundary.md), [worker fact stream](2026-12-17-ddir-fact-stream.md) and [shared ledger](2026-12-22-ledger-implementation.md). The implementation lives in [the runtime package](../../packages/runtime/src/mz_workflows_runtime/) and its [DDP program](../../packages/runtime/src/mz_workflows_runtime/ddp/).

## Scope and decisions

**The DDIR codec is private to `packages/runtime/`.** A worker can implement the [portable contracts](../contracts.md), [Protobuf schemas](../../proto/mz_workflows_contracts/) and [worker protocol](../protocol.md) directly. The Python and Java SDKs and the JavaScript/Wasm sample use the [shared Rust core](../sdk-core.md). Its [host messages](../../sdk-core/proto/host.proto) stay inside the worker. The [Python reference core](../../packages/core/) is a test dependency.

```text
SDK host ↔ Rust core (local)     or     Independent worker
    ↕  Protocol v5 over WebSocket, Protobuf presence and oneofs, canonical JSON
Runtime relay and provider adapter
    ↕  Private DDIR terms and CORGIAR2 frames
Vendored DDIR server
```

Translate at the runtime adapters in both directions. Python class names, object representations, tuple layouts, exception types and serialization conventions must never determine worker-visible values, identifiers or control flow. Keep DDIR variant ordinals, record layouts and diagnostic details internal too. Workers should never need the Python SDK, runtime code or DDIR definitions to interpret a frame. If a new distinction genuinely needs to cross the worker boundary, propose it separately as a language-neutral contract change.

**A replacement runtime must be able to run the same artifact and workers.** Specify what to validate, which work wins and what to publish in terms of input messages, database cuts and observable results. The runtime loads the artifact, validates evidence independently and delegates selection and accounting to DDIR. Keep both SDK cores, host bindings and application callbacks out of that path. A replacement using DDIR also needs the private term layouts. A different engine can satisfy the same behavior without those layouts.

| Boundary | What this plan preserves | How to check it |
| --- | --- | --- |
| SDK and application | Public APIs, host ABI, generated declarations, artifact bytes and fingerprint | Keep [generated declarations](../../tests/conformance/generated.json), [provider cases](../../tests/core/provider.json) and SDK behavior vectors unchanged. Compare artifacts across hosts. |
| Worker and runtime | Protocol version, schemas, bindings, frames, presence, selected alternatives, canonical values and identities | Keep [contract fixtures](../../tests/contracts/), [frames](../../tests/protocol/frames.txt), [vectors](../../tests/protocol/vectors.json) and [traces](../../tests/protocol/traces.json) unchanged. A mismatch blocks the phase. |
| Runtime and DDIR | Decisions, evidence, ordering and accounting at each cut | Update [registration](../../tests/conformance/registration.json) and [policy](../../tests/conformance/policies.json) expectations as private rows change. Check the physical encoding separately against the vendored server. |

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

- [x] Reproduce the read-only counter wait in [test_ledger.py](../../tests/ddir/test_ledger.py) through the installed SQL view in [test_admission.py](../../tests/ddir/test_admission.py). Assert that a balance check taking zero units reports `needs = 0`, a positive take reports its amount, and waiting for a worker or a field reports SQL `NULL`.
- [x] In [bridge.sql](../../packages/runtime/src/mz_workflows_runtime/bridge.sql), replace unconditional `nullif(needs, 0)` with a projection conditioned on the balance reason. Once step 6 carries typed reasons into the mirror, remove the temporary projection and read the nullable quantity directly.
- [x] Record representative per-cut outputs for the cases below. Compare decoded business values, assignment order, operation relationships, signed changes and times across revisions. Record server memory, plan size and elapsed time for the same mixed workload and pin-retention run. Keep the seed, worker count and build profile fixed.

**Before changing any row shapes**, make the baseline usable by another runtime implementation.

- [x] Split [runtime replay](../../tests/conformance/test_runtime.py) from [the shared helper](../../tests/conformance/replay.py). At the baseline that helper imported `mz_workflows_core` at collection time. In [check_vectors.sh](../../scripts/check_vectors.sh), run runtime cases and [artifact tests](../../tests/runtime/test_artifact.py) with only the runtime, its dependencies and pytest. Keep [SDK registration](../../tests/conformance/test_registration.py) in its own environment.
- [x] Specify the two runtime fixture formats in [conformance.md](../conformance.md). Use explicit field names and tagged alternatives. For example, distinguish `{"reserve_ms":null}` from `{"reserve_ms":0}`. Map results explicitly instead of deriving tags from class names, calling `_asdict()` or dropping every `None`. Hand-author expected values independently of the encoder. Retire padded rows, part numbers and packed keys from these expectations as each domain moves. Keep typed row checks in the adapter tests.
- [x] Compare installation updates as a multiset including multiplicity, time and diff. Validate the nonce format before substituting a placeholder for that field alone. For policies, specify the order of conditions and aggregated terms. Cover canonical JSON distinctions such as `1`, `1.0`, `true`, `-0.0` and exponents, Unicode keys and signed 64-bit boundaries where allowed. Check the contract's expected bytes or rejection in each case.

### 1. Carry native sums between the runtime and DDIR

The [DDIR language](../../vendor/differential-dataflow/interactive/LANGUAGE.md) supported options and enums from the start. The [server](../../vendor/differential-dataflow/interactive/server/README.md) accepted injected terms. The workflow [codec](../../packages/runtime/src/mz_workflows_runtime/codec.py) only wrote integers, strings, lists and tuples at the baseline, and its binary reader rejected sum descriptors.

- [x] Add a tagged term, a sum shape and validation of the selected payload to the codec. Support nested options, tuples and lists of typed policy terms. Keep text decoding specific to byte lists. Preserve the difference between a missing lookup row and a returned row whose payload is `None`, including in [point lookups](../../packages/runtime/src/mz_workflows_runtime/server.py).
- [x] Exercise the vendored server with feed, peek, tail, retraction and an imported arrangement. Check mixed variant order, empty lanes, repeated tags, nested values, zero, empty text and malformed frames. Verify that a typed absent value can be constructed on a branch with no present rows. DDIR needs a shape for the `Some` lane. Bare `() inject None` is insufficient.
- [x] Migrate one complete path through [providers.py](../../packages/runtime/src/mz_workflows_runtime/providers.py), inputs, delivery, dispatch and the ledger. Map an absent Protobuf `Outcome.usage` to DDIR `None` and an explicitly reported zero to `Some(0)`. Keep the optional usage bound on the DDIR-to-runtime command. The runtime rejects negative reports and reports above a present bound. Verify no report, explicit zero, exact bound and overrun independently. Review settlements carry no usage.
- [x] Put shared declarations in files loaded by [programs.py](../../packages/runtime/src/mz_workflows_runtime/programs.py), the standalone wait query and any isolated function harness that needs them. Document each variant's lane, payload shape and field order alongside the declarations. Pair example input terms with independently checked binary replies in private codec tests. Keep ordinal conversions in one adapter.

### 2. Type invocation facts and validation

- [x] Write the adapter mapping against [runtime.proto](../../proto/mz_workflows_contracts/protocol/runtime.proto). Cover each `End.outcome` and `Answer.terminal` case, unset oneofs, `Answer.acquired`, `Values.payload` and `blocked`, and optional `Final` fields. Test which combinations the runtime rejects. Keep SDK exceptions, tool result classes and agent stop reasons out of the mapping.
- [x] In [stream.py](../../packages/runtime/src/mz_workflows_runtime/stream.py), intake and validation, preserve the worker's terminal choice in `CallEnd`. Give returned values, final proposals, suspension, timer, work limit, freeze and pause distinct variants. Retain the existing checks that a blocked child was last, a freeze has a child, a pause saw an unknown outcome and a pending group disclosed nothing. Validate facts before deriving a saved node.
- [x] Replace `UseSite.status` with `UseResult`. Distinguish pending, acquired success with its operation and receipt, another owner's success, refusal and uncertainty. Decode observation evidence separately. Only acquired successes may authorize compensation. Reuse the existing `Acquisition` structure once the declaration supplies the target.
- [x] Name `ClosingInvocation` and the staged fact record so ticket, count, handle, ordinal and site position remain identifiable. Separate a saved root question from a helper with encoded arguments and from a dispatched evaluation carrying the driver. Use an explicit root handle. Carry `Option(Millis)` for a saved deadline. Derive graph and guard evidence from the same typed read.
- [x] Preserve a `ValidationError` per reason and site where available in [validation.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp). Project distinct invalid tickets for exclusion. Report useful reasons through the pump without publishing application payloads. Multiple failures must still release the slot once.

### 3. Type provider settlements, receipt evidence and waits

- [x] Decode `Outcome.status` once. Preserve today's stop behavior for a retryable action and for an unknown or retryable observation. Reject an unset status. For admitted settlements, replace the truthiness test on `success` with explicit accounting for success, refusal and unknown. An unknown action provisionally charges the call, prevents resend and allows a later correction at the original settlement time. Check presence of `Act.target`, `previous` and `receipt` on dispatch and inquiry.
- [x] Give the shared [settlement row](../../packages/runtime/src/mz_workflows_runtime/ddp/program/delivery.ddp) named fields for history operation, resource, offer, outcome and receipt operation. A promotion logs its own ID and retains the acquiring operation. Model `Offer` context as create, existing hold, sample or inquiry. Group previous hold data in `PreviousHold`. A lookup needs the disputed operation and its own timing even when there was no prior hold. Give undo a targetless variant.
- [x] Replace the [`:unknown` suffix](../../packages/runtime/src/mz_workflows_runtime/ddp/program/doubts.ddp) with definitive or in-doubt operation evidence on both the saved and current sides of the comparison. Keep the real operation ID. Name manual and lookup findings and give manual findings explicit precedence. Verify that settlement wakes a waiter exactly once even when the ID is unchanged.
- [x] Update the explanation of in-doubt evidence in [protocol.md](../protocol.md). Keep `Frame.inquire` and its original operation ID unchanged. Check an empty refusal, an unknown answer and a later settlement across a worker handoff.
- [x] Share `ReceiptKey`, `Audience` and the typed answer between [receipts.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/receipts.ddp) and [waits.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/waits.ddp). Use `Option(Owner)` for the grantee. Return ready answers by position, missing positions or ambiguity as variants. Delete dummy answers, the error position and the empty shared owner. Keep singleton and grouped lookup semantics identical at the same pin.
- [x] Separate observation lifetime from promotion delay. Use optional times for each and for receipt expiry. Immediate adoption is a present zero delay inside DDIR. Keep rejecting nonpositive worker-supplied `promote_after_ms`. Preserve the initial hold time on replacement. Give the scheduler a typed payload for service and evaluation while keeping job identity independent of changing arguments.

### 4. Type decisions and review evidence

- [x] In [admission.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp), use `Option(Review)` including its optional timeout. Derive pending status from the review. Group the optional shortage answer and its optional deadline so a deadline always has a fallback. Denied entries carry no review.
- [x] Introduce `Resolution` with selected label, result and evidence. Distinguish a vote with its JSON body from expiry without a vote. Derive nullable SQL proof from the variant. Preserve the original admission time, the resolution time and the rule that timeout wins a simultaneous vote. Exercise a real vote selecting the label `expired`.

### 5. Name shared records and stock state

- [x] Use `RequestKey` for resource, owner, kind and target wherever quotes and refusals match offers. Use `QueueEntry` for arrival, deferral and optional reservation delay in bids, allocations and calls. Carry `RuleSettings.reserve_after_ms` presence through `Compiled` and `Policy` instead of substituting `-1`. A missing reservation delay never reserves. Zero reserves immediately. Preserve place across retries and target changes.
- [x] Replace the five-field [unsettled stock tuple](../../packages/runtime/src/mz_workflows_runtime/ddp/program/samples.ddp) with `PendingDebit` containing units, settlement time and a named sampler with arguments and TTL. Carry `CountResult` from the provider adapter. A failed sample clears no debit. A reliable zero can clear one. Preserve overlap checks against the original read pin.
- [x] Name `PostingKey`, `TimedPosting` and `PoolBinding`. Keep duration and absolute expiry separate. Use optional expiry until a posting splits into permanent and timed collections. Only a concrete expiry reaches `delay`.

### 6. Convert the ledger as one shared contract

- [x] Before replacing [the compiler's tuple sorts](../../packages/runtime/src/mz_workflows_runtime/rules.py), specify how sizes receive condition numbers and how terms combine and sort. Give each domain an explicit priority, compare numbers numerically and text by unsigned UTF-8 bytes. Check reordered inputs, duplicate terms, non-ASCII keys and simultaneous failures against the baseline, including the order of refusal reasons.
- [x] Replace numeric move causes in [decide.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/functions/decide.ddp) with `Granted | Reserved | Refused int`. Only refusal carries a condition. Introduce `BalanceSide` and `OnFailure`. Keep account and request identities generic in the reusable function. Change producers, consumers and the isolated ledger harness together.
- [x] Replace the scan's padded read and move rows with separate variants. Keep the explicit ordering key so a request reads before its own move. Verify both high and low balances, tentative holds, overtaking, refusals and penalties against the independent [serial model](../../tests/ddir/functions/serial.py).
- [x] Replace `Rule.part` with condition, size and posting variants in [rules.py](../../packages/runtime/src/mz_workflows_runtime/rules.py) and [rules.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/functions/rules.ddp). Preserve fixed increases, fixed reductions and live pricing through aggregation. Separate grant, hold, conditional refusal, provider completion and review label events. Keep arbitrary labels as data. Update allocation resizing, decision penalties, call settlement, reasons and waiting together.
- [x] Update [allocation validation](../../packages/runtime/src/mz_workflows_runtime/rules.py) and [sample discovery](../../packages/runtime/src/mz_workflows_runtime/evidence.py) together when `term.part == FACT` disappears. Both must identify the same sampled inputs. Keep the check that an allocation takes from every sampled pool key it reads.
- [x] Give `WaitReason` variants their own fields. Balance carries an account and a quantity, field and missing carry a name, worker and impossible need no payload. Use optional place and action identity. Replace [`Waiting._asdict()`](../../packages/runtime/src/mz_workflows_runtime/bridge.py) with an explicit mapping to the SQL mirror schema. Publish SQL nulls only for inapplicable fields. Re-run step 0 through the new representation.

### 7. Retire packed identities

- [x] Replace `release:pool/key`, `view.field/key`, sampled keys, the unit fact and `@usage` with typed account, fact and rate variants. Reuse `Partition`. Distinguish ordinary and undo balances. Keep resource digests and application identifiers opaque.
- [x] Change [deployment inputs](../../packages/runtime/src/mz_workflows_runtime/deployment.py), rule compilation, joins, allocation reconciliation and the mirror together. Switch both sample checks from step 6 to the sampled fact variant and remove `@` prefix parsing. Remove prefix construction and SQL string parsing from [bridge.sql](../../packages/runtime/src/mz_workflows_runtime/bridge.sql). Format names only for display.
- [x] Check keys containing separators, equal display names across domains, independent undo capacity and sample deduplication. Verify the exact [identity inputs](../contracts.md#identity) and digests for `resource` and `observe`, action keys and the artifact fingerprint. No private type tag enters an identifier.

## Verification and completion

DDIR [erases struct field names](../../vendor/differential-dataflow/interactive/LANGUAGE.md). Use named construction and destructuring at joins. Specify business priority with explicit sort keys independent of record layout and variant order. Test equal-time job and party priority, competing offers under `min`, read-before-move order, simultaneous expiry and vote, and manual settlement precedence.

| Change | Required evidence in `tests/ddir/` |
| --- | --- |
| Transport and intake | [test_codec.py](../../tests/ddir/test_codec.py), [test_invocation.py](../../tests/ddir/test_invocation.py), [test_portability.py](../../tests/ddir/test_portability.py), [test_program.py](../../tests/ddir/test_program.py), [test_stream.py](../../tests/ddir/test_stream.py), [functions/test_validation.py](../../tests/ddir/functions/test_validation.py), [test_graph.py](../../tests/ddir/test_graph.py) |
| Dispatch and receipts | [test_commands.py](../../tests/ddir/test_commands.py), [test_assignment.py](../../tests/ddir/test_assignment.py), [test_pinned.py](../../tests/ddir/test_pinned.py), [test_waits.py](../../tests/ddir/test_waits.py), [test_providers.py](../../tests/ddir/test_providers.py), [test_doubts.py](../../tests/ddir/test_doubts.py), [test_unknown.py](../../tests/ddir/test_unknown.py) |
| Decisions, accounting and mirror | [test_rules.py](../../tests/ddir/test_rules.py), [test_identities.py](../../tests/ddir/test_identities.py), [test_admission.py](../../tests/ddir/test_admission.py), [test_calls.py](../../tests/ddir/test_calls.py), [test_ledger.py](../../tests/ddir/test_ledger.py), [functions/test_ledger.py](../../tests/ddir/functions/test_ledger.py), [test_mixed.py](../../tests/ddir/test_mixed.py), [test_install.py](../../tests/ddir/test_install.py) |

Update [direct.ddp](../../tests/ddir/direct.ddp), isolated function programs and [retention inputs](../../scripts/ddir_retention.py) alongside each changed shape. The direct program bypasses intake, validation and dispatch, so also exercise the installed program. Keep expected results independent of the production encoder. Run Materialize tests against scratch databases, one file at a time.

```sh
set -e
eval "$(bash scripts/build_ddir.sh --release)"
export MZ_REQUIRED=1
bash scripts/check_vectors.sh
uv run --locked --all-extras pytest -q tests/test_packages.py tests/runtime tests/protocol
bash scripts/check_standalone.sh
for suite in tests/ddir/functions/test_*.py tests/ddir/test_*.py; do
    uv run --locked --all-extras pytest -q "$suite"
done
uv run --locked python -m scripts.ddir_retention
```

### Can another runtime implement the same behavior?

- [x] After the step 0 split, run the following in [check_vectors.sh](../../scripts/check_vectors.sh). Assert the SDK, reference core and Rust extension are absent. At the baseline only the artifact suite ran this way, because the runtime vector suite needed the reference core.

```sh
uv run --locked --isolated --package mz-workflows-runtime --with pytest \
    pytest -q tests/conformance/test_runtime.py tests/runtime/test_artifact.py
```

- [x] Extend the [existing standalone worker](../../tests/conformance/standalone/check.py). Separate the Python wheel checks, CLI launcher and stderr assertions from scenarios that drive a runtime through its endpoint and inspect SQL. Allow another launcher to supply the endpoint and installed database. Keep handshake mismatch, skipped fact and forged result cases. Check rejection before publication or provider work independently of Python exception text.
- [x] Feed the same artifact and input sequence through the standalone worker. Compare decoded fields, presence, selected oneofs, operation relationships and SQL results for missing, blocked and JSON `null` reads, omitted and zero usage, an empty refusal, unknown followed by settlement and review expiry. Reorder a private enum in a test and adjust only its mapping. Require the same assignments, identities and results. This makes the suite reusable by a future runtime. Interoperability with a second implementation remains unverified until it runs the suite.

### Can different workers share the same runtime?

Use the [embedded worker instructions](../../tests/conformance/embedded/README.md) and [CI build steps](../../.github/workflows/ci.yml) for the native library, extension, Java and Wasm. Run the following checks before merge.

- [x] Run `bash scripts/check_wheels.sh`, `bash scripts/check_sdk_core.sh` and `JAVA_RELEASE=27 bash sdk-java/test.sh`. Compare the shipping artifact byte for byte across Python, Java and the JavaScript/Wasm sample, and the expanded artifact across Python and Java. Keep typed Java tool decoding and exhaustive agent outcomes covered by Java tests.
- [x] Run recorded `check` for `reference python java wasm`, plus `paired` and `providers`. Here `reference` is the async Python SDK with its Rust extension. These prove worker behavior against scripted frames. [Reference-core vectors alone](../conformance.md#what-checks-the-rust-core) do not exercise every Rust path.
- [x] Run live `check` for all four hosts and `mixed` for sync Python/Java, async Python/Java, Java/Wasm and async Python/Wasm. Run `live_plans`, `live_providers` and `agent_workflow` for Python and Java. Check cross-worker lookup, operation uniqueness, balances, compensation and agent proposals. Equal artifacts alone cannot establish callback behavior. For each migrated domain, cover its changed cases against the real runtime, adding standalone scenarios where the host examples lack coverage.

### Close each phase

- [x] Update DDP walkthroughs, row examples and public SQL documentation. For semantic changes update the [formal model](../../formal/MODEL.md), TLC and Lean, run both formal check scripts and inspect mutation verdicts.
- [x] Compare the final run to the baseline. Investigate changed winners, missing or duplicated deltas, retained state after pin release and material cost regressions. Record results and any remaining intentional encodings. A step closes when its behavior tests pass and the old representation has no remaining consumers.

## Closeout

Steps 0 to 7 are implemented. The checks compare `74c2bb54` with `15903aea`. Later edits to comments do not change the plans.

| Check | Result |
| --- | --- |
| DDIR tests, one file at a time with `MZ_REQUIRED=1` | 590 passed |
| Package, contract, core, runtime, protocol and SDK tests | 1003 passed |
| Isolated vectors, standalone worker, shared SDK core and wheels | Passed |
| Java tests | 283 passed |
| Recorded hosts, live hosts and mixed pairs | Passed |
| Shipping artifact across Python, Java and Wasm | Identical bytes |
| Expanded artifact across Python and Java | Identical bytes |
| TLC and Lean | Passed, with 28 holds, 128 mutations and 6 witnesses as expected |

The formal semantics did not change. The standalone checks also pass with an external launch command, but that command starts the same runtime. **No second runtime implementation has run the suite**, so interoperability with one remains unverified.

The new schema needs a fresh database. There is no migration.

### Cost

**The typed program costs more than the baseline in these runs.** They all use the vendored release server with one dataflow thread and `PYTHONHASHSEED=0`.

| Measurement | `74c2bb54` | `15903aea` |
| --- | --- | --- |
| Emitted plan for `engine.program(1)` | 262,069 bytes | 301,923 bytes |
| Mixed workload, total wall time of three seeds | 8.15 s | 9.58 s |
| Mixed workload, final server memory across seeds | 57,808 to 59,360 KiB | 64,336 to 64,720 KiB |
| Retention, 2,000 updates | 48.67 s | 51.05 s |
| Retention, final server memory | 60,144 KiB | 64,848 KiB |

The emitted plan is stable under the round-trip check. The mixed workload is `check_everything(seed, 60)` with seeds 0, 1 and 5, which use 2, 1 and 40 worker slots. Its wall time includes the probes that sample each cut. At all 177 sampled cuts the decisions, grants, used balances, losses and running resources match the baseline.

Separate profiling of the same three seeds gives a total server user CPU of about 6.9 to 7.3 s at the baseline, 7.32 s after step 5, 7.89 s after step 6 and 8.92 s after step 7. The largest increases come with the ledger and identity steps. Their cause is not established, and other workloads may differ.

The retention run releases its old pin at update 1,001, after which that pin is unreadable. In the final run, server memory is 64,784 KiB at that point and 64,848 KiB at both 1,500 and 2,000 updates.

Run these commands at each revision to repeat the workloads. The mixed command omits the sampling probes, which are not in the repository, so its time is not directly comparable with the table.

```sh
eval "$(bash scripts/build_ddir.sh --release)"
(cd vendor/differential-dataflow && cargo build --locked --release --target-dir target -p interactive --bin ddir-plan)
export PYTHONHASHSEED=0
program="$(mktemp)"
uv run --locked python -c 'from mz_workflows_runtime.engine import program; print(program(1), end="")' > "$program"
vendor/differential-dataflow/target/release/ddir-plan --emit-ddp --check-roundtrip "$program" | wc -c
time uv run --locked python -c 'from tests.ddir.test_mixed import check_everything; [check_everything(s, 60) for s in (0, 1, 5)]'
time uv run --locked python -m scripts.ddir_retention
```

### Intentional exceptions

- The driver keeps position `-1`, which sorts it before every explicit read.
- A relation without a matching row still means absence, as with a missing price.
- [Names of accounts, facts and rates](../../packages/runtime/src/mz_workflows_runtime/identities.py) remain for display and deterministic order. The structured parts break ties between equal names. The [payload byte charges](../../packages/runtime/src/mz_workflows_runtime/sizes.py) also measure names, as documented there.
- Local sampling jobs keep `pool/key` as their name for a consistent order. Nothing parses that name or sends it to a worker.
- The keys of balances and wait reasons in the SQL mirror are canonical JSON arrays of their parts.
