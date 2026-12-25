# Embed one Rust workflow core in Python and Java

**Implementation on `ddir-runtime`, December 24, 2026.** The [binding guide](../sdk-core.md), [C host](../../sdk-core/example-c/), [packaged Java consumers](../../sdk-java/consumers/) and [performance results](../sdk-measurements.md) accompany the implementation. The sequence below records the original plan.

| Evidence | Result |
| --- | --- |
| Portability | The linked Wasm module has no imports. The native and Wasm hosts completed 100,000 session lifetimes with cancellation. Linux sanitizer replay checked the C adapter. |
| SDK boundary | The async Python SDK uses PyO3. Java 27 uses FFM. Both submit expansion requests for generated declarations. The runtime and the protocol-only worker run without either SDK. |
| Mixed workers | Both assignment orders and two live slots passed against DDIR. The [scenarios](../../tests/conformance/embedded/) also cover replay, unknowns, proposals and compensation. |
| Distribution | Clean Python wheels and both local Java consumers passed on macOS arm64 and emulated Linux x86-64. Packages have not been published. |
| Remaining checks | The independent Java usability exercise and a Java regression comparison with an earlier release are outstanding. [Host coverage](../sdk-core.md#limits-of-the-hosts) differs. Adapter CPU on echo jobs warrants further profiling. |

The alpha SDK accepts a new fingerprint when normalizing a finite nested loop schema. Of 27 example applications, only freight changed. Its `select_load` settings now inline `ExceptionDetail`. The live freight scenario passed.

**Original proposal.** Start with a working vertical slice in both languages. Prove that a Java worker can finish a job started by a Python worker before porting the rest of the SDK.

The first release should let an application author use the same workflow semantics from Python and Java. Adding a third language should require a native value adapter, callback dispatch, transport, packaging and idiomatic public APIs. It should require no changes to the runtime or to the algorithms in Rust.

**WebAssembly is a hard requirement from the first Rust commit.** Build the same core for native targets and `wasm32-unknown-unknown` on every change. Link a runnable Wasm module, verify it has zero imports, instantiate it with an empty import object and drive the same serialized inputs through the native and Wasm builds. Compare every transfer, token, output frame and error. A successful build of an unused library alone is insufficient. No WASI, JavaScript glue, Python, JVM, native threading or platform services may be required to run the core. Native adapters live in separate crates. Build tools such as the protobuf compiler run on the build host.

**First deliverable.** Start with a price calculation from the [booking scenario](../../tests/conformance/standalone/check.py). Run a read, nested call and repeat with a fixed artifact in phase 1. Add the scripted provider when phase 3 introduces effects. A reader should be able to put the two host loops side by side and see the same transitions. Keep the current Python implementation runnable as an oracle until the replacement passes.

## The boundary

The host owns all I/O. Rust receives a complete binary WebSocket message, decodes the worker protocol and decides what happens next. **Rust requests a callback by returning a command. The host invokes the callback after the native call has returned.** A callback can ask the core to read a row or start a child without reentering an active Rust call.

```text
Materialize + DDIR
        ↕
Runtime                    validates evidence and authorizes effects
        ↕  worker protocol v5
Host transport             WebSocket, flow control, deadlines, cancellation
        ↕  complete binary messages
Rust worker core           protocol, state machines, callback selection
        ↕  commands, context operations, results
Host binding               registry, native types, scheduling, user code
```

Both host boxes belong to the same SDK process. The runtime remains a separate deployment. It continues to install [application artifacts](../contracts.md), validate logical rules, compile them to DDIR terms and check the fact stream. Rust never links the runtime or the private DDIR codec. The [current Python core](../sdk-core.md) and [conformance suite](../conformance.md) provide the initial behavioral reference.

| Concern | Rust owns | Host owns |
| --- | --- | --- |
| Registration | Normalize declarations, expand generated functions, validate grants and schemas, encode artifact and compute its fingerprint | Discover functions and native types, describe them structurally, keep the callback registry, read and write artifact files |
| Transport | Encode hello, validate assignment and reply identity, decode frames, number facts, batch, encode replies and finish | Connect, authenticate, assemble fragments, send and receive bytes in order, enforce queue bounds and close the connection |
| Evaluation | Stack, grants, memoization, budgets, pinned time, waits, suspension, loops, sagas, agents and tool permissions | Run or unwind native functions, preserve suspended continuations, expose context methods |
| Policies and providers | Choose the handler, request policy evaluation, normalize logical rules, classify outcomes, preserve unknowns and usage presence | Execute user policies and handlers, external calls, enforce timeouts, map exceptions to defined categories |
| Values | Canonical JSON, presence, key escaping, exact identities, portable state and error codes | Convert native values to and from the supported structural types, report local diagnostics |

Pure predicates and arithmetic can execute inside Rust. A user-supplied policy always executes in the host. The worker is trusted to compute its intended charges. The runtime can validate their shape and enforce them. A fingerprint identifies declarations, so application owners must change the build ID when behavior changes.

### Declare once and bind per worker

An immutable description contains portable names, structural types, grants, action identity, timeouts and required capabilities. The host keeps any associated class or codec locally. An application collects declarations and a build ID. Exporting it never constructs a service, imports a provider implementation or requires credentials. The same definitions can be used by an artifact exporter, a test and multiple workers with different clients.

Each worker supplies a fresh registry of bindings. Before opening a connection, compare the registry with the requirements derived from the declarations. Reject missing, duplicate or unexpected handlers and mismatched declaration references. Changing a lookup interval changes the artifact. Replacing a carrier client does not. A behavior change still requires a new build ID. Test these invariants in both languages.

## One execution model

Use a synchronous state machine with an immutable, shareable application and one mutable session per worker connection. A session has at most one assigned job at a time, matching the [wire protocol](../protocol.md). It can have many nested calls and outstanding effect handles. Parallelism comes from independent sessions.

The conceptual API is small. The names below are proposals, separate from the existing wire messages.

```text
build(declarations)                -> artifact, fingerprint, binding requirements
open(artifact, options)            -> session, Send(hello)
step(session, input)              -> ordered outputs, next required input
close(session)                    -> release owned resources

input    = Inbound(bytes) | Context(call, operation) | Completed(token, outcome)
         | Unwound(call) | Cancelled(reason)
output   = Send(bytes) | Run(token, kind, name, args) | Resume(call, value)
         | Unwind(call, reason) | Failed(code, detail)
next     = Network | Host(token) | Idle | Closed
```

Treat this as a description of the transitions. Define the precise tagged messages in a separate binding schema. A single step returns any ready frames and at most one transfer of control. A callback token identifies the active job and call. Only its active context can submit operations. A nested callback temporarily owns control until the core returns it to the parent. Reject stale, duplicate and out-of-order completions before producing facts.

For example, a commit first checks the grant, key and any previous request. If rules apply, Rust asks the host to run the policy on a fresh decode of the original payload. Rust consumes the logical rules, stages the declaration and returns a handle. The host never calls a provider from that operation. Only a separately assigned provider job can request the external write.

### A nested call

| Input to Rust | What the host does with the output |
| --- | --- |
| An `Invoke` frame for `support` | Run the registered `support` callback with the pinned row. |
| `support` calls `ctx.call(quote, …)` | Keep the caller suspended, send a lookup batch and wait for a frame. |
| A lookup miss with a reference | Run the `quote` callback. Rust owns the child grant. |
| The child returns a value | Resume the parent with that value. Rust remembers the reference. |
| The parent repeats the call | Resume from memory. Rust stages a repeat fact without a network round trip. |
| The parent returns | Send the remaining batch and then the finish frame in order. |

Distinguish a host awaiting a network reply from a durable suspension. When a receipt is missing, Rust requests an unwind, refuses further context operations and records the end after the host confirms unwinding. The host discards that invocation. A later assignment starts from the top, possibly in another language. No native stack, future, object reference or exception survives the job.

### I/O, failure and ownership rules

- The Rust library has no sockets, file access, environment reads, clock reads, random IDs, background tasks or logging sinks. Use assignment time, explicit inputs and deterministic IDs. Keep telemetry as counters or returned diagnostics. Audit dependencies and test the pure crate in a harness that denies I/O after initialization.
- The host serializes calls to a session, drains ordered sends before accepting the next dependent input and pauses reads under backpressure. Never resubmit a state-changing input to resize a buffer. Preserve the existing one-job rule, frame limits, fact limits and batch behavior.
- On cancellation, mark the job closed before unwinding callbacks. Drop pending work, reject late completions, wait for any active native call to return and release the session once. Losing a connection never authorizes a second attempt at a write.
- Keep `refused`, `unknown`, `retryable`, invalid data and application failure distinct. Preserve the current runtime semantics for retryable and invalid replies. An invalid receipt after a write remains unknown. Missing usage keeps the estimate and explicit zero releases it. Keep native exception names, stack traces and sensitive diagnostics local. Use stable codes and intentional public messages for worker-visible errors.
- Reject a bad assignment, missing reference or impossible reply and close that job. Propagate a host failure through the existing protocol where possible. The current runtime stops on invalid evidence or worker failure. Changing that behavior is a separate runtime decision.

## Implementation and bindings

Create a Cargo workspace under `sdk-core/`, separate from the vendored DDIR workspace. Start with one safe Rust library with modules for contracts, registration, wire handling and execution. Add two thin adapters. Keep all unsafe pointer handling in the C adapter and all Python-specific types in the PyO3 adapter. Avoid a generic host trait with user callbacks or an async executor in the core.

**Share the semantic interface across adapters.** Use the same Rust session and transition types in both. Start with generated protobuf messages for structured host operations and results, opaque byte buffers for complete network frames and borrowed slices for input where safe. Keep host messages distinct from application artifacts and runtime frames. Measure the cost of wrapping payloads before adding specialized entry points. The host never decodes a worker frame to decide how to route it.

### Python

Use [PyO3 and maturin](https://pyo3.rs/main/building-and-distribution) to build a private extension behind the existing Python API. Wrap the Rust session directly in an owning Python object. Start with immutable input bytes and owned output bytes. Keep Pydantic, asyncio, greenlet, native callbacks and exception translation in Python. Release every Rust borrow before yielding, invoking code or switching greenlets.

Compare the direct adapter with a small Python client of the C ABI during the first spike. The C path reduces adapter count. PyO3 offers direct ownership of Rust values and a natural place to translate Python errors and buffers. Keep PyO3 if the measured cost and wheel matrix are acceptable. Benchmark normal CPython first and test [free-threaded builds](https://pyo3.rs/main/free-threading) separately before claiming support. A session always has a single owner regardless of interpreter locking.

### Java

Review [the Java API proposal](2026-12-24-java-sdk-api.md) with an application developer during phase 0. Start with the booking worker, typed declarations, method references, checked failures and synchronous context methods. Use the public API in the first two-host spike. Let the way Java developers write and test workflows inform the binding schema while it is still easy to change.

Target the latest GA feature release, [JDK 27](https://www.oracle.com/java/technologies/javase/27all-relnotes.html) at the date of this plan. Pin a current patched build in CI. Use the standard [Foreign Function and Memory API](https://docs.oracle.com/en/java/javase/27/core/foreign-function-and-memory-api.html) in `java.lang.foreign` with a Rust `cdylib` exposing a small C ABI.

- Generate or verify a C header and use fixed-width integers, opaque handles, explicit lengths and status codes. Check the ABI version before opening a session. Keep the ABI, binding schema, artifact version and network protocol version independent.
- Cache linker downcall handles. Use a long-lived library lookup and short-lived arenas for call-local data. Start with a Rust-owned output buffer and a matching release function. Java copies the result and releases it in a `finally` block. No retained host pointer or borrowed segment crosses an await. Give sessions deterministic `AutoCloseable` lifetimes. Catch unwinding panics at the adapter boundary, poison the affected session and never unwind through FFM.
- Isolate native access in a named module. Document [native access configuration](https://docs.oracle.com/en/java/javase/27/core/restricted-methods.html) and test with illegal access denied. Ship native artifacts by OS and architecture and test loading from a clean installation.
- Try synchronous context methods on one virtual thread per session. Keep socket listeners separate from user execution. [Foreign calls pin a virtual thread](https://docs.oracle.com/en/java/javase/27/core/virtual-threads.html), so return from Rust before waiting on I/O or invoking a handler. Keep native upcalls and JNI out of the first design.

The C ABI is also the default starting point for a third SDK. A minimal C consumer in CI should load the library, drive a recorded job, handle an error and free every resource without Python or Java.

## Portability work that belongs in Rust

1. **Build the same application.** Move the expansion of [loops](../../src/mz_workflows/sdk/loops.py), [sagas](../../src/mz_workflows/saga.py) and [agents](../../src/mz_workflows/agents/agent.py) into shared registration. Rust returns the generated declarations and identifies the user callbacks each needs. Generated range and compensation wrappers become core operations. Require explicit portable names where native names would leak into definitions.
2. **Own the bytes that determine identity.** Define ordering, scalar formatting, presence, unknown-field rejection and canonical settings. [Deterministic protobuf output alone is insufficient](https://protobuf.dev/programming-guides/serialization-not-canonical/). Test exact artifact bytes and fingerprints against the runtime. Compare ordinary frames by decoded contents and order, allowing equivalent map encodings. Preserve raw Materialize evidence separately from canonical values.
3. **Own durable agent state.** Define its encoding and transition order in Rust. Make schema correction messages, tool failures, per-tool permissions and limits deterministic. Keep local type error details out of model input unless explicitly part of the contract. Include equivalent model-facing schemas in cross-language examples.
4. **Preserve the runtime boundary.** Retain the independent runtime validator. Run identical valid and invalid artifacts through both implementations. Start with protocol v5 and application v1. If a portable feature needs a real contract change, update the schema, version, fixtures and both sides together. Alpha releases need no compatibility shim or state migration.

## Delivery sequence

Each phase ends with a reviewable commit and an executable acceptance check. Resolve failures before starting the next phase.

| Phase | Work | Exit check |
| --- | --- | --- |
| 0. Baseline and API review | Repair the measurement harness, record wire traces and compile the Java booking example against proposed signatures. Review failure handling before defining the host operation schema and error vocabulary. | Repeatable Python baseline, replayable nested-call and suspension traces, agreed performance budgets and a reviewed Java example. |
| 1. Two-host spike | Implement one Rust session handling hello, invoke, read, nested lookup, repeat and finish. Drive the same prebuilt artifact through PyO3 and Java FFM. | Both hosts run real callbacks against the existing runtime. Compare native and import-free Wasm traces, test cancellation and show no Rust call remains active during host code. |
| 2. Registration | Port canonical values, schema checks, identities, rule normalization and generated declarations. Keep the runtime compiler in the runtime. | Independently authored Python and Java examples produce identical artifacts, including generated settings. Both fail the same invalid registrations. |
| 3. Execution | Port the remaining invocation, freeze, batching, provider, effect and policy transitions. | Existing traces match. A Python workflow suspends, Java handles its provider and resumes it, and the reverse also passes. Verify one operation and one charge. |
| 4. Higher-level behavior | Port loop planning, saga reversal, tool scoping and agent state. | Alternate hosts at replay boundaries. Match final results, logical rules, ordered facts, ledger changes, proposals, unknowns and compensation order. |
| 5. SDK release | Complete the [Java consumer checks](2026-12-24-java-sdk-api.md#review-and-release-checks), including Javadoc, Maven and Gradle. Switch Python to the native extension. Package wheels, Java modules and platform binaries. | Clean installations run the same scenario suite. Remove the Python execution core from production once the parity gates pass. Keep the fixtures. |
| 6. Prove repeatability | Publish binding instructions, executable C example, benchmarks and CI matrix. | A contributor can add a minimal binding from the header, host schema and fixtures without reading either SDK or changing Rust or the runtime. |

For mixed-language tests use an identical artifact, build ID and compatible application behavior. The [runtime](../../packages/runtime/src/mz_workflows_runtime/engine.py) assigns a slot for the lifetime of a connection and does not recycle it. For deterministic tests, give a test relay one upstream connection and two downstream workers. Require matching hellos and route each whole assignment, including every reply, to one worker. Switch only at a finish or provider outcome. Record which host handled each job. Also run both hosts directly against the runtime with two slots to exercise real scheduling. No production relay or live stack transfer is needed.

## Performance and release gates

The [stream benchmark](../../scripts/measure_stream.py) records and validates a workload, then times the worker and relay separately. Run `uv run --locked python -m scripts.measure_stream --children 128 512 4096 --repeat 5`. The first case deliberately exhausts a budget of 128. A [DDIR test](../../tests/ddir/test_budget.py) checks the assignment order used for complete runs. The [protocol traces](../../tests/protocol/traces.json) cover nested calls, repeats and missing receipts.

Phase 0 measured these medians in milliseconds on an Apple M4 Max, macOS 27.3, Python 3.13.15, greenlet 3.5.6, protobuf 7.36.2 and Pydantic 2.14.3. These are local replay measurements with a separate allocation pass. Rerun paired measurements on the same hardware for decisions about regressions.

| Workload | Assignments | Results including completed roots | Facts | Worker ms | Relay ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Exhaust at 129 | 1 | 128 | 259 | 4.27 | 2.74 |
| Complete 128 | 1 | 129 | 257 | 4.50 | 2.69 |
| Complete 512 | 7 | 513 | 1,805 | 32.14 | 22.49 |
| Complete 4,096 | 63 | 4,097 | 72,239 | 1,345.24 | 1,025.87 |

Measure three layers separately on the same machine with release builds, warmups, repeated runs, pinned versions and recorded payload sizes.

| Layer | What to measure |
| --- | --- |
| Rust only | Time per transition, allocations, peak bytes per invocation, decoding and canonicalization. Replay without network or user code. |
| Binding | No-op crossing, encode/decode, callbacks, nested reads, grouped waits, 1 KiB and 64 KiB payloads and near-limit frames. Count crossings, copies, bytes, Python allocations and Java GC. Separate JVM warmup and startup. |
| End to end | Throughput, CPU, resident memory and p50/p95/p99 latency at 1, 8 and 64 independent sessions. Include cache hits, long loops, provider timeouts, replay and cancellation. Use scripted providers. |

### Proposed gates to calibrate in phase 0

- Identical outcomes and evidence, no extra network round trips, no extra provider calls and no leaked native handles across 100,000 open/run/close cycles including cancellation.
- On fixed hardware, Python throughput is at least 95% of baseline and p95 latency is at most 110% of baseline for each representative workload. Recheck noisy results with repeated paired runs.
- For each binding, measure the cost above Rust-only replay on a matched no-op callback workload. Investigate any case where marshalling and dispatch exceed 20% of worker CPU on representative traces. Record a Java baseline at the spike and apply the same regression limits thereafter.
- Fuzz malformed frames and host commands. Test stale tokens, concurrent misuse, panic containment, oversized inputs, missing versus zero usage, wrong native library versions and cancellation during callback, transport wait and send. Run sanitizers on the native adapters and check live allocation counts after warmup.

Start with Linux x86-64 and macOS arm64 as proposed release targets. Test the full path from packaged artifacts on each. Keep the [existing protocol-only worker](../../tests/conformance/standalone/check.py) as an independent check that the runtime still works without either SDK or Rust worker code.
