# TypeScript SDK design

The [Node package](../../sdk-typescript/) is the third SDK for the shared [Rust core](../sdk-core.md). Its contract is the [SDK feature map](../sdk-parity.md) and the same runnable scenarios as Python and Java. The JavaScript example has been retired. No compatibility layer is needed.

## What the application author writes

Use plain functions and object literals to declare data and operations. A definition carries its literal name, input and output types, and capabilities. Reference definitions directly in grants. Collect the roots with `application(buildId, ...roots)`. See the [inventory consumer](../../sdk-typescript/consumer/inventory.ts) for a maintain action.

1. Declare portable data once with `t`. Use `Infer<typeof Order>` where a separate TypeScript type is useful. The declarations exist at runtime because TypeScript erases types.
2. Call `build()` without bindings or credentials. Install the returned artifact and use the fingerprint to compare builds across workers.
3. Create independent sets of callbacks with `bindings()`. Binding a definition infers the handler types. This lets a test use a scripted provider for the same declarations as a deployed worker.
4. Start a worker with the installed artifact. Use another build ID whenever the code or declarations change. Two implementations with equal declarations can still disagree on a business rule.

The package exports one entry point. Keep protobuf types, callback tokens, generated operation names and Wasm pointers internal. The API is asynchronous where the host has to wait. Rules are synchronous and must be deterministic.

## Boundary

| Concern | Owner |
| --- | --- |
| Declarations, native types, exact conversion and model schema metadata | TypeScript |
| Expansion, artifact validation and fingerprint, canonical values, action identities, rule validation | Rust |
| Socket, timers, cancellation, credentials, HTTP, executing callbacks | Node worker |
| Session transitions, grants, recorded dependencies, effects, replay, loop, saga, agent and provider plans | Rust |
| Durable state, scheduling and assigning jobs | Runtime |

The worker loads the import-free Wasm module shipped with the package. It passes frames to the shared session and sends the resulting bytes. When the session requests a callback, the worker looks up the binding and supplies a context scoped to the invocation. Neither the runtime nor the Wasm module loads application code. Adding a language does not require changing either one.

The ABI copies buffers into linear memory and releases them after the result has been copied out. A trap invalidates the instance and its sessions. Each worker owns its session. Standalone conversions can reuse a separate instance. The [Rust ABI tests](../../sdk-core/tests/wasm_host.mjs) remain independent of this package.

## Replay and effects

One callback can have one outstanding request. A nested callback can run while the caller waits. Await each request in order. To wait for several effects, declare them individually and ask the session to wait for the group. A context and its handles expire together.

When an answer is missing, the session may unwind the invocation. A later assignment starts at the beginning, possibly in a different SDK. Keep external I/O in providers. Use the operation ID for idempotency. Distinguish a definitive refusal, an attempt known to have done nothing and a change whose outcome is unknown. Aborting the local request cannot prove that a remote side effect did not happen.

## Numeric fidelity

Use safe integers by default and `bigint` for larger integers. A typed number uses a JavaScript number. Untyped JSON needs a wrapper for a whole floating-point number so that `1.0` survives a round trip. Decimals and timestamps keep their text. Opaque planner state must also preserve exact numbers between calls. Avoid parsing protocol data with an ordinary JSON round trip.

## Verification

- Compile strict TypeScript, including rejected calls and a consumer outside the source tree. Test the packed tarball with no checkout-relative Wasm or descriptor paths.
- Exercise the real Wasm module with shared vectors and scripted workers. Test provider failures, replay, cancellation, timeouts and invalid bindings.
- Compare the examples' artifact bytes across languages. Run both assignment orders, lookup recovery and concurrent slots. Keep `wasm` as the existing test command for the TypeScript worker.
- Run the [embedded suites](../../tests/conformance/embedded/README.md) twice, using Java and TypeScript as the second host. Keep scripted evidence distinct from live database runs. Provider API tests use local transports and scripted replies.

This SDK targets Node. Browser distribution, npm publication and evidence about production throughput are separate work.
