# Embedded worker core

This is the core that every SDK runs. It checks and encodes artifacts, orders facts, keeps the call stack, checks grants, decides how each call and provider request ends, and plans loops, sagas and agents. It also writes canonical values and keys, the text that a model hears after a tool, and the requests to Claude and OpenAI. The host owns callbacks, native types and the network. [The SDK core and language bindings](../docs/sdk-core.md) divides the work in detail and says [how to write a binding](../docs/sdk-core.md#write-a-binding).

| Directory | Contents |
| --- | --- |
| [core](core/) | The session, registration and plans. It is `no_std` with `alloc` and forbids unsafe code |
| [ffi](ffi/) | The C ABI, for Java, C and Wasm. [mz_sdk_ffi.h](ffi/include/mz_sdk_ffi.h) has the rules for memory, threads and failures |
| [python](python/README.md) | The PyO3 extension, and `mz_sdk_python.Worker`, the synchronous host for conformance checks |
| [proto](proto/README.md) | The messages between a host and the core |
| [tests](tests/) | Comparisons of native and Wasm |
| [example-c](example-c/README.md) | A host in C for one recorded job, without a socket |

The production Python SDK is [src/mz_workflows](../src/mz_workflows/). It uses the extension of `python/` and has an async worker of its own. The [Java SDK](../sdk-java/README.md) calls the C ABI, and the [TypeScript SDK](../sdk-typescript/README.md) calls the same functions in the Wasm module. [SDK parity](../docs/sdk-parity.md) compares what they offer. The Python package [packages/core](../packages/core/) is a [reference for tests](../docs/conformance.md#the-reference-core), and no SDK uses it.

## Check a change

From the repository root, with Rust, Node and uv on the path, run

```sh
rustup target add wasm32-unknown-unknown
bash scripts/check_sdk_core.sh
```

The script checks the format, runs the Rust tests, builds the C ABI for native and Wasm and compares the two. The hosts have [checks of their own](../docs/sdk-core.md#check-a-binding). After a change to a schema in `proto/`, also refresh the generated Python modules.

```sh
uv run --locked python sdk-core/python/stage.py generate
```

| Test | Covers |
| --- | --- |
| [test_parity.py](tests/test_parity.py) | Registration, nested reads, repeated calls, assignment changes, stale tokens, cancellation and buffer lifetime |
| [test_effects.py](tests/test_effects.py) | Provider assignments, grouped waits, policies, timeouts, missing receipts, unknown outcomes and frozen calls |
| [test_decisions.py](tests/test_decisions.py) | Clocks, timers, proposals and reviews |
| [test_tools.py](tests/test_tools.py) | The grants and remembered requests of a tool, and compensation. It compares them with the Python reference |
| [test_plans.py](tests/test_plans.py) | Loops, sagas and agents, from the shared vectors |
| [test_expansion.py](tests/test_expansion.py), [test_rules.py](tests/test_rules.py) | Generated declarations and logical rules |
| [test_values.py](tests/test_values.py) | Canonical text, validation and keys, from the shared contract cases |
| [test_model_plan.py](tests/test_model_plan.py) | Requests, responses, statuses, usage and token bounds for Claude and OpenAI |
| [test_resilience.py](tests/test_resilience.py) | Fuzzed input to the C ABI, Wasm and the Python extension |

The tests give the same bytes to both builds and compare what they answer. They fail if a build is missing. [Conformance vectors](../docs/conformance.md#what-checks-the-rust-core) says which shared files Rust replays and which it does not.

To stress session cleanup, run the following after building both targets. It cancels sessions at every step and also completes them, and asserts that Wasm linear memory keeps its size after warmup. This measures growth at the module boundary. A native heap profiler is still needed for a full leak check.

```sh
MZ_SDK_CYCLES=100000 uv run --locked pytest -q sdk-core/tests/test_parity.py -k repeated_session_lifetimes
```

## Build for native hosts

```sh
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --workspace
```

This writes the C library `libmz_sdk_ffi` and the Python extension to `sdk-core/target/release`. For the Python SDK, `uv sync --locked` at the repository root builds and installs the extension. The protobuf compiler comes with the build.

## Build for Wasm

Every change to the core must work both natively and on [`wasm32-unknown-unknown`](https://doc.rust-lang.org/rustc/platform-support/wasm32-unknown-unknown.html). This needs only Cargo and the Rust target.

```sh
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --target wasm32-unknown-unknown
```

The module is `sdk-core/target/wasm32-unknown-unknown/release/mz_sdk_ffi.wasm`. It has the same functions as the C library, and `mz_alloc` and `mz_dealloc` for the arguments of a call. It has no imports, so it needs no WASI, OS service or JavaScript callback. The test instantiates it with an empty import object.

A host copies its input into linear memory, calls the function and copies the result before releasing it. Obtain a new view of memory after a call that can grow it. Discard the instance on a trap. [core.ts](../sdk-typescript/src/internal/core.ts) does all of this. [wasm_host.mjs](tests/wasm_host.mjs) is the driver of the tests.

### Run the TypeScript worker

The [TypeScript SDK](../sdk-typescript/README.md) needs Node 24.2 or later. Its build copies the Wasm module into the package and writes a protobufjs descriptor of the `.proto` files. No generated code is checked in.

| File | Contents |
| --- | --- |
| [core.ts](../sdk-typescript/src/internal/core.ts) | Loads the module, copies buffers, and exposes its operations and sessions |
| [transport.ts](../sdk-typescript/src/internal/transport.ts) | The socket |
| [worker.ts](../sdk-typescript/src/worker.ts) | Callbacks, policies, and handlers with timeouts |
| [traces.ts](../sdk-typescript/examples/traces.ts) | A worker for the prebuilt artifacts of the embedded check |
| [shipping.ts](../sdk-typescript/examples/shipping.ts) | Builds and serves the shipping application, with an action and a lookup |

After building the module, run

```sh
npm ci --prefix sdk-typescript --ignore-scripts
npm test --prefix sdk-typescript
node sdk-typescript/build/examples/shipping.js /tmp/wasm.pb
uv run --locked python -m tests.conformance.embedded.check --stage recorded wasm
```

`npm test` also builds the package and the examples. The third command writes the artifact and prints its fingerprint. If the file exists, it only compares the bytes. The [embedded checks](../tests/conformance/embedded/README.md) call this worker `wasm` and also run it against Materialize, alone and beside a Python or Java worker.

An empty import table cannot prove that a code path never tries to use an unavailable service. Keep I/O, clocks, random inputs, executors and logging out of the core, and run new transitions on both targets.

## Compare artifacts between languages

The [async Python](../tests/conformance/embedded/async_shipping.py), [synchronous Python](python/example/shipping.py), [Java](../sdk-java/example/shipping/Shipping.java) and [TypeScript](../sdk-typescript/examples/shipping.ts) shipping examples declare the same views, compute, action, pool and workflow. Each host describes its types, and the core returns the artifact and its fingerprint. Exporting needs no provider. The Java host needs JDK 27, Maven and protoc. Build the TypeScript example [as above](#run-the-typescript-worker) first.

```sh
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --workspace
out=$(mktemp -d)
sdk-core/python/export.sh "$out/python.pb"
sdk-java/export.sh "$out/java.pb"
node sdk-typescript/build/examples/shipping.js "$out/typescript.pb"
cmp "$out/python.pb" "$out/java.pb"
cmp "$out/python.pb" "$out/typescript.pb"
```

The [mixed execution check](../tests/conformance/embedded/mixed.py) runs this workflow with workers of any two languages. It switches languages while the receipt is missing, and verifies one operation and one charge. It needs Materialize and DDIR. The [guide to the embedded checks](../tests/conformance/embedded/README.md) also has those that need no database.

## Verify a new binding

Start with the [binding guide](../docs/sdk-core.md#write-a-binding) and the [standalone C example](example-c/README.md). The checked-in example runs against the built library without a language SDK. Regenerate its fixtures after a schema change.

```sh
sh sdk-core/example-c/test.sh
MZ_SDK_FUZZ_CASES=2000 uv run --locked pytest -q sdk-core/tests/test_resilience.py
rustup toolchain install nightly-2026-09-02 --profile minimal
bash scripts/check_sdk_sanitizers.sh
```

The [resilience suite](tests/test_resilience.py) records the seed for any failure. It compares native, Wasm and PyO3 where the operation is available. The sanitizer script runs the C adapter under AddressSanitizer. A deliberate leak verifies that leak detection works on Linux. The script reports if macOS only checked memory access. The intentional panic tests run separately with leak detection off.

The [adapter benchmark](bench/README.md) and [socket benchmark](../tests/conformance/embedded/bench.py) check every job before reporting timings. See the [measurements and limitations](../docs/sdk-measurements.md) for commands and results.
