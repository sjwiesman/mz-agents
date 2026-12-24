# Embedded worker core

Every change to the core must work both natively and on [`wasm32-unknown-unknown`](https://doc.rust-lang.org/rustc/platform-support/wasm32-unknown-unknown.html). The test uses a linked Wasm module with no imports. It instantiates the module with an empty environment. A change that requires WASI, an OS service or a JavaScript callback fails the build or the parity check.

The session crate uses `#![no_std]` with `alloc` and forbids unsafe code. Its adapters provide memory management and panic containment. The [Python](python/) and [Java](../sdk-java/) hosts own application callbacks and the network. The [integration check](../tests/conformance/embedded/) drives both over real WebSockets.

From the repository root, with Rust, Node and uv on the path, run

```sh
rustup target add wasm32-unknown-unknown
bash scripts/check_sdk_core.sh
```

To build the module alone, run the following from the repository root. This only requires Cargo and the Rust target.

```sh
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --target wasm32-unknown-unknown
```

The module is `sdk-core/target/wasm32-unknown-unknown/release/mz_sdk_ffi.wasm`. The target build includes the Rust session and byte buffer adapter. The protobuf compiler runs on the build host. Neither Python nor the JVM links into the module. Node is a test consumer.

## Build an application

The [Python](python/example/shipping.py) and [Java](../sdk-java/example/shipping/Shipping.java) shipping examples declare the same views, compute, action, pool and workflow. The host translates types into structural declarations, then Rust checks them and returns one artifact and fingerprint. The worker can open that artifact in either language. The [mixed execution check](../tests/conformance/embedded/mixed.py) runs the workflow, switches languages while the receipt is missing, and verifies one operation and one charge.

```sh
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --workspace
out=$(mktemp -d)
sdk-core/python/export.sh "$out/python.pb"
sdk-java/export.sh "$out/java.pb"
cmp "$out/python.pb" "$out/java.pb"
```

The [Java host](../sdk-java/README.md) needs JDK 27, Maven and protoc. Both examples run without a provider. CI also compares artifacts that add a loop, a saga and an agent through the private [expansion schema](proto/expansion.proto). The [generated declarations test](tests/test_expansion.py) compares those features against the existing Python implementation on native Rust and Wasm. The [logical rule tests](tests/test_rules.py) check normalized policy output against the runtime contract.

## Drive the module

The [private host schema](proto/README.md) defines each transfer of control. The host owns I/O and application code. It passes a complete message to the core, sends the returned frames in order, then runs the requested callback or waits for the next frame. A suspended invocation can be replayed from its inputs. Pointers, sessions and call stacks stay local to one instance.

See [the Wasm consumer](tests/wasm_host.mjs) for the buffer lifetimes. A host copies inputs into linear memory, calls the exported function and copies the result before releasing it. Obtain a new view of memory after a call that can grow it. Use the module's release functions for every allocation. Discard the instance on a trap.

## What the checks establish

The [parity test](tests/test_parity.py) drives the same prebuilt application through both targets. It checks each result against the other target and the independent [protocol trace](../tests/protocol/traces.json). It covers nested reads, repeated calls, assignment changes, stale tokens, cancellation and buffer lifetime. The [effects suite](tests/test_effects.py) covers provider assignments, grouped waits, policies, timeouts, missing receipts, unknown outcomes and frozen calls. The test uses real outputs from both targets and fails if either build is missing.

To stress session cleanup, run the following after building both targets. It cycles through cancellation at every step and successful completion, then asserts that Wasm linear memory stayed at its size after warmup. This measures memory growth at the module boundary. A native heap profiler is still needed for a full leak check.

```sh
MZ_SDK_CYCLES=100000 uv run --locked pytest -q sdk-core/tests/test_parity.py -k repeated_session_lifetimes
```

An empty import table is necessary for portability. It cannot prove that a code path never tries to use an unavailable service. Keep I/O, clocks, random inputs, executors and logging sinks out of the Rust core and run new transitions on both targets. The [delivery plan](../docs/plans/2026-12-24-rust-sdk-core.md) tracks the remaining SDK work.
