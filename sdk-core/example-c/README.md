# Bind the worker core from another language

[main.c](main.c) is a complete host for one recorded job. It loads the native library, runs two callbacks in C, handles errors and releases every resource. Use it as a model for the native half of a new SDK.

A binding needs these files.

- [mz_sdk_ffi.h](../ffi/include/mz_sdk_ffi.h) defines the functions and the rules for memory, threads and failures.
- [host.proto](../proto/host.proto) defines the messages that `mz_step` takes and returns. The [host guide](../proto/README.md) lists the valid input after each transfer.
- [fixtures.h](fixtures.h) has the exact bytes of one job, with the decoded text above each message.

## Run the example

Build the library once from the repository root.

```sh
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --workspace
```

The test itself needs only a C11 compiler and a POSIX shell. It uses no network, Python, Java or Rust tools.

```sh
sh sdk-core/example-c/test.sh
```

The last line of a passing run is `ok`. A failure names the check on stderr and exits with status 1.

| Variable | Purpose |
| --- | --- |
| `MZ_SDK_LIB_DIR` | The directory of `libmz_sdk_ffi.so` or `libmz_sdk_ffi.dylib`. The default is `sdk-core/target/release` |
| `CC` | The compiler. The default is `cc` |
| `CFLAGS`, `LDFLAGS` | Extra flags. One command compiles and links, so a sanitizer flag in `CFLAGS` covers both |

To run with sanitizers, use

```sh
CFLAGS='-g -O1 -fno-omit-frame-pointer -fsanitize=address,undefined -fno-sanitize-recover=all' \
  sh sdk-core/example-c/test.sh
```

The C code is instrumented and the prebuilt Rust library is not. AddressSanitizer still sees allocations made by the library, so it can report a double free. On Linux, LeakSanitizer also reports an output or session that was never released. Apple's compiler has no leak detection, so use the `leaks` tool on macOS.

## What the job does

`total` asks `price` the same question twice. `price` reads one row.

| Host sends | Core returns | Host then |
| --- | --- | --- |
| `mz_open` with the artifact | `Hello` frame, `Idle` | Sends the frame, receives an assignment |
| `frame` with the assignment | `Run(1, "total")` | Calls `total` |
| `call(1, "price")` | Lookup frame, `AwaitReply` | Sends the frame, receives the reply |
| `frame` with no stored answer | `Run(2, "price")` | Calls `price` while `total` stays suspended |
| `read(2, "app.rates", "West")` | Fetch frame, `AwaitReply` | Sends the frame, receives the row |
| `frame` with the row | `Resume(2, '{"price":4}')` | Continues `price` |
| `complete(2, "4")` | `Resume(1, "4")` | Continues `total` |
| `call(1, "price")` | `Resume(1, "4")` | Continues `total` without running `price` again |
| `complete(1, "8")` | Two frames, `Idle` | Sends both, receives the next assignment |

Rust never calls the host. Each function returns first, then the host runs a callback or waits. The callbacks compute their results from the values that the core returns, and those results go into the final frames.

The example also sends a completion for an unknown token, malformed bytes and a null pointer before it finishes the job. It opens an invalid artifact, and it aborts two more jobs.

## Write a binding

1. **Check the version.** Compare `mz_abi_version()` with `MZ_ABI_VERSION` before any other call.
2. **Generate the messages.** Run your protobuf compiler on `host.proto`. The example has no protobuf library, so it compares whole outputs and encodes only `Complete` by hand. Do not copy that into an SDK.
3. **Wrap the buffer.** Copy each output into a value of your language and call `mz_free` in a `finally` block or its equivalent.
4. **Wrap the session.** Give it a deterministic close. Serialize all calls on it, including `mz_close`.
5. **Write the loop.** Send all `frames` in order, then act on `transfer`. Treat frames as opaque bytes.
6. **Dispatch callbacks.** Look up `Run.fn` by name, decode `args` from JSON and pass the token to the context object. A callback suspends when it asks for something, so each one needs a stack, coroutine or thread that can wait.
7. **Encode results.** Results and arguments are canonical JSON. Rows can have any formatting.
8. **Handle errors** as in the table below.

| What happened | What the host does |
| --- | --- |
| A status other than `MZ_OK` | The output is empty. After `MZ_INVALID_ARGUMENT` the session is unchanged. After `MZ_PANICKED` only `mz_close` is useful |
| `Rejected` | Raises an error in the code that made the request. The last transfer still applies |
| `Unwind` | Unwinds the callback, runs its cleanup and sends `unwound` |
| A callback raises an error | Sends `abort` with `REASON_HOST_FAILED`, tries to send any frames, then unwinds |
| The host shuts down | Waits for an active call to return, then sends `abort` with `REASON_CANCELLED` |
| `Closed` | Unwinds the callbacks that remain and closes the session |

Branch on codes and never on messages, whose text can change. The example ignores the text for the same reason.

This job covers reads and nested calls. Effects, policies, providers, timers and decisions use more operations of the same loop, and the host guide describes them.

## Fixtures

The expected outputs do not come from the library. [generate.py](generate.py) takes the frames from "nested call and repeat" in [traces.json](../../tests/protocol/traces.json), which is worked out by hand from the protocol. It takes the artifact from the application in [traces.py](../../tests/protocol/traces.py) and spells out each transfer from `host.proto`. The header of `fixtures.h` records the source and the artifact fingerprint.

Regenerate the file from the repository root after a change to the trace, its application or either schema.

```sh
uv run --locked python sdk-core/example-c/generate.py
```

An unchanged source gives an unchanged file. Byte comparison is safe for these messages because they contain no maps. Compare decoded messages in a test that covers operations with map fields.
