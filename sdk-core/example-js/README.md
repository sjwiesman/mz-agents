# A JavaScript host for the worker core

This sample runs workflow code in Node on the Wasm module of the [worker core](../README.md). It is an example and not an SDK. Nothing here is published, and the API can change.

| File | Contents |
| --- | --- |
| [traces.mjs](traces.mjs) | Callbacks with a read and a repeated nested call |
| [shipping.mjs](shipping.mjs) | Declarations, a policy, a commit, a provider and its lookup |
| [worker.mjs](worker.mjs) | The socket, the session loop and the calls of user code |
| [core.mjs](core.mjs) | The Wasm calls, their memory and the protobuf messages |
| [test.mjs](test.mjs) | Tests of the host |

Start with the callbacks in `shipping.mjs`. To write a binding of your own, read `worker.mjs` next to [Write a binding](../../docs/sdk-core.md#write-a-binding).

## Run it

You need Node 24.2 or later. Run these from the repository root.

```sh
rustup target add wasm32-unknown-unknown
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --target wasm32-unknown-unknown
npm ci --prefix sdk-core/example-js
npm test --prefix sdk-core/example-js
```

`MZ_SDK_WASM` names another module file. The only dependency is `protobufjs`, which reads the `.proto` files of this repository when the program starts.

| Command | What it does |
| --- | --- |
| `node sdk-core/example-js/traces.mjs ARTIFACT WS_URL` | Serves the application of the [embedded check](../../tests/conformance/embedded/README.md) |
| `node sdk-core/example-js/shipping.mjs ARTIFACT` | Builds the shipping artifact, writes it and prints its fingerprint. If the file exists it only compares the bytes |
| `node sdk-core/example-js/shipping.mjs ARTIFACT WS_URL LOG` | Compares the artifact with its own build and serves it. Each booking adds a line to the log |

A worker exits with status 0 when the runtime closes the connection with code 1000 or 1001, even in the middle of a job. Any other end prints the error and gives status 1.

## How it works

- **A request is a promise.** `ctx.read`, `ctx.call` and `ctx.commit` suspend the callback. A nested compute runs while its caller awaits. Await each request before you make the next one, because a session has one active callback.
- **Unwinding is an exception.** JavaScript code can catch it. The host remembers that the callback has to stop and ignores what it returns. After you catch an error, throw it again unless it is `Refused`.
- **An error ends the session.** The host aborts the session first, so `finally` blocks run but cannot ask for more. The runtime hears that the host failed. The details stay on stderr of the worker.
- **A handler decides what a failure means.** `Refused` promises that nothing happened. Every other error leaves the action unknown, and so does a timeout or an invalid receipt.
- **A timeout cannot stop JavaScript.** The handler gets `ctx.signal`, which it can pass to `fetch`. The worker does not wait for a handler that ignores it.
- **Every call releases its memory.** The host copies the output and frees the buffers in `finally`. It closes the session on every path. After a trap it never calls the instance again.

## Limits

- Numbers are safe integers. The host refuses floats and larger integers, because `JSON.parse` would change them.
- There is no support for decisions, observables, allocations, holds, timers, loops, sagas or agents. The host checks the artifact and refuses the declarations it cannot serve. The context has no methods for holds or timers.
- Handlers cannot report usage or ask for a retry.
- A worker has one connection and does not reconnect.
