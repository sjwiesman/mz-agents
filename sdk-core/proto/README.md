# Host operations

[host.proto](host.proto) is the private interface between the Rust worker core and the Python or Java SDK that embeds it. The core and its host ship together, so the schema makes no compatibility promise. Applications never see it.

It covers functions that read, call computes and return a value. The [plan](../../docs/plans/2026-12-24-rust-sdk-core.md) lists the phases that add providers, actions, decisions and the rest.

## Entry points

| Function | Returns |
| --- | --- |
| `build(declarations)` | A serialized `BuildResult` containing the canonical artifact and fingerprint or a validation error |
| `expand(request)` | A serialized `BuildResult` after expanding the models, loops, sagas and agents in an [Expansion](expansion.proto) |
| `rules(request)` | A serialized `RuleResult` with normalized logical rules or an error, given a `RuleRequest` |
| `open(artifact bytes)` | A session and a serialized `Output` with the hello frame and `Idle`. An invalid artifact gives `Closed` and no session |
| `step(session, serialized Input)` | A serialized `Output` |
| `close(session)` | Nothing. It releases the session |

The builder accepts a serialized [Application](../../proto/mz_workflows_contracts/application.proto) with declarations in any order. It sorts sets, preserves tuple and identity order, normalizes settings and inlines nonrecursive definitions. The host can write the result to disk without loading a provider. Opening an artifact checks its exact bytes so a worker never changes the fingerprint of an installed application.

A rule request carries the artifact and the [policy output](../../proto/mz_workflows_contracts/rules.proto). The core combines repeated terms, drops zero coefficients and preserves the order of rules and their failure actions. The runtime validates the result independently and compiles the rules. An empty rules message is a successful result with presence.

The host owns the socket, the callbacks and all waiting. Each call returns before the host runs a callback or does I/O. The core retains no pointer into host memory. Only the adapter sees native handles and buffers. The host never decodes a frame. [runtime.proto](../../proto/mz_workflows_contracts/protocol/runtime.proto) alone defines the frames.

## Drive a session

Send all `frames` in order, then act on `transfer`.

| Transfer | What the host does | Next input |
| --- | --- | --- |
| `Idle` | Receive an assignment | `frame` |
| `AwaitReply` | Receive a reply | `frame` |
| `Run` | Start the callback | `read`, `call` or `complete` with its token |
| `Resume` | Return the value to the suspended callback | The same |
| `Unwind` | Unwind the callback and run its cleanup | `unwound` with its token |
| `Rejected` | Raise an error where the input came from | Whatever was valid before |
| `Closed` | Unwind all callbacks and close the session | None |

`abort` is valid in every state before `Closed`. A step after `Closed` returns the same `Closed` without frames.

In this trace `support` asks `quote` the same question twice.

| Input | Frames | Transfer |
| --- | --- | --- |
| `open` | `Hello` | `Idle` |
| `frame` with `Invoke` | | `Run(1, "support", "{}")` |
| `call(1, "quote", '["pen",2]')` | `Batch` with a lookup | `AwaitReply` |
| `frame` with `Found` and no result | | `Run(2, "quote", '["pen",2]')` |
| `complete(2, '"4.00"')` | | `Resume(1, '"4.00"')` |
| `call(1, "quote", '["pen",2]')` | | `Resume(1, '"4.00"')` |
| `complete(1, '"8.00"')` | `Batch`, `Finish` | `Idle` |

If a row that `quote` reads is blocked, the core answers `Unwind(2)`. `unwound(2)` then gives `Unwind(1)`, and `unwound(1)` gives the last frames and `Idle`.

## Errors

- **`Rejected` changes nothing.** The error goes to the code that made the request, which can catch it. After `CODE_STOPPED` the host unwinds that code again. If the error leaves the callback, the host sends `abort`.
- **A callback that raises ends the session.** The host sends `abort` with `REASON_HOST_FAILED` first and unwinds afterwards, so cleanup cannot ask for more work. Exception names, messages and stack traces stay in the host.
- **An error during `Unwind` does not count.** The suspension came first, so the host logs the error and sends `unwound`.
- **Cancellation sends nothing.** The host waits for an active `step` to return and then sends `abort` with `REASON_CANCELLED`. A late completion gets `Closed`.
- **Other failures of an open job** can put a last failure frame into the output with `Closed`. The host tries to send it.
- **Codes are stable.** Branch on `code` and never on `message`. Treat an unknown code of `Closed` as `CODE_INTERNAL`. Never reuse the number of a code or field.

## Generate

Rust uses `prost-build` with `sdk-core/proto` as its include directory. The prefix `mz_workflows_host` keeps the registered file name unique in a Python process. Use standalone `protoc` for Java because the Python distribution lacks the Java generator.

```sh
out=$(mktemp -d)
uv run --locked python -m grpc_tools.protoc -I mz_workflows_host=sdk-core/proto \
  -I proto --python_out="$out" --pyi_out="$out" mz_workflows_host/{host,expansion}.proto
protoc -I sdk-core/proto -I proto --java_out="$out" host.proto expansion.proto \
  mz_workflows_contracts/{schema,application}.proto
```
