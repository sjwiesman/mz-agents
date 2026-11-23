# mz-agents v2

An independent Rust-backed SDK implementation. Nothing under `src/mz_agents/`
is imported by either v2 adapter. The existing SDK, runtime, package metadata,
and entry points remain unchanged.

V2 uses **runtime protocol version 1**. The `v2` name identifies the new SDK
implementation, not a new wire protocol. A workflow still receives a snapshot,
replays from the top, and emits reads, calls, approvals, effects, children and
completed scopes.

## Layout

```text
crates/core/       Deterministic semantics; no interpreter, database, HTTP or async runtime
crates/python/     PyO3 binding: Invocation and stateless protocol functions
crates/node/       Node-API binding: the same two entry points
python/            mz_agents_v2: decorators, Pydantic conversion, awaitables, ASGI
typescript/       @mz-agents/sdk-v2: codecs, lazy thenables, Node HTTP
tests/traces.json Shared execution traces, run through all three implementations
```

The core owns snapshot presence/absence, ordered reads, scope attribution,
canonicalization, identities, deadline carry-forward, emissions, effect reissue,
compensation identities, step generations, checkpoint replay, ordered groups,
manifest view merging and virtual workflows, failure classification, and
cross-message verification. Python and TypeScript own user function execution,
native schema/model inspection, value conversion, and exception presentation.

## Build and check

From the repository root, with Rust, Node 22+, and the repository's Python 3.13+
environment available:

```sh
cargo fetch --manifest-path v2/Cargo.toml
npm ci --prefix v2/typescript
.venv/bin/python v2/build.py
.venv/bin/python v2/check.py
```

`build.py` builds both bindings and places ignored local binaries in the two
adapter packages. It selects the exact Python interpreter running the script.
`check.py` runs Rust tests and Clippy, Python lint/format/complexity checks,
Python adapter tests, and TypeScript compilation and tests. There is no database
requirement for the v2 suite. Some Python compatibility tests also read the
existing SDK and its fixtures as an oracle.

The Python package has its own wheel configuration. With maturin installed:

```sh
cd v2/python
maturin build --release
```

The npm package includes its compiled JavaScript, type declarations and native
`core.node` binary. Build that binary for each target platform before packaging.
The local build is a development build for the current machine; prebuilt wheel
and npm release matrices are not configured here. Browser/edge Wasm bindings
are not included. They can wrap `mz-agents-core` without changing its semantics.

## Python

```python
from mz_agents_v2 import Ctx, Endpoint, Workflow, serve

wf = Workflow("summarize")


@wf.step
async def choose(ctx: Ctx, text: str) -> str:
    return await ctx.model(text, output=str)


@wf.run
async def body(ctx: Ctx, text: str) -> str:
    return await ctx.step(choose, text)


endpoint = Endpoint([wf], code_version="example-v2")
# serve(endpoint)  # Explicitly starts the HTTP service.
```

After the local build, set `PYTHONPATH=v2/python` to import the package without
installing it. `endpoint.manifest()` and `endpoint.invoke(request)` are usable
without starting a server. `invoke` accepts a dictionary or lossless JSON text.
Use `mz_agents_v2.values.dumps` when serializing responses containing `Decimal`.

## TypeScript

```typescript
import { Endpoint, Workflow } from "@mz-agents/sdk-v2";

const wf = new Workflow("summarize");
const choose = wf.step("choose", async (ctx, text: string) =>
  await ctx.model(text)
);
wf.run(async (ctx, input) => await ctx.step(choose, [input as string]));

const endpoint = new Endpoint([wf], { codeVersion: "example-v2" });
// serve(endpoint);  // Explicitly starts the HTTP service.
```

TypeScript uses codecs (`{ schema, parse }`) for validation and native result
construction. Supply a codec wherever a Python annotation would select a model.
`raw` leaves values unvalidated. Example:

```typescript
const text = {
  schema: { type: "string" },
  parse(value: unknown): string {
    if (typeof value !== "string") throw new TypeError("Expected text");
    return value;
  },
};
// await ctx.model("hello", { output: text });
```

## Operations and boundary rules

Both adapters expose reads, model/tool calls, approvals, effects, children,
steps, `all`, `first`, sleeps, signals, predicates with deadlines, events,
`each`, `loop`, `keep_open` / `keepOpen`, manual undo, and logs. Registration
supports hold checks, automatic undo workflows, and revisit handlers. Revisit
handlers currently receive the protocol input object directly. Budgets are
protocol declaration dictionaries plus a native value callback.

Durations in TypeScript are explicitly named integer milliseconds; Python uses
`timedelta` and aware `datetime`. Python uses `ctx.first(..., name="pick")`;
TypeScript uses `ctx.first(...).named("pick")`. Prefer `stop()` to end a
checkpointed `loop`; iterate `each` to completion.

- Pending operations are lazy; `act` declares immediately and can be left
  unawaited. Other pending operations must be awaited.
- Use `ctx.all` and `ctx.first` to compose SDK waits. Do not use ordinary
  `Promise.all` or `asyncio.gather` around workflow operations: the host scope
  stack and ordered selection belong to the core.
- Workflow bodies and steps must be deterministic and perform no external I/O.
  Python rejects a coroutine that yields outside the SDK. TypeScript cannot
  prevent arbitrary JavaScript promises or side effects; this is a programming
  contract. Action/tool bodies are the place for I/O.
- Catching an SDK suspension cannot make a round finish successfully: adapters
  retain the control outcome for the current callback boundary. This does not
  undo arbitrary side effects performed by user code after a catch.
- JSON text crosses both FFI boundaries. Python preserves fractional numbers as
  `Decimal`. TypeScript preserves fractions/exponents as `Decimal`
  (`LosslessNumber`) and large integer literals as `bigint`. Use the package's
  `loads`/`dumps`; do not pass protocol text through `JSON.parse` first.
- Stored decimals remain JSON numbers. Decimal values supplied to an identity
  become strings, matching the existing protocol conventions. Rust owns JCS,
  numeric rejection rules, default omission for action identities, and hashes.
- Native errors carry a stable kind and structured data. A successful action
  whose result cannot serialize still returns `ok` with `null`, preventing a
  retry of an action that already ran.

V2 does not replace the existing `Client`, `Simulation`, developer CLI, or
OpenTelemetry integration. It does not yet expose the existing `Changes` lint
API. The existing runtime still independently verifies invocation responses;
the new Rust verifier is also callable through the stateless binding.

## Core command boundary

Each binding wraps an owned `Invocation(request_json, manifest_json)` and a
`dispatch(command_json)` method. No native user callback is held by Rust.
Stateless operations use `protocol(command_json)`.

Evaluation outcomes are explicit:

```text
ready(value)       A value, including JSON null
needs(keys)        Unknown snapshot keys; retry at the same read_at
waiting(keys)      Known premises on which the workflow suspends
failed(error)      A structured domain/user error
execute(token)    The adapter must run a user callback or ordered group
next(index)       The ordered group requests its next child
```

Steps use `begin_step` / `complete_step`; the latter receives the callback's
outcome and always restores the parent scope. Groups use `begin_group` /
`advance_group`: Rust owns `all` precedence, argument-ordered `first`, and
sequential undo. Iteration cursors use `begin_each` or `begin_loop`, then
`next_iteration` / `close_iteration`. Tokens are local to one round and cannot
close an unrelated scope. `stop` records the final control outcome; `finish`
assembles the protocol response and permanently closes the invocation.

Keep business rules in these commands. New adapters should supply values,
execute callbacks when requested, and translate outcomes—not derive identities
or inspect seals themselves.
