# The SDK core and language bindings

Every SDK runs the same [Rust core](../sdk-core/README.md). The core decides what each request of the user's code means, in what order facts leave and how each call ends. A binding, also called a host, runs the user's code, converts its types and owns the socket.

Read this to write a binding or to change one. To compare what the SDKs offer to an application, see [SDK parity](sdk-parity.md). The [host operations](../sdk-core/proto/README.md) define each message between a host and the core. The [C sample](../sdk-core/example-c/README.md) drives one recorded job without a socket. The [protocol](protocol.md) defines the frames that the host passes through as bytes, and the [contracts](contracts.md) define values and the artifact. The project is alpha software, so names can change.

## Which code runs

| Host | Reaches the core through | Use |
| --- | --- | --- |
| [Python SDK](../src/mz_workflows/), `mz_workflows` | The PyO3 extension in [`mz-workflows-host`](../sdk-core/python/README.md) | Python applications. Its API is async |
| [Java SDK](../sdk-java/README.md), `com.materialize:workflows` | The [C ABI](../sdk-core/ffi/include/mz_sdk_ffi.h), with the Foreign Function and Memory API of JDK 27 | Java applications |
| [TypeScript SDK](../sdk-typescript/README.md), `@materialize/workflows` | The same ABI in a Wasm module without imports | TypeScript applications on Node 24.2 or later. Its API is async |
| [Wasm test driver](../sdk-core/tests/wasm_host.mjs) | The same module | Comparisons of native and Wasm |

[Rust](../sdk-core/core/) defines worker behavior for every SDK. [Conformance tests](conformance.md) check its native and Wasm builds against fixed examples and wire traces.

## Who owns what

| Part | Owns | Never has |
| --- | --- | --- |
| Core | Checks and encoding of the artifact, call stack, order of facts, grants, remembered answers, waits, suspension, normalized rules, the plans of loops, sagas and agents, the choice of a provider's handler and the meaning of how it ends, what a model hears after a tool, the requests and responses of Claude and OpenAI | Callbacks, I/O, a clock, native types, credentials |
| Host | Declarations, user code, native types, evaluation of policies, handlers and their timeouts, HTTP calls to models with their retries, the JSON Schemas that a model reads, the socket | Any say in whether evidence is valid |
| [Runtime](../packages/runtime/) | Database, pinned reads, validation of facts, compilation of rules, worker slots | The SDK, the core, user code |
| [DDIR program](../packages/runtime/src/mz_workflows_runtime/ddp/) | Work selection, validity, admission, balances, operations | Application code |

**DDIR is authoritative.** The core reports what happened under one assignment. It cannot publish a result or authorize an effect. The runtime validates artifacts, rules and facts with code of its own.

| Package | Depends on |
| --- | --- |
| `mz-workflows-contracts` | protobuf |
| `mz-workflows-runtime` | Contracts, psycopg, websockets |
| `mz-workflows-host` | Contracts, protobuf. It contains the Rust core |
| `mz-workflows` | `mz-workflows-host`, contracts, protobuf, pydantic, greenlet, websockets |

[A test](../tests/test_packages.py) checks these imports. `scripts/check_wheels.sh` checks each wheel in an environment of its own.

## Write a binding

You need [the C header](../sdk-core/ffi/include/mz_sdk_ffi.h), [host.proto](../sdk-core/proto/host.proto) and a protobuf library. Generate the messages as the [host operations](../sdk-core/proto/README.md#generate) show, or load a descriptor at run time. The build of the TypeScript SDK [writes one](../sdk-typescript/scripts/assets.mjs) from the `.proto` files. A binding needs no change to the core or the runtime.

Load the native library if your language can call C. Use the Wasm module if it has a Wasm engine and you want one file for every platform. Both have the same functions and give the same answers. For Python, use the PyO3 extension.

### 1. Load the library

1. Compare `mz_abi_version()` with `MZ_ABI_VERSION` before any other call.
2. Copy each output and release it with `mz_free`. The library keeps no pointer to an input.
3. Never overlap two calls on one session, including `mz_close`. Different sessions are independent.
4. After `MZ_PANICKED` from a session, only `mz_close` is useful. After a trap in Wasm, discard the instance.
5. In Wasm, allocate the arguments with `mz_alloc` and make a new view of the memory after every call, because a call can grow it.

An invalid artifact or a refused operation is an ordinary output with `MZ_OK`. Another status means a bad argument or a panic.

### 2. Build or load the artifact

A first binding can open an artifact that another SDK built, and add declarations later.

1. Describe the declarations as an [`Application`](../proto/mz_workflows_contracts/application.proto) and call `mz_build`. For loops, sagas, models and agents fill an [`Expansion`](../sdk-core/proto/expansion.proto) and call `mz_expand`.
2. Write the artifact in the result to a file. `mz-workflows install` takes it from any SDK and checks it again.
3. Keep a table from each name to its function, handlers, policy and native types. The artifact has none of these.
4. Before you connect, check that the table has everything that the artifact names.

### 3. Drive a session

1. Open the artifact with `mz_open` and name the language and the code with `introduce`. Connect to `/connect` and send the frames of that output, which replace those of `mz_open`.
2. After each output, send all `frames` in order. Then do what `transfer` says. The [table of transfers](../sdk-core/proto/README.md#drive-a-session) has the next input for each.
3. Pass each binary message to the core whole, as `Input.frame`. Accept messages up to 8 MiB.
4. Return from the native call before you run a callback or wait for anything. The core never calls the host.
5. Take the frame of `leave` before the first job. When the user stops the worker, send it once between two other messages and go on. The runtime closes the connection normally when the last job is done.
6. Close the session once, on every path.

A session runs one job at a time. For parallel work open more sessions and give all of them [one connection](../sdk-core/proto/README.md#share-a-connection). A slot lasts for one worker, and there is no reconnection.

### 4. Run user code

- **Keep the caller suspended while it waits.** A read has to wait for a frame in the middle of user code. The Python SDK uses a greenlet, Java blocks the thread of the worker, and a TypeScript function awaits a promise.
- **Resolve objects to names** and reject those of another application. The core sees names only.
- **Encode before an operation and decode after an answer.** The core checks the targets of actions, the arguments of observables and the values of providers against their schemas. It leaves the arguments and results of functions to the runtime.
- **Evaluate a policy on a fresh decoding** of the payload in `RunPolicy`, because user code can change its own objects.
- **Keep refused and unknown apart.** They are different errors, so that a fallback for a refusal does not run after an unknown outcome. If the error for an unknown outcome leaves the function, send `pause`.
- **Unwind when the core says so.** After `Unwind`, raise something that ordinary handlers do not catch, let the cleanup run and send `unwound`. User code can catch it anyway. The core then rejects each further request with `CODE_STOPPED`, and the host unwinds again.
- **Abort before you unwind after an error or a cancellation**, so that cleanup cannot ask for more work.

### Write values

`mz_value` works on one JSON value outside a session, so a binding does not have to write canonical JSON on its own. The PyO3 extension calls it `value`.

| Operation | Takes | Gives |
| --- | --- | --- |
| `canonicalize` | JSON text in any spelling | The canonical text |
| `validate` | Canonical text and a schema | The same text, or an error |
| `identify` | A target, its schema and its identity | The key of the action |

Keep the type while you write the text. If the host turns `1.0` into `1` or rounds a large integer first, the core cannot tell. For this reason `t.integer` in the TypeScript SDK refuses an integer that a JavaScript number cannot hold safely, and `t.bigint` covers all 64 bits.

### Call providers

`RunProvider` names the handler and has its timeout and values. The host decodes them, runs the handler, enforces the timeout and sends one `provider_result`.

| Kind | Chosen for | Values |
| --- | --- | --- |
| `APPLY` | An `act` with a target and no previous one | Target |
| `UPDATE` | An `act` with a target and a previous one | Receipt, target |
| `UNDO` | An `act` without a target | Receipt |
| `LOOKUP` | An `inquire`, whatever the original request was | Target |
| `OBSERVE` | An `observe` | Arguments |

An inverse is applied like any action. Its target has the text fields `operation`, `target` and `receipt`. The host unpacks them and calls the compensate handler.

| Event | An action hears | An observable hears |
| --- | --- | --- |
| `returned` | `result` | `result` |
| `refusal` | `refusal` | `refusal` |
| `unknown`, `timed_out` or `failed` | `unknown` | `unknown`, and the runtime asks again later |
| `retryable` | `retryable`, and the runtime sends it again later. For a lookup it is `unknown` | `retryable`, and the runtime asks again later |
| `invalid`, or a value that does not match the schema | `unknown` | The session closes with a failure |
| `returned` or `invalid` with a usage outside 0 to 10^15 | `unknown` without a usage | The session closes with a failure |

**When in doubt, an action is `unknown`.** A refusal promises that nothing happened, so give that meaning only to the error that handlers raise for it. Leave out the usage if the provider reported none, because zero gives back the whole estimate. Report a usage that is not a whole number as -1. A lookup ignores any usage, because the original call settled it.

### Loops, sagas and agents

`mz_plan` decides the next step of a loop, saga or agent. It takes a JSON snapshot and one event, and keeps nothing between calls. The host carries out each step with ordinary session operations. The [planning events](../sdk-core/proto/README.md#loops-sagas-and-agents) have the format. A binding can leave these out until it needs them.

| Declared | In the artifact |
| --- | --- |
| Loop `climb` | A compute `climb` from `[position, state, inputs]`, and a compute `climb$range` from `[first, width, state, inputs]` that can call both. State and inputs are JSON text. Both return `[stopped, position, state]` |
| Saga | A workflow, and for each action an inverse named `action$compensate` |
| Agent `buyer` | A loop with the step `buyer$turn`, inside a compute or workflow `buyer`. The model is an observable |

[generated.json](../tests/conformance/generated.json) has the names, kinds, grants and references of one example of each.

### Tools

1. Send `EnterTool` before the code of a tool runs. The core then allows only the grants that the artifact lists for that tool.
2. Run the tool with the same operations as any function.
3. Send `LeaveTool`. The core first waits for what the tool asked for and did not await, and then returns those outcomes.
4. Report how the tool ended with the `used` event. The core writes what the model hears, including the warning after an unknown outcome.

Send the type name of an unexpected exception and never its message. The [fields of `used`](../sdk-core/proto/README.md#loops-sagas-and-agents) cover every way a tool can end.

### Call a model

The `model` machine of `mz_plan` covers Claude and OpenAI. It writes the body of a request, reads the response, and gives the version, the usage and an upper bound on the tokens. It says for each HTTP status whether another try can help. The host has the key, sends the body, waits between tries and enforces the timeout. [Ask a provider](../sdk-core/proto/README.md#ask-a-provider) has the events.

[anthropic.py](../src/mz_workflows/agents/anthropic.py) uses the provider's own client, and [ProviderClient.java](../sdk-java/api/com/materialize/workflows/ProviderClient.java) sends the body over HTTP. For any other provider, the host writes the whole adapter.

## Check a binding

These need no database. The Java checks need JDK 27, Maven and protoc.

```sh
cargo build --manifest-path sdk-core/Cargo.toml --locked --release --workspace
sh sdk-core/example-c/test.sh
uv run --locked pytest -q sdk-core/python/tests tests/sdk tests/test_packages.py
sdk-java/test.sh
uv run --locked python -m tests.conformance.embedded.check --stage recorded python java
uv run --locked python -m tests.conformance.embedded.paired
uv run --locked python -m tests.conformance.embedded.providers
```

The last three run workers as processes and compare their frames. There `python` is the `mz_workflows` SDK. For a new language, first replay the nested call and the missing receipt of [traces.json](../tests/protocol/traces.json). Then give it a worker command like those in [the embedded checks](../tests/conformance/embedded/README.md#what-a-worker-command-does), and run it beside an existing worker. The TypeScript worker is named `wasm` in these checks. [Build the Wasm module](../sdk-core/README.md#build-for-wasm) and run

```sh
npm ci --prefix sdk-typescript --ignore-scripts
npm test --prefix sdk-typescript
uv run --locked python -m tests.conformance.embedded.check --stage recorded wasm
```

[The checks of the core](../sdk-core/README.md#check-a-change) compare native and Wasm, and [Conformance vectors](conformance.md) lists what each fixture covers. The live checks need Materialize and a DDIR server. Run one at a time.

```sh
eval "$(bash scripts/build_ddir.sh --release)"
uv run --locked python -m tests.conformance.embedded.check --stage live python java wasm
uv run --locked python -m tests.conformance.embedded.mixed --workers python wasm sdk-java/build/tests/shipping.pb
uv run --locked python -m tests.conformance.embedded.live_plans
uv run --locked python -m tests.conformance.embedded.live_providers
uv run --locked python -m tests.conformance.embedded.agent_workflow
MZ_REQUIRED=1 bash scripts/check_standalone.sh
```

Set `MZ_SECOND_SDK=typescript` to run `paired`, `providers`, `live_plans`, `live_providers` or `agent_workflow` with TypeScript instead of Java. The [guide to these checks](../tests/conformance/embedded/README.md) says what each one covers.

The [standalone worker](../tests/conformance/standalone/check.py) of the last command knows only the protobuf messages. It shows that the runtime needs neither an SDK nor the core.

The vectors do not cover the socket, native types, unwinding or how a handler runs. A binding needs its own tests for these. [test_worker.py](../tests/sdk/test_worker.py) shows the cases for unwinding.

## Limits of the hosts

The core handles every kind of assignment in the protocol. The hosts expose different parts of it.

| Host | Coverage |
| --- | --- |
| `mz_workflows` and Java | Every kind of declaration, including allocations, observables, decisions over a page, agents over a view, and live, priced and windowed pools. [SDK parity](sdk-parity.md) lists the differences |
| TypeScript SDK | The declarations in [its guide](../sdk-typescript/README.md). [SDK parity](sdk-parity.md) compares them with Python and Java |

- **Only the TypeScript SDK runs on Wasm.** The Python and Java SDKs load native libraries.
- **The host interface has no compatibility promise.** The core and its host ship together. The versions of the ABI, the artifact and the protocol are independent.
- **Hosts write some of the text that a model reads.** The core words how a tool ended. The host still describes invalid arguments and names the type of an unexpected exception. These are part of the next request, so another language can ask the model a different question.
- **Generated declarations come from one builder.** All three SDKs use the Rust expander for loops, models, sagas and agents. The hosts still register native callbacks for the resulting names. [A test](../sdk-core/tests/test_expansion.py) compares the async SDK’s declarations with a hand-written expansion request and checks that names of finite nested host types do not affect loop settings.

## Artifact and worker identity

- **The ID of the artifact names the declarations.** It covers schemas, grants, limits, timeouts, versions and the `settings` of a loop or agent. It does not cover the code of functions, policies, handlers or prompts. So change `build` with every change to the code. As a safeguard each worker sends a digest of its handlers with [`introduce`](../sdk-core/proto/README.md#drive-a-session), and the runtime refuses a second digest for the same build and language. Python hashes the source files that define handlers, Java their classes and TypeScript their source text. None of them follows calls into other modules. A deployment can name its code itself, such as by its commit.
- **The ID is not a credential.** Anyone who can reach the port and knows it can take a slot.
- **A worker has no identity of its own.** The runtime gives its connection a slot, and `(slot, epoch)` names one assignment. Owners, operations and resources belong to the application, and any worker can take the next step of any of them.
- **Languages can share an application only if they serve the same bytes.** The core gives equal declarations equal bytes. Schemas come from native types and can differ in a detail, so [compare the exports](../sdk-core/README.md#compare-artifacts-between-languages).

## Values and types

The [contracts](contracts.md#values) define the one text of each value. The host writes the values of its callbacks, so these points need care in another language. [`mz_value`](#write-values) takes over the spelling.

- **Text is the identity.** The core and DDIR compare arguments, targets and results as text. A different spelling is a different question.
- **Source rows are not canonical.** Rows and the arguments of a workflow or decision are as Materialize wrote them. They can have spaces, `1` for a number and a timestamp with another offset. Parse them by the row's schema. Encode a value again before it becomes an argument or target. Results of other workflows and decisions are canonical.
- **Floats have one spelling.** Common libraries write `1e-5` and `1e16`, and the contract has `1e-05` and `1e+16`. `canonicalize` corrects this. `1` and `1.0` differ, so the host has to keep them apart.
- **Integers have 64 bits.** A language whose numbers are doubles needs another type for them.
- **Text length counts code points**, and object keys sort by code point. That is the order of UTF-8 bytes and not of UTF-16.
- **A schema is structural.** It has no patterns, no multiples, no bounds on numbers or decimals and no optional fields. The host enforces the first three and always writes every field. A union does not say which option matched.
- **Absence has a meaning.** After a `read`, a `Resume` without a `value` is a missing row, and the text `null` is a value. A `read` with `required` never resumes without a value. The core ends the call as `missing` and unwinds the host as it does for any wait. Absent and zero usage differ. Keep the presence of each optional field and oneof.

| Limit | Value | Who enforces it |
| --- | --- | --- |
| Frame | 8 MiB | Core, and both ends of the socket |
| Batch | 64 facts, or about 64 KiB unless one fact is larger | Core. The runtime checks the count |
| Facts of an invocation | 262,144 | Core and runtime |
| Handles of an invocation | 262,144 | Core |
| New calls of an invocation | 128 by default, at most 1,024 | Core. The host can set `Input.call_budget` |
| Depth of calls | 512 | Runtime |
| Members of a wait | 4,096 | Core and runtime |
| Remembered reads and answers | 128 each for a call | Core |
| Nesting of a value | 100 levels | Contracts and core |

## Errors

| Transfer | Meaning | What the host does |
| --- | --- | --- |
| `Rejected` | The operation is invalid now, or a function lacks a grant. Nothing changed | Raises an error where the request came from |
| `Rejected` with `CODE_STOPPED` | The callback has to unwind | Unwinds it again |
| `Rejected` with `CODE_DECLINED` | A tool asked for something that its run cannot have | Tells the model, and the run goes on |
| `Closed` | The session is over | Tries to send the last frames, unwinds all callbacks and closes the session |

`mz_build`, `mz_expand`, `mz_rules` and `mz_plan` return an error as data. Branch on codes and never on messages.

The runtime checks every message. It checks the sequence, the grants, each value against its schema and the shape of the rules. DDIR checks the call tree, the waits and the reason for each suspension. An invalid stream publishes nothing. If a message is wrong, the runtime closes the connection and gives the job to another worker. A binding connects again after that.

## Cancellation

- **Suspension is not cancellation.** It is a normal end. Nothing of the call survives in the worker, and cleanup in user code runs. A later assignment runs the function from the top, possibly in another language.
- **Cancellation reaches the worker as a closed socket.** The runtime allows 30 seconds by default for an evaluation, and for a provider at least 5 seconds beyond the longest declared timeout.
- **A provider call that has started can still take effect** after its timeout or after the socket closes. The runtime sends it again only if the action is idempotent, with the same operation ID.
- **A worker can come and go at any time.** Each connection is a new worker to the runtime. The [protocol](protocol.md#when-a-worker-or-its-code-fails) says what happens to the job of a lost one.

## Trust

Run workers that you trust. The checks above catch mistakes in a binding. They cannot catch these.

| Assumption | If it does not hold |
| --- | --- |
| User code is deterministic and does I/O only in handlers | A saved answer differs from what a new run would give |
| Rules are what the policy yields | A request takes the wrong amounts. The runtime only sees that the rules are well formed |
| A refusal is definitive, and a receipt is real | An effect can happen twice or not at all |
| The code belongs to the `build`. The digest catches a changed handler, and not a changed library | Answers of two versions mix |
| The worker enforces the grants of each tool and the limits of an agent | A tool can use everything that its step lists. The runtime sees only the step |
