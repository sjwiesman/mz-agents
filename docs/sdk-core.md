# The SDK core and language bindings

A worker has two parts. The [core](../packages/core/src/mz_workflows_core/) decides what each request of the user's code means, in what order facts leave and how each call ends. A binding runs the user's code, converts its types and owns the socket. The core works on plain data, so another implementation can replace it without a change to the runtime.

Read this to write an SDK in another language or to replace the Python core. The [protocol](protocol.md) defines the messages, the [contracts](contracts.md) define values and the artifact, and the [conformance vectors](conformance.md) pin the behavior. The project is alpha software, so names can change. The vectors change with them.

## Who owns what

| Part | Owns | Never has |
| --- | --- | --- |
| [Contracts](../packages/contracts/) | Messages, canonical JSON, schemas, identities, checks of an artifact and of rules | User types, engine state |
| [Core](../packages/core/) | Call stack, order of facts, grants, remembered answers, waits, suspension, the decisions of loops, sagas and agents, the choice of a provider's handler and the meaning of how it ends | Callbacks, I/O, a clock, user types, credentials |
| Binding, such as [the Python SDK](../src/mz_workflows/) | Declarations, user code, native types, policies, running handlers and their timeouts, the socket | Any say in whether evidence is valid |
| [Runtime](../packages/runtime/) | Database, pinned reads, validation of facts, compilation of rules, worker slots | The SDK, the core, user code |
| [DDIR program](../packages/runtime/src/mz_workflows_runtime/ddp/) | Work selection, validity, admission, balances, operations | Application code |

**DDIR is authoritative.** The core reports what happened under one assignment. It cannot publish a result or authorize an effect.

| Package | Depends on |
| --- | --- |
| `mz-workflows-contracts` | protobuf |
| `mz-workflows-core` | Contracts |
| `mz-workflows-runtime` | Contracts, psycopg, websockets |
| `mz-workflows` | Contracts, core, protobuf, pydantic, greenlet, websockets |

[A test](../tests/test_packages.py) checks these imports, and that the runtime imports no module that loads code. `scripts/check_wheels.sh` checks each wheel in an environment of its own.

## Entry points

Each entry point takes and returns text, numbers, protobuf messages or records of these.

| Machine | Start with | Commands |
| --- | --- | --- |
| [`Invocation`](../packages/core/src/mz_workflows_core/invocation.py) | The declarations by name, `fn`, `args`, `read_at`, `budget`. `root` is the first event | See below |
| [`Walk`](../packages/core/src/mz_workflows_core/loops.py) | State, inputs, and the first position and width of a range | `next`, `resume` |
| [`Saga`](../packages/core/src/mz_workflows_core/saga.py) | Nothing | `next`, `committed`, `reversed` |
| [`Conversation`](../packages/core/src/mz_workflows_core/agent.py) | Limits and the state of a run | `next`, `request`, `replied`, `unanswered`, `accepted`, `rejected`, `propose`, `used` |

`Invocation` has these commands.

| Purpose | Commands |
| --- | --- |
| Transport | `take`, `receive`, `close` |
| Read and call | `read`, `call`, `clock`, `sleep` |
| Request | `authorize`, `claim`, `declare`, `compensate`, `observe`, `recall`, `questions`, `wait`, `answer` |
| Tool of an agent | `enter_tool`, `leave_tool` |
| End a call | `complete`, `decide`, `pause`, `suspend`, `stopped` |

Its [events](../packages/core/src/mz_workflows_core/events.py) are `Enter`, `Row`, `Returned`, `Answered`, `Refused`, `Unknown`, `Left`, `Blocked` and `Finished`.

[Provider calls](../packages/core/src/mz_workflows_core/provider.py) need no machine. `assigned` reads the frame that starts a job, `command` chooses the handler and `outcome` turns the end of a handler into a message.

Three rules drive an `Invocation`.

1. **Only `read`, `call`, `wait` and `leave_tool` can return no event.** The runtime then has to answer. Send every batch that `take` gives and pass the reply to the last one to `receive`.
2. **After any other result, send what `take` gives.** No reply comes. Facts can stay staged until a later command.
3. **After `Blocked`, or once `sleep` or `pause` returns true, unwind the user's code and call `suspend`.** The core refuses everything else for that call. User code can catch what the binding unwinds it with, so check `stopped` before each use of its context.

Calls and handles share one sequence of numbers that is valid for one invocation. The ID of a declaration on the wire is the ordinal of its fact, which is a different number.

## Traces

The first trace is a case in [invocation.json](../tests/conformance/invocation.json). `support` asks `quote` the same question twice.

| Command | Returns | Batch to send |
| --- | --- | --- |
| Start with `support` and `{}` | `Enter(1, "support", "{}")` | |
| `call(1, "quote", '["pen",2]')` | Nothing | First 1: `lookup` |
| `receive(found)` with a reference and no result | `Enter(2, "quote", '["pen",2]')` | |
| `complete(2, '"4.00"')` | `Returned('"4.00"')` for call 1 | |
| `call(1, "quote", '["pen",2]')` | `Returned('"4.00"')` | |
| `complete(1, '"8.00"')` | `Finished(4)` | First 2: `end`, `repeat`, `end` |

The binding then sends `Finish(count=4)`. The answer to the second call comes from memory, and the `repeat` tells DDIR about it.

The second trace waits for an action that has not run yet.

| Command | Returns | Batch to send |
| --- | --- | --- |
| Start with `support` and `{}` | `Enter(1, …)` | |
| `declare(1, "purchase", "commit", target)` | Handle 2 | |
| `wait(1, [2], [])` | Nothing | First 1: `declare`, `fetch` with `effects: [1]` |
| `receive(values)` with one empty answer | `Blocked` | |
| `suspend(1)` | `Finished(3)` | First 3: `end` with `suspended` |

The invocation is over, and nothing of it stays in the worker. DDIR assigns the action as separate work, possibly to another worker. Once its receipt is visible, a new `Invoke` runs `support` from the top. The same `wait` then returns `Answered`.

An `Enter` from `receive` is a nested call. The command that ends it returns the event of its caller. If a child is suspended, that event is `Blocked`, and the caller has to unwind too.

## Write a binding

### Register and build

1. Collect the declarations into an [`Application`](../proto/mz_workflows_contracts/application.proto). Sort each list of declarations and names by code point.
2. Describe each type with a [`Schema`](../proto/mz_workflows_contracts/schema.proto).
3. Check it as `check_application` does, encode it deterministically and write the bytes. Their SHA-256 is the ID.
4. Keep a table from each name to its function, handler, policy and native types. The artifact has none of these.

`mz-workflows install` takes the file from any SDK. It checks the artifact again.

A loop, a saga and an agent are not declarations of the contract. The Python SDK builds them from ordinary ones.

| Python | In the artifact |
| --- | --- |
| [Loop](../src/mz_workflows/sdk/loops.py) `climb` | A compute `climb` from `[position, state, inputs]`, and a compute `climb$range` from `[first, width, state, inputs]` that can call both. State and inputs are JSON text. Both return `[stopped, position, state]` |
| [Saga](../src/mz_workflows/saga.py) | A workflow, and for each action an inverse named `action$compensate` |
| [Agent](../src/mz_workflows/agents/agent.py) `buyer` | A loop with the step `buyer$turn`, inside a compute or workflow `buyer`. The model is an observable |

[generated.json](../tests/conformance/generated.json) has the names, kinds, grants and references of one example of each.

### Serve

1. Prepare providers, so that a missing credential fails early. Then connect to `/connect` and send `Hello` with the protocol version and the ID of the artifact.
2. Take one request at a time and read it with `assigned`. Echo its `id` and `assignment` in every message. Check both in each reply, because the core does not see them.
3. For `invoke`, drive an `Invocation` with `read_at` set to the epoch of the assignment. Send its batches and then `finish`. Send `failure` if user code fails.
4. For `act`, `observe` and `inquire`, [call the provider](#call-providers) and send one `outcome`.

A slot lasts for one connection. There is no reconnection and no message that cancels work.

### Run user code

The core never calls back. For each `Enter` the binding looks up the function, decodes the arguments and runs it. A read has to wait for the socket in the middle of user code. Python uses a greenlet, so that `ctx.read` needs no `await`. Another language can use a thread, a coroutine or an async read.

The binding also has these duties, in the order in which the Python SDK carries them out.

- **Resolve objects to names** and reject those of another application. The core sees names only.
- **Evaluate policies.** For an action, call `authorize`, encode the target, call `claim`, and evaluate the rules and call `declare` only if `claim` returns nothing. For observations, call `questions`, evaluate the rules of each in that order and pass them to `wait`. Evaluate a policy on the decoded wire value, because user code can change its own objects.
- **Encode before a command and decode after an event.** The core does not check a value against its schema.
- **Turn `Refused` and `Unknown` into errors of the language.** Keep them apart, so that a fallback for a refusal does not run after an unknown outcome. If the error for an unknown outcome leaves the function, call `pause` and then `suspend`.

### Call providers

1. `command(names, frame)` returns the kind of handler, its name, its timeout and the values it takes.
2. The binding decodes the values, runs the handler within the timeout and describes the end as one event.
3. `outcome(kind, event)` returns the message to send.

| Kind | Chosen for | Values |
| --- | --- | --- |
| `apply` | An `act` with a target and no previous one | Target |
| `update` | An `act` with a target and a previous one | Receipt, target |
| `undo` | An `act` without a target | Receipt |
| `lookup` | An `inquire`, whatever the original request was | Target |
| `observe` | An `observe` | Arguments |

An inverse is applied like any action. Its target has the text fields `operation`, `target` and `receipt`. The binding unpacks them and calls the compensate handler, or undo if there is none.

| Event | An action hears | An observable hears |
| --- | --- | --- |
| `Returned` | `result` | `result` |
| `Raised` with the refusal of its kind, `effect_failed` or `observation_failed` | `refusal` | `refusal` |
| `Raised` with `unknown` or without a meaning, or `TimedOut` | `unknown` | `unknown`, which stops the runtime |
| `Raised` with `retryable` | `retryable`, which stops the runtime. For a lookup it is `unknown` | `retryable`, which stops the runtime |
| `Invalid`, a value of the wrong type | `unknown` | An error and no outcome, so the worker stops |
| `Returned` or `Invalid` with a usage outside 0 to 10^15 | `unknown` without a usage | An error and no outcome, so the worker stops |

**When in doubt, an action is `unknown`.** A refusal promises that nothing happened, so a binding gives that meaning only to the error that its handlers raise for it. A lookup that ends in `unknown` is asked again. Leave out the usage if the provider reported none, because zero gives back the whole estimate. An action with an invalid usage may have happened, so it is `unknown` and the estimate stays. Report a usage that is not a whole number as -1, which has the same effect. A lookup ignores any usage, because the original call settled it. An observation changes nothing, so an invalid one is a plain error.

## Artifact and worker identity

- **The ID of the artifact names the declarations.** It covers schemas, grants, limits, timeouts, versions and the `settings` of a loop or agent. It does not cover the code of functions, policies, handlers or prompts. Two workers with the same declarations and different code both pass the handshake, so change `build` with every change to the code.
- **The ID is not a credential.** Anyone who can reach the port and knows it can take a slot.
- **A worker has no identity of its own.** The runtime gives its connection a slot, and `(slot, epoch)` names one assignment. Owners, operations and resources belong to the application, and any worker can take the next step of any of them.
- **Languages can share an artifact only if they serve the same bytes.** The `settings` of a Python loop or agent contain schemas that Pydantic generated. A binding that builds its own artifact installs its own application.

## Values and types

The [contracts](contracts.md#values) define the one text of each value. These points need care in another language.

- **Text is the identity.** The core and DDIR compare arguments, targets and results as text. A different spelling is a different question.
- **Source rows are not canonical.** `Values.payload` of a view and the `args` of a workflow or decision are as Materialize wrote them. They can have spaces, `1` for a number and a timestamp with another offset. Parse them by the row's schema. Encode a value again before it becomes an argument or target. Results of other workflows and decisions are canonical.
- **Floats need their own writer.** Common libraries write `1e-5` and `1e16`, and the contract has `1e-05` and `1e+16`. `1` and `1.0` differ, so a parser has to keep them apart.
- **Integers have 64 bits.** A language whose numbers are doubles needs another type for them.
- **Text length counts code points**, and object keys sort by code point. That is the order of UTF-8 bytes and not of UTF-16.
- **A schema is structural.** It has no patterns, no multiples, no bounds on numbers or decimals and no optional fields. The binding enforces the first three and always writes every field. A union does not say which option matched.
- **Absence has a meaning.** A row without a payload is missing, and the payload `null` is a value. An answer without a terminal is pending. Rules that are absent and rules that are empty differ, as do absent and zero usage. Keep the presence of each optional field and oneof.

| Limit | Value | Who enforces it |
| --- | --- | --- |
| Frame | 8 MiB | Both ends of the socket |
| Batch | 64 facts, or about 64 KiB unless one fact is larger | Core. The runtime checks the count |
| Facts of an invocation | 262,144 | Core and runtime |
| New calls of an invocation | 128 by default, at most 1,024 | The core counts, and the binding checks the option |
| Depth of calls | 512 | Runtime |
| Members of a wait | 4,096 | Runtime |
| Remembered reads and answers | 128 each for a call | Core. A smaller number is valid |
| Nesting of a value | 100 levels | Contracts |

## Errors and invalid messages

| Kind | Meaning | What the binding does |
| --- | --- | --- |
| Protocol | A command or message breaks the protocol, a function is unknown or a function lacks a grant | Ends the invocation |
| Contract | A value or declaration breaks the contract | Ends the build or the invocation |
| Declined | A tool asked for something that its run cannot have | Tells the model, and the run goes on |
| Limit | The limits of an agent are invalid | Fails at registration |

A command that the core refuses for a missing grant stages nothing. **An error from `receive` closes the invocation**, because the core and the runtime can then disagree about the stack. The core drops staged facts, and every later command raises the same error, even if user code catches the first one. The binding unwinds the user's code and sends `failure`.

A `found` needs a reference with an `occurrence`, because later facts name the call by it. The one exception is a sealed answer, which nothing refers to again. It needs a result and is valid only for a call with `freeze`.

The runtime checks every message. It checks the sequence, the grants, each value against its schema and the shape of the rules. DDIR checks the call tree, the waits and the reason for each suspension. An invalid stream stops the runtime before the invocation publishes anything. A `failure` stops it too, because an exception in user code has no retry.

## Lifetime and cancellation

A native core needs these rules behind any boundary. The Python core follows them except where noted.

- **One owner.** A machine belongs to one job and has no locks. Commands do not overlap. Separate invocations share only the declarations, which do not change.
- **Copies at the boundary.** The host keeps user objects, closures, sockets and credentials. The core keeps text, messages and numbers. Neither holds a reference to memory of the other after a command returns. Python shares some objects for speed, such as the effects of a tool and the state of a `Conversation`, so do not rely on seeing a change through them.
- **An invocation ends with `Finished`, `close` or an error from `receive`.** `close` drops staged facts and refuses every later command. Call it before user code unwinds after an error or a cancellation, so that cleanup cannot send anything. The first error stands.
- **Suspension is not cancellation.** It is a normal end. Nothing of the call survives in the worker, and cleanup in user code runs.
- **Errors are data.** A native error must not unwind through the frames of another language, and an exception of the host must not pass through the core.
- **Cancellation reaches the worker as a closed socket.** The runtime allows 30 seconds by default for an evaluation, and for a provider at least 5 seconds beyond the longest declared timeout. The binding applies the timeout of a handler itself. A provider call that has started can still take effect after the socket closes. Nobody sends it again.
- **A disconnected worker is not replaced.** An idle one loses its slot. One with an open assignment stops the runtime.

## Trust

Run workers that you trust. The checks above catch mistakes in a binding. They cannot catch these.

| Assumption | If it does not hold |
| --- | --- |
| User code is deterministic and does I/O only in handlers | A saved answer differs from what a new run would give |
| Rules are what the policy yields | A request takes the wrong amounts. The runtime only sees that the rules are well formed |
| A refusal is definitive, and a receipt is real | An effect can happen twice or not at all |
| The code belongs to the `build` | Answers of two versions mix |
| The worker enforces the grants of each tool and the limits of an agent | A tool can use everything that its step lists. The runtime sees only the step |

## Check an implementation

```sh
bash scripts/check_vectors.sh
uv run pytest -q tests/test_packages.py tests/contracts tests/core tests/protocol tests/sdk
bash scripts/check_wheels.sh
eval "$(bash scripts/build_ddir.sh --release)"
MZ_REQUIRED=1 bash scripts/check_standalone.sh
```

The first command replays the vectors against the Python core, including the [cases for provider calls](../tests/core/provider.json), and compares the [generated declarations](../tests/conformance/generated.json) with those of the Python SDK. A port reads the same files with [its own loop](conformance.md#porting-to-rust). The last command needs Materialize. It runs [a worker](../tests/conformance/standalone/check.py) that knows only the protobuf messages. That worker is the smallest example of the wire side of a binding, and it has no core.

The vectors do not cover the socket, unwinding, running a handler, policies as code, the errors of registration or the conversion of native types. A new binding needs its own tests for these. [test_worker.py](../tests/sdk/test_worker.py) shows the cases for unwinding.

## Limits and open decisions

A replacement for the Python core has to settle these points. None of them changes the protocol.

- **Form of the boundary.** Nothing here fixes calling conventions, memory layout, packaging or how messages are passed.
- **Order of the commands of `Conversation`.** `Invocation`, `Walk` and `Saga` reject a command at the wrong time. `Conversation` relies on the binding.
- **State of an agent.** The core defines its fields, and Pydantic writes it as the state of a loop. The core has no encoding of its own for it.
- **Building loops, sagas and agents.** Only the Python SDK turns them into declarations. [generated.json](../tests/conformance/generated.json) fixes the graph for another SDK, but not the schemas or the text of `settings`.
- **Text for the model.** The core has some of the messages that a model reads. Those for invalid arguments and failed tools are in [the Python SDK](../src/mz_workflows/agents/tools.py). They are part of the next request, so a different text asks the model again.
