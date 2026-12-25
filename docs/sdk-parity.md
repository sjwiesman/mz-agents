# Python and Java SDK parity

The [Python SDK](../src/mz_workflows/) and [Java SDK](../sdk-java/api/com/materialize/workflows/) expose the same kinds of declarations and context operations. This page maps each feature to its API and distinguishes live interoperability checks from tests run in one language. [Coverage limits](#what-has-no-mixed-test) list where a shared run still needs testing.

The [Rust core](../sdk-core/README.md) builds the artifact, checks grants, orders facts and plans loops, sagas, agents and provider calls for both. Each host binds callbacks, converts its own types, runs user code and handles I/O. See [how to write a binding](sdk-core.md#write-a-binding).

## How to read the evidence

Sharing work requires identical artifacts, including the JSON schemas supplied to a model. Application code and policy callbacks must also behave the same in every worker. The fingerprint covers declarations only.

| Evidence | What it shows | Tests |
| --- | --- | --- |
| Live | Both languages share the jobs of one application on Materialize and DDIR | [mixed](../tests/conformance/embedded/mixed.py), [live_plans](../tests/conformance/embedded/live_plans.py), [live_providers](../tests/conformance/embedded/live_providers.py), [agent_workflow](../tests/conformance/embedded/agent_workflow.py) |
| Scripted | Both languages build the same artifact and serve it to a scripted runtime, without a database | [paired](../tests/conformance/embedded/paired.py), [providers](../tests/conformance/embedded/providers.py) |
| Separate | Each language has tests of its own, and nothing mixes them | [Java tests](../sdk-java/test/com/materialize/workflows/), [Python SDK tests](../tests/sdk/), [Python protocol tests](../tests/protocol/) |

There are two Python hosts. The production SDK `mz_workflows` is async. `mz_sdk_python` is a [synchronous host](../sdk-core/python/README.md) for conformance checks.

- `providers`, `live_providers` and `agent_workflow` compare Java with the production SDK.
- `mixed` does so with `--async-python`. By default it uses the synchronous host.
- `paired` and `live_plans` use the synchronous host for their examples. They show that Java agrees with the core and the protocol, and they are weaker evidence for the production API.

## Feature map

Both SDKs have each feature in these tables. The last column has the strongest evidence that mixes the languages.

### Declarations

| Feature | Python | Java | Mixed evidence |
| --- | --- | --- | --- |
| View, with live fields and readiness | `app.view`, `Live` | `View`, `@Live`, `readyWhen` | Live for rows and live fields. Readiness is separate |
| Compute | `app.compute` | `Compute` | Live in `mixed` |
| Workflow | `app.workflow` | `Workflow` | Live in `mixed` |
| Decision with rules | `app.decision` | `Decision` | Scripted in `paired` |
| Review, deadline and page | `Review`, `Proposal`, `Page` | `Review`, `Proposal`, `Page` | Separate |
| Action with a lookup | `app.action`, `lookup` | `Action`, `lookup` | Live for the action in `mixed`. Its lookup check uses a scripted runtime |
| Update and undo | `update`, `undo` | `updatable`, `undoable` | Live in `live_providers` |
| Compensation | `compensate` | `compensable` | Live in `live_plans` |
| Allocation | `app.allocation` | `Action.allocation` | Live in `live_providers` and `agent_workflow` |
| Allocation that an action applies | `applied_by` | `appliedBy` | Separate |
| Observable with a version, TTL and timeout | `app.observable` | `Observable` | Live in `live_providers` |
| Loop | `app.loop` | `Loop` | Live in `live_plans` |
| Saga | `app.saga` | `Saga` | Live in `live_plans`. Refused and unknown outcomes are scripted in `paired` |
| Model, tool and agent | `app.model`, `app.tool`, `app.agent` | `Model`, `Tool`, `Agent` | Live in `live_plans` and `agent_workflow` |

### Rules

| Feature | Python | Java | Mixed evidence |
| --- | --- | --- | --- |
| Pool with a fixed limit | `app.pool` | `Pool.fixed` | Live in `mixed` |
| Pool with a live limit and price | `over`, `limit`, `price` | `over`, `limit`, `price` | Live in `live_providers` |
| Pool with a window | `window` | `window` | Live in `live_providers` |
| Reusable pool | `reusable` | `reusable` | Separate |
| Pool that an observable samples | `over` an observable | `Pool.sampled` | Separate |
| Counter | `app.counter` | `Counter` | Live in `live_providers` |
| Conditions that refuse or wait | `require`, `wait_for` | `Rule.require`, `Rule.waitFor` | Live in `live_providers`, where every condition holds. No mixed test makes one refuse or wait |
| Estimate that usage replaces | `Measured` | `Measured` | Live in `live_providers` and `agent_workflow` |
| Place in line | `Place` | `Place` | Declared in the applications of `providers`. No mixed test checks the order of a queue |

[RuleTest](../sdk-java/test/com/materialize/workflows/RuleTest.java) and [DeclarationTest](../sdk-java/test/com/materialize/workflows/DeclarationTest.java) cover the Java declarations. [test_rules](../tests/sdk/test_rules.py) and [test_allocation](../tests/sdk/test_allocation.py) cover Python.

### Inside a function

| Feature | Python | Java | Mixed evidence |
| --- | --- | --- | --- |
| Read a view | `ctx.read` | `ctx.read` | Live in `mixed` |
| Read the result of a workflow | `ctx.read` | `ctx.read` | Live in `live_providers` |
| Read a decision, saga or view agent | `ctx.read` | `ctx.read`, `ctx.readItem` | Separate |
| Call a compute | `ctx.call` | `ctx.call` | Live in `mixed` |
| Ask an observable | `ctx.call` | `ctx.observe` | Live in `live_providers` |
| Keep the first answer of a compute or agent | `ctx.freeze` | `ctx.freeze` | Separate |
| Commit | `ctx.commit` | `ctx.commit` | Live in `mixed` |
| Hold | `ctx.maintain` | `ctx.maintain` | Live in `live_providers` |
| Promote a hold | `promote_after` | `promoteAfter` | The request is checked in `providers` |
| Wait for several effects | `ctx.all` | `ctx.awaitAll` | Separate |
| Sleep and read the time | `ctx.sleep_until`, `ctx.read_at` | `ctx.sleepUntil`, `ctx.readAt` | A timer is scripted in `paired` |
| Tell refused from unknown | `EffectFailed`, `EffectUnknown` | `EffectRefusedException`, `EffectUnknownException` | Scripted in `paired` and `providers` |

[ContextTest](../sdk-java/test/com/materialize/workflows/ContextTest.java), [SessionTest](../sdk-java/test/com/materialize/workflows/SessionTest.java) and [OutputTest](../sdk-java/test/com/materialize/workflows/OutputTest.java) cover Java. [test_worker](../tests/sdk/test_worker.py), [test_actions](../tests/protocol/test_actions.py) and [test_loops](../tests/protocol/test_loops.py) cover Python.

### Agents and models

| Feature | Python | Java | Mixed evidence |
| --- | --- | --- | --- |
| Agent over a view, with a prompt and an account | `over`, `prompt`, `account` | `Agent.over`, `prompt`, `account` | Live in `agent_workflow` |
| Agent that a workflow runs on a case | `case` | `Agent.builder`, `ctx.run` | Live in `live_plans` |
| Tool that changes something | `commit`, `maintain` | `commits`, `maintains` | Live for a hold in `agent_workflow` |
| Tool that only proposes | `Proposed`, `Run.proposed` | `Tool.proposing`, `AgentRun.Answered.proposed` | Live in `live_plans` |
| Limits on turns, calls, proposals and request size | `Limits` | Options of `Agent` | Separate |
| Rules on model turns | `Turn` | `Turn` | Live in `agent_workflow` |
| Claude and OpenAI | `Claude`, `OpenAI` | `Claude`, `OpenAI` | Separate, without calls to a real provider |
| Custom adapter | `Adapter` | `ModelAdapter` | Separate |
| Scripted model for tests | `Scripted` | `Scripted` | Live in `agent_workflow` |

The core writes the provider requests and reads the replies for both languages. [test_model_plan](../sdk-core/tests/test_model_plan.py) covers that part, and [AdaptersTest](../sdk-java/test/com/materialize/workflows/AdaptersTest.java) and [test_adapters](../tests/protocol/test_adapters.py) cover the hosts.

### Types

| Feature | Python | Java |
| --- | --- | --- |
| Text, integers, numbers, booleans, decimals and timestamps | Built-in types | `String`, `long`, `int`, `double`, `boolean`, `BigDecimal`, `Instant` |
| Records, lists, maps and optional values | Pydantic models and collections | Records, `List`, arrays, `Map`, `Optional` |
| Literals, unions, tuples and recursive types | `Literal`, unions, `tuple` | Enums, `@OneOf`, sealed interfaces, `@Tuple` |
| Any JSON | `JsonValue` | `Object` |
| Several arguments | Function parameters | A record with `@Arguments` |
| Length and integer limits | `Field` | `@Length`, `@Range` |
| Descriptions and defaults for a model | Docstrings and `Field` | `@Description`, `@DefaultJson`, `@Title` |

The live and scripted applications use only some of these types. [StructuralTest](../sdk-java/test/com/materialize/workflows/StructuralTest.java), [ArgumentsTest](../sdk-java/test/com/materialize/workflows/ArgumentsTest.java), [ModelSchemaTest](../sdk-java/test/com/materialize/workflows/ModelSchemaTest.java) and [JsonTest](../sdk-java/test/com/materialize/workflows/JsonTest.java) cover Java. [test_export](../tests/sdk/test_export.py) and [test_values](../tests/sdk/test_values.py) cover Python.

### Build and serve

Both SDKs build an artifact without connecting, print its fingerprint and serve it from code or a command line. [ServingTest](../sdk-java/test/com/materialize/workflows/ServingTest.java) covers the Java commands and [test_export](../tests/sdk/test_export.py) covers the Python build command. Equal declarations give equal bytes, which `providers`, `agent_workflow` and `mixed --async-python` check for their applications.

Both commands accept `serve --call-budget`. Each worker can run a startup hook for an observable. Handlers can report that an attempt definitely did nothing with `Retryable` in Python or `RetryableException` in Java. An indeterminate result needs an unknown outcome instead.

### Testing without a server

Python provides `evaluate`, `perform` and `call_provider` in [worker.py](../src/mz_workflows/sdk/worker.py). Java provides [WorkerTestKit](../sdk-java/api/com/materialize/workflows/WorkerTestKit.java) for typed tests of functions, actions, lookups and observations. See [the test kit examples](../sdk-java/test/com/materialize/workflows/WorkerTestKitTest.java) for replay, frozen answers, compensation and provider failures. Use [Worker.over](../sdk-java/api/com/materialize/workflows/Worker.java) with a custom connection to test the byte stream itself.

## Language and library differences

- **Decisions.** Use `Proposal.<Void>of(null)` for a null result. An explicit `.otherwise(null)` still supplies a fallback. [NullDecisionTest](../sdk-java/test/com/materialize/workflows/NullDecisionTest.java) covers proposals and reviews.
- **Model metadata.** [`@SchemaJson`](../sdk-java/api/com/materialize/workflows/SchemaJson.java) supplies additional schema keywords. Validate custom restrictions in the record constructor. The SDK enforces portable types independently of what the model sees.
- **Token bounds.** The default uses the same Rust planner. A custom adapter can implement `bound` in either language. See [TokenBoundTest](../sdk-java/test/com/materialize/workflows/TokenBoundTest.java).
- **Declarations and code.** Python registers a function with a decorator. Java declares an immutable constant and binds code to it in an `Application`, which reports all missing code at once.
- **Waiting.** Python functions are async. Java functions block a virtual thread.
- **Observables.** Python uses `ctx.call` for computes and observables. In Java `ctx.call` returns the answer of a compute, and `ctx.observe` returns an effect to await.
- **Failures.** Java uses checked exceptions and can also return an `Outcome` from `effect.outcome()`. Python catches exceptions.
- **Agent runs.** Java returns `AgentRun.Answered` or `AgentRun.Stopped` for an exhaustive `switch`, and only an answered run has an output and proposals. Python has one `Run` type. If the run stopped, `stopped` has the reason, `output` raises `AgentStopped` and `proposed` returns an empty list.
- **Rules.** Python compares with operators. Java has methods such as `atMost`.
- **Generic records.** Java rejects records with type parameters. Declare a record for each use.
- **Dates and UUIDs.** Both are text in the artifact. Python converts them through pydantic. In Java wrap a `String` in an `@Inline` record.
- **Provider clients.** Python uses the official Anthropic and OpenAI libraries, so it streams from Claude and accepts a Bedrock or Vertex client. Java uses the HTTP client of the JDK, waits for the whole response and reads the API key from the environment. Supply a `ModelTransport` for another address or credential.

## What has no mixed test

Each of these has tests in at least one language or in the core. No test runs them with Python and Java sharing one application.

- Reviews, deadlines and decisions over a page
- Sampled and reusable pools, and `applied_by`
- Frozen computes and agents
- Reads of a decision, saga or view agent from another function
- Waits for several effects
- Tuples, unions of records, maps and recursive types
- Agent limits and custom adapters

Three more limits apply.

- **Loops, sagas and agents that a workflow runs** mix Java with the synchronous Python host only. The production SDK has its own [loop](../tests/protocol/test_loops.py), [saga](../tests/protocol/test_saga.py) and [agent](../tests/protocol/test_agents.py) tests.
- **Decision rules, timers and unknown outcomes** mix languages only against a scripted runtime. The [engine tests](../tests/ddir/) run such features on Materialize and DDIR without Java.
- **Claude and OpenAI** are tested with recorded or constructed responses in both languages. No test here calls the real services.

The [JavaScript sample](../sdk-core/example-js/) builds the shipping artifact independently. The `mixed` checks pair it with Java and Python and verify lookups, both assignment orders and two concurrent slots. Its purpose is to demonstrate another binding for the core. The sample covers a subset of SDK features.

## Run the checks

The [embedded README](../tests/conformance/embedded/README.md) has the setup. The first two commands need no database. Run the others one at a time.

```sh
uv run --locked python -m tests.conformance.embedded.paired
uv run --locked python -m tests.conformance.embedded.providers
uv run --locked python -m tests.conformance.embedded.mixed --async-python sdk-java/build/tests/shipping.pb
uv run --locked python -m tests.conformance.embedded.live_plans
uv run --locked python -m tests.conformance.embedded.live_providers
uv run --locked python -m tests.conformance.embedded.agent_workflow
uv run --locked python -m tests.conformance.embedded.check wasm
uv run --locked python -m tests.conformance.embedded.mixed --workers java wasm sdk-java/build/tests/shipping.pb
uv run --locked python -m tests.conformance.embedded.mixed --workers python wasm --async-python sdk-java/build/tests/shipping.pb
```
