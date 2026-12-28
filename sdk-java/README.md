# Java SDK

Declare workflows, actions and agents as immutable constants, and bind the code that runs them in each application. The worker embeds the same [Rust core](../sdk-core/README.md) as the Python SDK. [SDK parity](../docs/sdk-parity.md) compares the two by feature.

Start with the [shipping definitions](example/shipping/Shipping.java) and [their code](example/shipping/ShippingApp.java). The other [examples](#examples) cover holds, observables, sagas and agents.

## Add it to a project

The SDK needs JDK 27. Depend on `com.materialize:workflows`, and at run time on the same version with the classifier of each platform that you deploy to. The classifier is `linux-x86_64` or `macos-aarch64`. The SDK is not published yet. [release.sh](release.sh) packages it into a local Maven repository.

```kotlin
implementation("com.materialize:workflows:0.1.0")
runtimeOnly("com.materialize:workflows:0.1.0:linux-x86_64")
```

The [Maven](consumers/maven/pom.xml) and [Gradle](consumers/gradle/build.gradle.kts) projects are complete build files to start from. The core is native code, so allow native access when you start `java`.

| Launch | Option |
| --- | --- |
| Module path | `--enable-native-access=com.materialize.workflows` |
| Class path | `--enable-native-access=ALL-UNNAMED` |

The SDK copies its library to `java.io.tmpdir`, loads it and deletes the copy. That directory has to allow execution. To use a library that you install yourself, set the system property `com.materialize.workflows.library` to its path. The property takes precedence over a platform jar.

## Declare, bind, use

A definition has a name, types and grants. It has no code and belongs to no application.

```java
public static final Action<Payment, PaymentReceipt> CHARGE =
        Action.builder("charge", Payment.class, PaymentReceipt.class)
                .key(Key.field("invoiceId"))
                .timeout(Duration.ofSeconds(10))
                .build();
```

An application binds code to it. `build()` reports everything that is missing at once.

```java
var app = Application.builder(DEFINITION);
app.bind(SETTLE).handle(Billing::settle);
app.bind(CHARGE).apply(payments::charge);
return app.build();
```

A workflow uses the constant. The compiler checks the target and receipt types. The caller handles a refusal or passes it on.

```java
try {
    return ctx.commit(CHARGE, payment).await().chargeId();
} catch (EffectRefusedException refused) {
    return "declined";
}
```

| To do this | Declare | Bind |
| --- | --- | --- |
| Compute a result for each row of a view | `Workflow.builder(name, view, Result.class)` | `handle` |
| Share a part that reruns on its own | `Compute.builder(name, Input.class, Output.class)` | `handle` |
| Repeat a step and reuse unchanged ones | `Loop.builder(name, State.class, Input.class)` | `step` |
| Decide each row once, for good | `Decision.builder(name, view, Result.class)` | `handle` |
| Change something outside | `Action.builder(name, Target.class, Receipt.class).key(...)` | `apply` |
| Set something aside in the engine | `Action.allocation(name, Target.class).key(...)` | `rules` |
| Ask a service without changing anything | `Observable.builder(name, Question.class, Answer.class)` | `handle` |
| Reverse earlier steps after a refusal | `Saga.builder(name, view, Result.class)` | `handle` |
| Let a model choose the steps | `Agent.over(name, view, Answer.class)` | `prompt`, `tool` |

- **Grants are explicit.** `reads`, `calls`, `observes`, `loops`, `agents`, `maintains` and `commits` list everything a function can reach. A caller also lists the actions of the computes, loops and agents that it uses.
- **One `reads` can mix sources.** `reads(RATES, SHIP, CLAIM)` lists a view, a workflow and a decision. Sagas and agents over a view work too. A decision can read only views and other decisions, each kind in a `reads` call of its own.
- **`ApplicationDefinition.of(build, SHIP)` collects what `SHIP` refers to.** One name has one definition, and a lookalike is an error. Refer to the constant and do not build it twice.
- **Refused and unknown are separate checked exceptions.** Only an unknown outcome can leave a workflow. `catch (Exception e)` would treat both alike, so do not use it around `await`.
- **Call a compute, observe an observable.** `ctx.call(QUOTE, order)` returns the answer. `ctx.observe(EXCHANGE_RATE, "EUR")` returns an `Effect`, as `commit` and `maintain` do, so one `awaitAll` can wait for observations and actions.
- **An `Effect` belongs to one invocation.** `await()` returns its result or throws. After a failed `ctx.awaitAll(first, second)`, `first.outcome()` shows how that request ended. Do not store an effect or use it on another thread. Applications cannot implement the interface.
- **A handler can run again from the top.** Keep I/O in the handlers of actions, observables and models. Use `ctx.readAt()` and `ctx.sleepUntil(instant)` for time.

The Javadoc of [WorkflowContext](api/com/materialize/workflows/WorkflowContext.java) describes every operation, including `freeze` and `awaitAll`. That of [Effect](api/com/materialize/workflows/Effect.java) describes the handles.

## Describe values with records

A row, target, receipt or result is a scalar or a public record. A module has to export the package of its records.

```java
public enum Priority { @WireValue("high") HIGH, @WireValue("low") LOW }

public sealed interface Destination permits Dock, Address {}
public record Dock(@OneOf("dock") String kind, String name) implements Destination {}
public record Address(@OneOf("address") String kind, String street) implements Destination {}

public record Shipment(
        String id,
        @WireName("unit_price") BigDecimal unitPrice,
        @Range(min = 1, max = 40) long pallets,
        @Length(min = 1) List<String> skus,
        Map<String, Long> weights,
        Optional<Instant> deliverBy,
        Priority priority,
        Destination destination) {}
```

- The scalars are `String`, `long`, `int`, `double`, `boolean`, `BigDecimal` and `Instant`. `Object` is any JSON value.
- An empty `Optional` is a JSON null. The field is still present.
- JSON has to tell the records of a sealed interface apart. Here `kind` does that. Building a definition fails if two records clash.
- At the top level use an array for a list, as in `Boolean[].class`.
- `@Tuple` writes a record as an array. `@Inline` writes only its one component. `@Arguments` gives a compute or observable several arguments.
- A record cannot be generic. No annotation describes a pattern, a multiple or a bound on a `double` or `BigDecimal`. Check those in the record's constructor.

## Hold, change and undo an action

`maintain` keeps a hold for as long as the workflow asks for it. `commit` is for good. An action that is held needs an undo handler. If its target can change, give it an update handler too.

```java
static final Action<Load, String> BOOK = Action.builder("book", Load.class, String.class)
        .key(Key.field("id"))
        .updatable()
        .undoable()
        .limitedBy(TRUCKS)
        .build();
```

```java
app.bind(BOOK)
        .rules(load -> List.of(TRUCKS.take("all", load.pallets())))
        .apply((call, load) -> carrier.book(call.id(), load))
        .update((call, truck, load) -> carrier.change(call.id(), truck, load))
        .undo((call, truck) -> carrier.cancel(call.id(), truck));
```

Pass `call.id()` to the service as its idempotency key. What the handler throws decides what happens next.

| `apply` throws | Meaning |
| --- | --- |
| `EffectRefusedException` | Nothing happened. The workflow can choose a fallback |
| `RetryableException` | Nothing happened, but a later attempt can work. The engine tries three times, and `mw.failures` then lists the request |
| Anything else, or it times out | The outcome is unknown. The request is not sent again, unless the action is `idempotent()` |

Declare `lookupEvery(duration)` and bind `lookup` to find out what became of an unknown request. Bind `applyMeasured` to report usage that replaces an estimate. [Providers](example/shipping/Providers.java) has both kinds of measured provider, an allocation and rules over live fields.

## Decide a row once

A decision reads the row and returns a proposal. A decision with a `Void` result can return `Proposal.<Void>of(null)`. If it has rules it also says what to publish when they refuse.

```java
app.bind(CLAIM)
        .rules(request -> List.of(SEATS.take(request.hall(), 1)))
        .handle((ctx, request) -> Proposal.of("won").otherwise("lost"));
```

Add `.review(Review.of(VOTES, "approved", Map.of("rejected", "no")))` to wait for a row that approves it. Declare a [Page](api/com/materialize/workflows/Page.java) to decide a list of records together.

## Run an agent over a view

`Agent.over` starts a run for each row. The definition names the model, the tools and every action that the tools can hold or commit.

```java
public record Booking(String dock) {}

static final Tool<DockName, String> HOLD_DOCK =
        Tool.builder("hold_dock", "Hold the dock with this name.", DockName.class, String.class)
                .maintains(RESERVE)
                .build();
static final Claude CLAUDE = Claude.of("claude-opus-5-6");
static final Model MODEL = Model.builder("claude", CLAUDE).limitedBy(TOKENS).build();
static final Agent<Load, Booking> DISPATCHER = Agent.over("dispatcher", LOADS, Booking.class)
        .model(MODEL)
        .instructions("Hold one dock and report it.")
        .tools(HOLD_DOCK)
        .maintains(RESERVE)
        .build();
```

The application binds the prompt, the account that pays and the code of each tool. A tool gets the row as well as the arguments that the model filled in.

```java
app.bind(MODEL)
        .adapter(CLAUDE)
        .rules(turn -> List.of(TOKENS.estimate(turn.account(), turn.bound())));
app.bind(DISPATCHER)
        .prompt(load -> "Find a dock. " + load.notes())
        .account(Load::account)
        .tool(HOLD_DOCK, (ctx, load, wanted) ->
                ctx.maintain(RESERVE, new Slot(load.id(), wanted.dock())).await().dock());
```

[Dispatch](example/shipping/Dispatch.java) is a complete version with a scripted model.

Another workflow lists the agent in `reads` and switches over how its [run](api/com/materialize/workflows/AgentRun.java) ended. The compiler checks that both outcomes are covered. `ctx.read` returns a [Lookup](api/com/materialize/workflows/Lookup.java). `orElseWait` suspends the function until there is such a row, and `toOptional` is empty without one.

```java
return switch (ctx.read(DISPATCHER, load.id()).orElseWait()) {
    case AgentRun.Answered<Booking> answered -> answered.output().dock();
    case AgentRun.Stopped<Booking>(var reason, var detail) -> "needs a person: " + reason + " " + detail;
};
```

- To run an agent from your own code, declare it with `Agent.builder` and call `ctx.run`, which returns the same type.
- Only an answered run has proposals. `answered.proposed(REFUND)` returns the typed targets that a `Tool.proposing` tool suggested, for the workflow to check and commit.
- [Claude](api/com/materialize/workflows/Claude.java) and [OpenAI](api/com/materialize/workflows/OpenAI.java) wait for the whole response and do not stream it. Only the worker needs a key.
- Use `@Title` on the argument and answer records for titles like those derived by Pydantic. `@Description` explains a field and `@DefaultJson` supplies an omitted value.
- [`@SchemaJson`](api/com/materialize/workflows/SchemaJson.java) supplies additional keywords to the model. Enforce custom constraints in the record constructor.
- A custom [ModelAdapter](api/com/materialize/workflows/ModelAdapter.java) can override `bound(request)` for the estimate in rules. The default comes from the Rust core.

## Export an artifact

`mz-workflows install` takes an artifact, and a worker opens the same bytes. Building one needs only the declarations and the native core. It needs no bound code, client or connection.

```java
Files.write(path, Shipping.DEFINITION.buildArtifact());
System.out.println(Shipping.DEFINITION.fingerprint());
```

[export.sh](export.sh) does this for the shipping example. It needs the release build of `sdk-core`.

```sh
cargo build --locked --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi
sdk-java/export.sh shipping.pb
```

Java describes the declarations with the messages of [application.proto](../proto/mz_workflows_contracts/application.proto) and [expansion.proto](../sdk-core/proto/expansion.proto). The core checks them, encodes them and computes the fingerprint. If it refuses them, both methods throw an `IllegalArgumentException` with the reason. `toJson` shows the same declarations as text and does not need the core.

## Run a worker

Use [CommandLine](api/com/materialize/workflows/CommandLine.java) as the `main` of your application.

```java
public static void main(String[] args) throws Exception {
    CommandLine.run(DEFINITION, () -> application(Carrier.connect()), args);
}
```

| Arguments | What it does |
| --- | --- |
| `build --out app.pb` | Writes the artifact and prints its fingerprint. It binds no code, so it needs no credentials |
| `serve --connect ws://127.0.0.1:8888/connect --workers 8 --call-budget 128 --code 9c2e` | Binds the code and runs one worker process. It has one worker unless you set `--workers`. `--code` replaces the hash of the handler classes with [an ID of your own](../README.md#deploy-new-code) |

A [WorkerProcess](api/com/materialize/workflows/WorkerProcess.java) is what the command runs. Its workers share one `Application` and one connection. Each handles one job at a time on a thread of its own, so a handler that blocks holds up nobody else. Several threads call your handlers at once if there are several workers. A crash of the JVM ends the jobs of all of them. [Run several workers in one process](../README.md#run-several-workers-in-one-process) compares that with several processes.

`run` returns when the runtime closes an idle connection normally, and throws if the connection is lost. It does not reconnect. A worker that fails is replaced, and `run` throws if they keep failing. `stop` lets the current jobs finish and then ends `run`, while `close` ends them at once. `runUntilStopped` calls `stop` on SIGTERM or Ctrl+C, as the command does.

From this checkout, [run.sh](run.sh) connects the [price, total and need functions](worker/traces/Traces.java) to a runtime. [ship.sh](ship.sh) does the same for the [shipping example](example/shipping/ShippingWorker.java). Its scripted carrier accepts every order and appends the operation ID of each booking to a log. Both need the release build of `sdk-core`.

```sh
sdk-java/run.sh <artifact-path> ws://127.0.0.1:8888/connect
sdk-java/ship.sh <artifact-path> ws://127.0.0.1:8888/connect <log-path>
```

[Session](api/com/materialize/workflows/Session.java) does what the core asks, on one platform thread for each worker. A compute that a callback asks for is a nested Java call. The handler of an action has a platform thread of its own, because virtual threads share a few cores and one that computes would hold up the others. Once its timeout has passed, the session interrupts it and reports the timeout without waiting for it. All native access is in [NativeCore](api/com/materialize/workflows/internal/NativeCore.java), and no native or protobuf type is in the exported package.

## Test a workflow without a server

[WorkerTestKit](api/com/materialize/workflows/WorkerTestKit.java) runs one function with the native core. It calls nested computes and lets the test supply rows and receipts. In the [shipping example](example/shipping/ShippingApp.java), a rate of 4 for two boxes gives a quote of 8. The workflow also asks to book one truck.

```java
import com.materialize.workflows.WorkerTestKit;
import com.materialize.workflows.WorkerTestKit.Reply;
import com.materialize.workflows.WorkerTestKit.Request;
import static shipping.Shipping.*;
```

```java
var kit = WorkerTestKit.of(app);
var order = new Order("A", "West", 2);
var run = kit.answering(request -> switch (request) {
    case Request.Read(var source, var key) when source == RATES -> Reply.of(new Rate(4));
    case Request.Commit(var action, var target) when action == BOOK -> Reply.of("truck-A");
    default -> Reply.pending();
}).run(SHIP, order);

assert run.result().equals("truck-A/8");
assert run.requests().contains(new Request.Commit(BOOK, order));
```

To exercise the actual handlers separately, use `kit.apply(BOOK, order)` and `kit.lookup(BOOK, order)` with a test carrier. For changes to an existing booking, use `update`, `undo` or `compensate` with the original receipt. The kit runs no startup hooks and stores no state between runs. Use a live runtime to test admission, replay and balances.

## Examples

| Example | Shows |
| --- | --- |
| [Shipping](example/shipping/Shipping.java) | A compute, a commit with rules, and a lookup |
| [Reminders](example/shipping/Reminders.java) | Durable time and a decision |
| [Holds](example/shipping/Holds.java) | A seat that is released when the workflow stops asking for it |
| [Returns](example/shipping/Returns.java) | A loop, and a saga that reverses a pick when shipping is refused |
| [Advice](example/shipping/Advice.java) | An agent called from a workflow. Its tool proposes a refund and issues none |
| [Providers](example/shipping/Providers.java) | An observable, updates, usage, an allocation and rules over live fields |
| [Dispatch](example/shipping/Dispatch.java) | An agent over a view, with an account, a token budget and a tool that holds |

[launch.sh](launch.sh) exports the last six. Add a WebSocket address after the path to serve one.

```sh
sdk-java/launch.sh example.shipping/shipping.Dispatch /tmp/dispatch.pb
```

The [cross-language checks](../tests/conformance/embedded/README.md) run each example together with a Python version of it.

## Test your application

Bind fakes to the same definitions. Bindings belong to one `Application`, so a test can use a fake carrier without changing a constant. Give a model a [Scripted](api/com/materialize/workflows/Scripted.java) adapter to play fixed answers. The agent, its tools and its rules stay real. A script that depends on what a tool returned reads it with `result.content(Receipt.class)`.

To run one handler with plain Java values, use `WorkerTestKit` as described in [Test a workflow without a server](#test-a-workflow-without-a-server).

To test the worker protocol instead, give `Worker.over` a [Connection](api/com/materialize/workflows/Connection.java) that you supply, so a whole worker runs without a socket. The connection carries encoded frames of the [protocol](../docs/protocol.md), as [ServingTest](test/com/materialize/workflows/ServingTest.java) shows.

## Test the SDK

Use JDK 27 and Maven. On Linux and macOS for x86-64 and Arm64, [build.sh](build.sh) fetches and caches the `protoc` release that matches the Protobuf runtime in [pom.xml](pom.xml). Set `PROTOC` to use a local executable. The build checks its version before reusing classes and includes the compiler digest in the cache key.

```sh
sdk-java/test.sh
JAVA_HOME=/path/to/jdk-27 JAVA_RELEASE=27 sdk-java/test.sh
```

The script compiles with every lint as an error, checks the Javadoc, checks that [exported signatures](test/CheckApi.java) have only types of the SDK and the JDK, runs the tests and exports the example from the module path. With the release build of `sdk-core` it also tests the native core and exports the artifact. Without it, those tests are skipped. Output goes to `build/tests/`. The [compile tests](test/com/materialize/workflows/CompileTest.java) require one exact compiler error on the line of each mistake.

To check an export against the [shared contract](../docs/contracts.md) and print its fingerprint, run this from the root of the repository. The argument is optional, and compares the bytes of the artifact too.

```sh
uv run --locked python sdk-java/test/check_export.py sdk-java/build/tests/shipping.pb < sdk-java/build/tests/shipping.json
```

## Package

[release.sh](release.sh) runs the tests, then packages the SDK for the platform it runs on. It also needs Gradle on the path, in a version that supports JDK 27, and the release build of `sdk-core`.

```sh
cargo build --locked --release --manifest-path sdk-core/Cargo.toml -p mz-sdk-ffi
bash sdk-java/release.sh
```

`build/release/repository` is then a Maven repository with the modular jar, its Javadoc and one platform jar. The script builds the shipping example from it twice, with Maven for the class path and with Gradle for the module path. Both have to export the same artifact as the source build. Downloads stay in `build/`, and nothing is published.

To run the example from the packages, set `JAVA_CONSUMER` to `maven` or `gradle`. `export.sh`, `ship.sh` and the shipping applications of `launch.sh` then use that build, and so do the cross-language checks that call them.

```sh
JAVA_CONSUMER=gradle uv run --locked python -m tests.conformance.embedded.paired
```

CI runs the script on Linux for every push, and [on a Mac](../.github/workflows/macos.yml) for changes of the packages and every night. A full release has a platform jar from each platform. Run the script on Linux x86-64 and on macOS arm64, and copy one repository over the other. The Linux library needs a glibc at least as new as that of the machine that built it.

## Open work

- The current API uses checked exceptions for awaited effects and a sealed outcome for inspection. Review both patterns with Java users before publishing.
- [SDK parity](../docs/sdk-parity.md) lists the remaining differences from Python and which features have mixed-worker tests.
