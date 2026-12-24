# Java SDK

Declare workflows and actions as immutable constants, and bind the code that runs them in each application. The [shipping example](example/shipping/) shows how to declare and bind actions. The [Rust-backed worker](../sdk-core/README.md) runs workflows, computes and actions over text, integers, booleans, finite doubles, decimals, timestamps and records of these.

## Add it to a project

The SDK needs JDK 27. Depend on `com.materialize:workflows`, and at run time on the same version with the classifier of each platform that you deploy to. The classifier is `linux-x86_64` or `macos-aarch64`. The SDK is not published yet. [release.sh](release.sh) packages it into a local Maven repository.

```kotlin
implementation("com.materialize:workflows:0.1.0")
runtimeOnly("com.materialize:workflows:0.1.0:linux-x86_64")
```

The [Maven](consumers/maven/pom.xml) and [Gradle](consumers/gradle/build.gradle.kts) projects are complete build files to start from. The core is native code, so allow native access when you start `java`:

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

A workflow uses the constant. The compiler checks the target and the receipt, and asks for a fallback after a refusal.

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
| Change something outside | `Action.builder(name, Target.class, Receipt.class).key(...)` | `apply` |
| Find out what became of an unknown request | `.lookupEvery(duration)` on the action | `lookup` |
| Decide each row once, for good | `Decision.builder(name, view, Result.class)` | `handle` |
| Limit requests or decisions by a pool | `.limitedBy(pool)` on the action or decision | `rules` |

A workflow or compute can also keep a first answer with `ctx.freeze`, wait for several requests with `ctx.awaitAll(List.of(first, second))` and use durable time with `ctx.readAt()` and `ctx.sleepUntil(instant)`.

A decision only reads, and returns a proposal. If it has rules it also says what to publish when they refuse.

```java
app.bind(CLAIM)
        .rules(request -> List.of(SEATS.take(request.hall(), 1)))
        .handle((ctx, request) -> Proposal.of("won").otherwise("lost"));
```

Add `.review(Review.of(VOTES, "approved", Map.of("rejected", "no")))` to wait for a row that approves it.

- **Grants are explicit.** `reads`, `calls` and `commits` list everything a function can reach. A caller also lists the actions of the computes it calls.
- **`ApplicationDefinition.of(build, SHIP)` collects what `SHIP` refers to.** One name has one definition, and a lookalike is an error. Refer to the constant and do not build it twice.
- **Refused and unknown are separate checked exceptions.** Only an unknown outcome can leave a workflow. `catch (Exception e)` would treat both alike, so do not use it around `await`.
- **Types are public records of `String`, `long`, `double`, `boolean`, `BigDecimal`, `Instant` and other such records.** A module exports the package of its records. Use `@WireName("unit_price")` if a column has another name.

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

Java describes the declarations with the messages of [application.proto](../proto/mz_workflows_contracts/application.proto). The core checks them, encodes them and computes the fingerprint. If it refuses them, both methods throw an `IllegalArgumentException` with the reason. `toJson` shows the same declarations as text and does not need the core.

## Run a worker

[run.sh](run.sh) connects the [price and total functions](worker/traces/Traces.java) to a runtime. It exits with status 0 once the runtime closes the connection normally. It needs the release build of `sdk-core`.

```sh
sdk-java/run.sh <artifact-path> ws://127.0.0.1:8888/connect
```

[ship.sh](ship.sh) does the same for the [shipping example](example/shipping/ShippingWorker.java). Its scripted carrier accepts every order and appends the operation ID of each booking to a log.

```sh
sdk-java/ship.sh <artifact-path> ws://127.0.0.1:8888/connect <log-path>
```

[Session](api/com/materialize/workflows/Session.java) does what the core asks, on one virtual thread for each connection. A compute that a callback asks for is a nested Java call. The handler of an action has a virtual thread of its own. Once its timeout has passed, the session interrupts it and reports the timeout without waiting for it. All native access is in [NativeCore](api/com/materialize/workflows/internal/NativeCore.java), and no native or protobuf type is in the exported package.

## Test

Use JDK 27, Maven and a `protoc` that matches the protobuf version in [pom.xml](pom.xml). Set `PROTOC` if it is not on the path. [build.sh](build.sh) compiles only when a source has changed.

```sh
sdk-java/test.sh
JAVA_HOME=/path/to/jdk-27 JAVA_RELEASE=27 sdk-java/test.sh
```

The script compiles with every lint as an error, checks the Javadoc, checks that [exported signatures](test/CheckApi.java) have only types of the SDK and the JDK, runs the tests and exports the example from the module path. With the release build of `sdk-core` it also tests the native core and exports the artifact. Output goes to `build/tests/`. The [compile tests](test/com/materialize/workflows/CompileTest.java) require one exact compiler error on the line of each mistake.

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

A full release has a platform jar from each platform. Run the script on Linux x86-64 and on macOS arm64, and copy one repository over the other. The Linux library needs a glibc at least as new as that of the machine that built it.

## Implementation checks

Phase 1 runs one prebuilt artifact through Rust from Java. Phase 2 also builds the artifact through Rust.

| Status | Work | Done when |
| --- | --- | --- |
| Done | Definitions, grants and export without providers | `ExportDeclarations` runs without a carrier |
| Done | [Callback registry](api/com/materialize/workflows/Callbacks.java) by portable name | Every declared name resolves to code and native types |
| Review | A Java developer adds a second rate source, a refusal fallback and a lookup from the Javadoc | Mistakes are recorded and the API is revised |
| Review | Checked exceptions against a sealed result | One is chosen, by how safe the fallback is |
| Done | Text, integers, booleans and records as canonical JSON | `JsonTest` passes |
| Done | Numbers, decimals and timestamps | `JsonTest` checks precision and canonical text |
| Done | FFM adapter for open, step and close | No native type is in an exported signature |
| Done | Unwinding when an invocation suspends or is cancelled | `catch (Throwable)` and `finally` cannot finish a stopped call |
| Done | `Worker` with `read` and nested `call` over a WebSocket | The [integration check](../tests/conformance/embedded/) passes for Java |
| Done | Artifact and fingerprint through the core | `check_export.py` accepts the bytes from `export.sh` |
| Done | `commit`, policies, `apply` and `lookup` | `SessionTest` passes, and a Python and a Java worker share one shipping run |
| Done | `freeze`, `awaitAll`, `readAt`, `sleepUntil` and decisions | `SessionTest` passes against a scripted core, and a worker runs them through the Rust core |
| Done | One form for nested records in the [core](../sdk-core/core/src/registration.rs) | Java and Python give one fingerprint for the same declarations |

Java declares nested records inline. The [Python SDK](../src/mz_workflows/sdk/schemas.py) refers to named definitions, which take their names from classes. The core replaces each such reference with the type it names, unless the type contains itself.

## Holds, loops, sagas and agents

- [Holds](example/shipping/Holds.java) grants a workflow permission to maintain a seat.
  The undo handler receives its receipt when the seat is released.
- [Returns](example/shipping/Returns.java) binds one loop step and a saga. The shipping provider
  refuses. The core asks for the inverse of the pick only if this run acquired it.
- [Advice](example/shipping/Advice.java) binds a model and a tool. The workflow calls the agent.
  Its proposed refund is data that the workflow can inspect. No refund is issued.

To build a standalone application run
`sdk-java/launch.sh example.shipping/shipping.Returns /tmp/returns.pb`.
Supply the worker WebSocket address after the artifact path to start serving.
The [cross-language checks](../tests/conformance/embedded/) run each of these examples.

The Java API still has a smaller surface than Python, including support for collection
types, allocations, priced pools and general observables.
