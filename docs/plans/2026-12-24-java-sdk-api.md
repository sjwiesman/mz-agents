# Design the Java SDK from application code

**Decision for `ddir-runtime`, December 24, 2026.** A Java application declares immutable, reusable definitions and binds implementations separately. The [shared Rust core](2026-12-24-rust-sdk-core.md) receives structural descriptions and serialized results. Only the Java host knows which method to invoke.

## A booking worker

The [shipping definitions](../../sdk-java/example/shipping/Shipping.java) and [worker bindings](../../sdk-java/example/shipping/ShippingApp.java) adapt the [standalone booking fixture](../../tests/conformance/standalone/check.py) by making the order the action target, keyed by ID. The policy can compute the charge from that order alone. It needs no ambient access to the workflow.

Declare the action alongside the data types and resource definitions. A module that depends only on these declarations can use the same constant when authoring workflows or exporting the artifact.

```java
public static final Action<Order, String> BOOK =
        Action.builder("book", Order.class, String.class)
                .key(Key.field("id"))
                .timeout(Duration.ofSeconds(5))
                .lookupEvery(Duration.ofSeconds(30))
                .limitedBy(TRUCKS)
                .build();
```

A worker supplies its policy and carrier. A second worker can bind a different client or a test double using the same definitions. No service client belongs in a static initializer.

```java
var app = Application.builder(Shipping.DEFINITION);
app.bind(BOOK)
        .rules(order -> List.of(TRUCKS.take("all", order.boxes())))
        .apply(code::book)
        .lookup(code::find);
```

A workflow references the declaration directly. The compiler checks that the target is an order and the receipt is a string.

```java
long price = ctx.call(QUOTE, order);
try {
    String truck = ctx.commit(BOOK, order).await();
    return truck + "/" + price;
} catch (EffectRefusedException refused) {
    return "declined";
}
```

Pass the action operation ID as the external idempotency key in a real carrier. In a test, use a lambda that records that ID and returns `"truck-1"`. For order A with three boxes and a rate of four, assert `"truck-1/12"`, one booking and three units charged. Treat a missing rate separately from a definitive refusal.

### Where the API should stay small

Use builders where several independent options have defaults, such as timeouts, lookup intervals and grants. Use ordinary methods for calls and reads. A developer should be able to discover the operations available on a context through IDE completion. Keep registration separate from starting a worker so a build tool can export the artifact without opening a socket or acquiring provider credentials.

Use the carrier interface as an adapter when a service already exists. For example, a service with a `reserve(String requestId, String zone)` method can use `app.bind(BOOK).apply((op, order) -> client.reserve(op.id(), order.zone()))`. Its implementation needs no SDK dependency. Keep annotations optional and local to mapping data. Start with explicit registration so application composition, grant declarations and injected services are visible together.

## What the compiler can check

- **Declare once, use typed references.** A view is a `View<Row>`. A compute is a `Compute<Input, Output>`. An action is an `Action<Target, Receipt>`. Use explicit portable names at registration. Keep method names, packages, lambda classes and generic type signatures out of fingerprints. Permit both lambdas and method references by giving each handler one functional interface. Provider interfaces allow checked I/O exceptions.
- **Keep registration local.** The builder collects declarations. Each definition builder returns a reusable handle. Bind handlers explicitly and validate the registry against requirements derived by Rust before connecting. A callback can refer to a handle from another module. Reject a lookalike handle that is absent from the current registry before erasing it to a name. Rust checks grants, including transitive action permissions. Report errors with the declaration, field path and reason before connecting. No classpath scan, dependency injection framework or generated client is required.
- **Expose capabilities through context interfaces.** Decisions receive a `ReadContext` with view and output reads. Workflows and computes receive a `WorkflowContext` that adds calls, freeze, observations, holds, commits and durable time. Providers receive operation metadata. Policies receive decoded inputs and construct logical rules. Rust chooses when to request each callback and enforces the active scope. The runtime evaluates live balances.
- **Keep application types ordinary.** Support public records and scalar class literals first. Offer a composable descriptor such as `Types.listOf(Order.class)` for parameterized types. Bind a single input to a one-element argument tuple for computes. Also support explicit positional tuples for existing multi-argument contracts. A record and a tuple are distinct wire shapes. Reject raw collections and ambiguous conversions at build time. Resolve record accessors and constructors once and test named modules without deep reflection.
- **Preserve value semantics.** Use `long`, finite `double`, `BigDecimal` and `Instant` for their [portable counterparts](../contracts.md). Check precision before conversion. Provide an explicit field alias for `unitPrice` mapped to `unit_price`. Use `Optional<Row>` for view reads because a row is a record. Where the contract distinguishes absence from a present null, expose those cases explicitly. Preserve omitted usage separately from measured zero. Reject invalid duration precision instead of rounding silently.

## What happens at an await

Start with synchronous methods on a host-managed [virtual thread](https://docs.oracle.com/en/java/javase/27/core/virtual-threads.html) per session. Ordinary Java control flow works across a socket wait. A durable wait ends the invocation and a later assignment runs the method again. Explain replay in the Javadoc of every operation that can suspend. Use `ctx.readAt()` and `ctx.sleepUntil(Instant)` for durable time. Keep external I/O and other nonrepeatable work inside provider handlers.

`commit` declares intent immediately. Only a separate provider assignment can invoke the carrier. `Effect<R>.await()` obtains the receipt. For independent requests, declare both before waiting and pass the handles to `ctx.awaitAll(List.of(first, second))`. Return a `List<R>` in input order for homogeneous groups. Test that a group uses one fetch, that repeated awaits retain their answer and that observation requests start on await. Handles belong to one invocation and cannot be completed, cancelled or shared like futures.

Grouped requests remain independent on refusal. Use a single allocation when all reservations must succeed together. For mixed result types, try `ctx.awaitAll(first, second)` as a barrier followed by each handle's typed `await()` against the cached answers. Test that this costs no extra network trips and requires no casts.

| Situation | Java behavior |
| --- | --- |
| Definitive refusal | Catch the checked `EffectRefusedException` for a business fallback. |
| Outcome unknown | A separate checked `EffectUnknownException` propagates through the workflow handler by default. The host reports an unhandled unknown to Rust for pause. Only handle it explicitly to publish an interim result. A timeout or lost receipt never justifies a second write. |
| Missing receipt | Use a private unwind signal outside `Exception`. Run Java cleanup, confirm unwind and discard the invocation. Even if user code catches `Throwable` or returns from `finally`, the stopped core rejects further operations and completion. |
| Provider exception | Translate explicit refusal, unknown, retryable, timeout, invalid result and unexpected failure into distinct host events. Rust applies the [provider rules](../sdk-core.md#call-providers). Keep exception text and stack traces local. |
| Shutdown | `Worker` implements `AutoCloseable`. `run()` blocks and propagates interruption. Make `close()` idempotent, stop admission, cancel waits, reject late completions and release resources after active native calls finish. Leave injected clients to their owner. |

Test broad exception catches explicitly. A caller using `catch (Exception)` can mistake uncertainty for refusal. Have reviewers try a sealed result with an exhaustive switch alongside the checked exceptions before choosing the final API. Judge the two by the safety of the fallback, default pause behavior and clarity of the common success path.

## Review and release checks

1. **Phase 0, design review.** Compile the sample against proposed signatures. Have a Java developer add a second rate source, a refusal fallback and a lookup using only public Javadoc. Ask them to identify where I/O is legal, what can replay and when a write is safe. Record mistakes and revise the API before fixing the binding schema.
2. **Phases 1–2, first consumer.** Run a small Java project outside the SDK build against a prebuilt artifact, then build the artifact independently. Exercise a repeated quote in the trace test. Compare with Python including names, key fields, rules and fingerprint. Compile negative examples for a wrong target, wrong receipt, a commit in a decision and an incompatible method reference. Test invalid grants separately at registration.
3. **Phases 3–4, behavior.** Provide a Java test fixture that drives the real core with scripted inputs and fake providers. Cover suspension, unknown versus refusal, interruption, grouping and cross-language replay. Add examples for a reversible hold, a decision, a loop, a saga and an agent. Review each public interface before implementing its binding. Keep generated functions and compensation planning inside Rust.
4. **Phase 5, distribution.** Compile all published examples on JDK 27 with `javac --release 27 -Xlint:all -Werror`. Run Javadoc with doclint, inspect exported signatures and run clean Maven and Gradle consumers. Test classpath and module path launches with explicit [native access](https://docs.oracle.com/en/java/javase/27/core/restricted-methods.html). Keep FFM, protobuf, native buffers and session tokens out of exported signatures. Benchmark the public API through the [shared performance gates](2026-12-24-rust-sdk-core.md#performance-and-release-gates).

The Java SDK is ready when a new user can author, test, package and operate this application with Java tools and documentation alone, and the mixed-language tests show the same durable behavior across both SDKs.
