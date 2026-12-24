# Java SDK

Declare workflows and actions as immutable constants, and bind the code that runs them in each application. This directory has the typed API, the checks at registration and a [shipping example](example/shipping/). It cannot run a workflow yet. There is no worker, native core or network client. The [design](../docs/plans/2026-12-24-java-sdk-api.md) says where it is going.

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
| Limit requests by a pool | `.limitedBy(pool)` on the action | `rules` |

- **Grants are explicit.** `reads`, `calls` and `commits` list everything a function can reach. A caller also lists the actions of the computes it calls.
- **`ApplicationDefinition.of(build, SHIP)` collects what `SHIP` refers to.** One name has one definition, and a lookalike is an error. Refer to the constant and do not build it twice.
- **Refused and unknown are separate checked exceptions.** Only an unknown outcome can leave a workflow. `catch (Exception e)` would treat both alike, so do not use it around `await`.
- **Types are public records of `String`, `long`, `double`, `boolean`, `BigDecimal`, `Instant` and other such records.** A module exports the package of its records. Use `@WireName("unit_price")` if a column has another name.

## Test

Use JDK 27. JDK 26 works for local runs. Nothing else is needed.

```sh
sdk-java/test.sh
JAVA_HOME=/path/to/jdk-27 JAVA_RELEASE=27 sdk-java/test.sh
```

The script compiles with every lint as an error, checks the Javadoc, runs the tests and exports the example from the module path. Output goes to `build/tests/`. The [compile tests](test/com/materialize/workflows/CompileTest.java) require one exact compiler error on the line of each mistake.

To check an export against the [shared contract](../docs/contracts.md) and print its fingerprint, run this from the root of the repository.

```sh
uv run --locked python sdk-java/test/check_export.py < sdk-java/build/tests/shipping.json
```

## Implementation checks

Phase 1 runs one prebuilt artifact through Rust from Java.

| Status | Work | Done when |
| --- | --- | --- |
| Done | Definitions, grants and export without providers | `ExportDeclarations` runs without a carrier |
| Done | [Callback registry](api/com/materialize/workflows/Callbacks.java) by portable name | Every declared name resolves to code and native types |
| Review | A Java developer adds a second rate source, a refusal fallback and a lookup from the Javadoc | Mistakes are recorded and the API is revised |
| Review | Checked exceptions against a sealed result | One is chosen, by how safe the fallback is |
| Next | Values between records and canonical JSON, with accessors and constructors resolved once | The [value fixtures](../tests/contracts/values.json) pass |
| Next | FFM adapter for open, step and close | No native type is in an exported signature |
| Next | `WorkflowContext` on a virtual thread, for `read` and nested `call` | The trace with a repeated quote matches Python |
| Next | Unwinding when an invocation suspends or is cancelled | `catch (Throwable)` and `finally` cannot finish a stopped call |
| Next | WebSocket transport and `Worker` | The artifact runs against the runtime, and closing twice is safe |
| Decide | How nested records are named in schemas | Java and Python give one fingerprint for the same declarations |

The last item matters for phase 2. The export writes nested records inline. The [Python SDK](../src/mz_workflows/sdk/schemas.py) refers to named definitions, which take their names from classes. Both are valid, but their bytes differ, so registration has to settle on one form.

Later phases add `maintain`, undo, update, `awaitAll`, freeze, timers, reads of other results, decisions, allocations, observables, counters, live or priced pools, lists, optional values, loops, sagas and agents.
