# Conformance vectors

The [Rust core](../sdk-core/core/) defines worker behavior. Each SDK embeds it and implements the [host operations](../sdk-core/proto/README.md) for its language. The runtime checks the facts that workers send and compiles their logical rules.

Run these checks from the repository root. Neither command needs a database or rewrites expectations.

```sh
bash scripts/check_vectors.sh
bash scripts/check_sdk_core.sh
```

The first command tests the contracts and the runtime in separate environments, then checks the Python SDK's generated declarations. The second runs the Rust crate tests and compares the native library with the import-free Wasm module. See the [build instructions](../sdk-core/README.md#check-a-change) for prerequisites.

## What checks the Rust core

Native and Wasm builds must give the same bytes for the same input. A test also needs independent expected results, since the two builds share the implementation.

| Behavior | Where to add a case |
| --- | --- |
| JSON values, types, identity and application bytes | [Contract fixtures](../tests/contracts/), [Rust values](../sdk-core/core/src/values/tests.rs) and [binding tests](../sdk-core/tests/test_values.py) |
| Request keys and batch boundaries | [keys.json](../tests/conformance/keys.json) and [batches.json](../tests/conformance/batches.json), read directly by the Rust tests |
| Loop, saga and agent plans | [loops.json](../tests/conformance/loops.json), [saga.json](../tests/conformance/saga.json) and [agent.json](../tests/conformance/agent.json), replayed by [test_plans.py](../sdk-core/tests/test_plans.py) |
| Generated functions, grants and settings | [generated.json](../tests/conformance/generated.json), checked against [Rust expansion](../sdk-core/tests/test_expansion.py) and [Python declarations](../tests/conformance/test_registration.py) |
| Nested calls, reads, repeated answers, suspension and malformed replies | [Rust sessions](../sdk-core/core/tests/session.rs), [recorded traces](../tests/protocol/traces.json) and [test_parity.py](../sdk-core/tests/test_parity.py) |
| Action assignments, provider outcomes and compensation | [Provider sessions](../sdk-core/core/tests/session/provider.rs), [effect sessions](../sdk-core/core/tests/session/effects.rs) and [test_effects.py](../sdk-core/tests/test_effects.py) |
| Decisions, timers and review | [test_decisions.py](../sdk-core/tests/test_decisions.py) |
| Tool grants, repeated requests and unknown outcomes | [test_tools.py](../sdk-core/tests/test_tools.py) extends the [contracts application](../tests/contracts/application.json) with [these declarations](../tests/conformance/application.json) |
| Runtime registration and policy compilation | [registration.json](../tests/conformance/registration.json) and [policies.json](../tests/conformance/policies.json), checked by [test_runtime.py](../tests/conformance/test_runtime.py) |

For the plan and value cases, `MZ_PLAN_HOSTS=1` adds Java FFM to native, Wasm and PyO3. The [embedded checks](../tests/conformance/embedded/README.md) also run real workers, compare artifacts and exchange assignments across languages.

## Reading the fixtures

A plan case is a list of events. The first event starts a machine. Each following event is applied to the state returned by the previous step. The test compares the next instruction with `gives`, or a rejection with `error`. For example, a loop can ask the host to run a step, then use the answer to choose another step or a range.

A batch case describes facts by count and result length. In `facts`, `[65, 1]` stands for 65 end facts whose result text is one character long. In `batches`, `[[1, 64], [65, 1]]` gives the first ordinal and size of each emitted batch. The limit on total facts is checked separately from the size of each batch.

A worker session uses serialized [Input and Output](../sdk-core/proto/host.proto) messages. The tests supply each host operation or runtime reply and check the transfer of control and every emitted frame. For example, the first nested call can produce a lookup and a child callback. A repeat uses the original occurrence reference without calling the child again. A missing action receipt instead suspends the invocation. A later assignment may resume the work on another SDK.

## Changing a vector

Derive the expected values and frame order from the [protocol](protocol.md) and [contracts](contracts.md). Add the case to the suite that consumes it. Check rejection paths as well as successful results, including whether the host keeps control and whether any facts were staged. Review changes to generated wire fixtures separately from changes to the implementation.
