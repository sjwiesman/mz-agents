# Conformance vectors

The JSON files below say what the [core of a worker](protocol.md#the-workers-core), the policy compiler and the registration of an SDK do, in a form that any language can read. Check them from the root of the repository.

```sh
bash scripts/check_vectors.sh
```

The script tests the core in an environment without the SDK and the runtime. It then checks registration and compiled rules with the runtime, and the generated declarations with the Python SDK. It needs no database and writes no fixture.

## Files

| File | Covers |
| --- | --- |
| [invocation.json](../tests/conformance/invocation.json) | Reads, calls, freezes, groups, malformed replies, suspension, decisions and compensation |
| [tools.json](../tests/conformance/tools.json) | The grants of an agent's tool, repeated requests and unknown outcomes |
| [saga.json](../tests/conformance/saga.json), [loops.json](../tests/conformance/loops.json), [agent.json](../tests/conformance/agent.json) | The state machines for sagas, loops and agents |
| [provider.json](../tests/core/provider.json) | The handler that a request needs, and the outcome that its end stands for |
| [keys.json](../tests/conformance/keys.json) | The key that identifies a request |
| [batches.json](../tests/conformance/batches.json) | Where a batch ends, and the limit on facts |
| [policies.json](../tests/conformance/policies.json) | Logical rules and the rows they compile to |
| [registration.json](../tests/conformance/registration.json) | The engine's inputs for an installed application |
| [generated.json](../tests/conformance/generated.json) | The declarations that an SDK makes of a loop, a saga and an agent |

The [contract fixtures](contracts.md#fixtures) cover canonical values, schemas, identities, rules and the bytes and ID of an application. The [frames](../tests/protocol/frames.txt) cover the bytes of the protocol. A port checks those too.

`provider.json` and `generated.json` have applications of their own. Every other case uses the one in [tests/contracts/application.json](../tests/contracts/application.json). The core cases append the declarations in [tests/conformance/application.json](../tests/conformance/application.json) to its lists.

## Cases

A case is a list of steps for one machine. Each step has one command with its arguments by name, and what comes of it.

```json
{
  "read": {"call": 1, "source": "app.accounts", "key": "ann"},
  "sends": [{"first": 1, "facts": [{"fetch": {"fn": "support", "source": "app.accounts", "key": "ann"}}]}]
}
```

- `gives` is the result. An event is an object with the name of the event as its only key, as in `{"row": {"payload": "null"}}`. A step without `gives` or `error` returns nothing. After `read`, `call`, `wait` or `leave_tool` that means the runtime has to answer.
- `error` has the kind of the error and its exact message. The kinds are `protocol`, `contract`, `declined` and `limit`. The model reads the message of a declined request. The case goes on after an error, so later steps show that nothing else changed. An error from `receive` closes the invocation instead, and every later command gives the same error.
- `sends` lists every batch that is ready after the command. Without it there is none. Facts that are staged and not yet ready appear in a later step.

`start` makes the machine with the arguments of an invocation, a loop or the limits of an agent. It gives the first event, and an agent has none. `next` of a saga or loop and `state` of an agent read a field.

Messages are ProtoJSON with the field names of the [schema](../proto/mz_workflows_contracts/), so compare them as messages. In any other object a field without a value is left out. `{"row": {}}` is a missing row, and a payload of `"null"` is a JSON null. Arguments and results of application functions are canonical JSON text. Compare everything else as JSON, where `1`, `1.0` and `true` differ.

Calls and handles share one sequence that starts at 1 for the assigned call. An `effects` list in a fetch has the ordinals of facts instead.

Five files have a shape of their own.

- `provider.json` has two groups of independent cases. In `commands` a request `frame` gives the kind of handler, its name, its timeout and the values it takes. In `outcomes` the `kind` of a handler and the `event` that ended it give an `Outcome` message. The events are `returned`, `invalid`, `timedout` and `raised`. Every `error` is of the kind `protocol`, so a case has only its message. [The SDK core](sdk-core.md#call-providers) explains the kinds and events.
- A case in `batches.json` stages facts and then flushes. `[65, 1]` in `facts` stands for 65 facts of the form `{"end": {"result": "x"}}`, whose text is one `x` long. Each batch is its first ordinal and its number of facts.
- `registration.json` has the input, key and value of each row in any order. Tuples are arrays. `$nonce` stands for 32 random hex digits.
- `generated.json` is one application as ProtoJSON without its schemas, so it is not an artifact. The loop is `climb`, the saga is `sell` and the agent is `buyer`. [test_registration.py](../tests/conformance/test_registration.py) declares them in Python. `settings` shows selected parts of the text in the artifact. For an agent it names the model, the instructions, the tools, the limits and what each tool may use, without empty grants.
- In `policies.json` the command is the kind of request. Rules can be the name of a valid case in [rules.json](../tests/contracts/rules.json). A compiled term lists its part, condition, name, units, event, rate and duration, in the order that the [compiler](../packages/runtime/src/mz_workflows_runtime/rules.py) sorts them.

## Porting to Rust

1. Generate the messages from the schema and pass the contract fixtures and frames. Everything else depends on canonical text.
2. Implement the commands as methods and the events as enums. No callbacks, clock or I/O are needed.
3. Write one loop that reads a step, calls the command, compares the result or error, and then takes every ready batch. [replay.py](../tests/conformance/replay.py) is that loop in Python.
4. Run `batches.json`, `keys.json`, `provider.json`, `loops.json` and `saga.json` first. They stand alone. Then run `invocation.json`, `tools.json` and `agent.json`.
5. For an SDK, declare the application of `generated.json`, leave out the same fields and compare. The core does not need this file.
6. `registration.json` and `policies.json` matter only for a port of the runtime.

The vectors do not cover the memory of 128 reads and 128 answers for each call. A smaller one is valid and asks again more often. They also do not cover how a binding runs user code or uses the socket.

## Changing a vector

The files are written by hand. Work out the expected result from the contract, because output copied from an implementation only shows that it agrees with itself. Add a case for each new behavior and keep it short. No command regenerates these files. The [contract fixtures](contracts.md#fixtures) and the protocol fixtures have generators, which the check never runs.
