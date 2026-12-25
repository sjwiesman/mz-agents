# Conformance vectors

The JSON files below say what the [core of a worker](protocol.md#the-workers-core), the policy compiler and the registration of an SDK do, in a form that any language can read. Check them from the root of the repository. Neither script needs a database or writes a fixture.

```sh
bash scripts/check_vectors.sh      # the reference core, the runtime and the Python SDK
bash scripts/check_sdk_core.sh     # the Rust core, native and Wasm
```

The first script runs the [reference core](#the-reference-core) in an environment without the SDK and the runtime. It checks registration and compiled rules in a second environment, which has the runtime and its dependencies but no SDK and neither core. The Python SDK then checks the generated declarations. The second builds and tests the [Rust core](../sdk-core/README.md) that every SDK runs. It needs Rust, its Wasm target and Node.

A binding embeds the Rust core, so it does not implement the commands in these files. To write one, start with [the SDK core](sdk-core.md#write-a-binding).

## Files

| File | Covers |
| --- | --- |
| [invocation.json](../tests/conformance/invocation.json) | Reads, calls, freezes, groups, malformed replies, suspension, decisions and compensation |
| [tools.json](../tests/conformance/tools.json) | The grants of an agent's tool, repeated requests and unknown outcomes |
| [saga.json](../tests/conformance/saga.json), [loops.json](../tests/conformance/loops.json), [agent.json](../tests/conformance/agent.json) | The state machines for sagas, loops and agents |
| [provider.json](../tests/core/provider.json) | The handler that a request needs, and the outcome that its end stands for |
| [keys.json](../tests/conformance/keys.json) | The key that identifies a request |
| [batches.json](../tests/conformance/batches.json) | Where a batch ends, and the limit on facts |
| [policies.json](../tests/conformance/policies.json) | Logical rules and the policies they compile to |
| [registration.json](../tests/conformance/registration.json) | What the runtime tells its engine about an installed application |
| [generated.json](../tests/conformance/generated.json) | The declarations that an SDK makes of a loop, a saga and an agent |

The [contract fixtures](contracts.md#fixtures) cover canonical values, schemas, identities, rules and the bytes and ID of an application. The [frames](../tests/protocol/frames.txt) cover the bytes of the protocol, and the [traces](../tests/protocol/traces.json) cover whole exchanges between the runtime and a worker.

`provider.json` and `generated.json` have applications of their own. Every other case uses the one in [tests/contracts/application.json](../tests/contracts/application.json). The core cases append the declarations in [tests/conformance/application.json](../tests/conformance/application.json) to its lists.

## What checks the Rust core

The Rust core has the interface of [host.proto](../sdk-core/proto/host.proto), and not the commands in these files. Its tests replay some of the files. For the rest they drive similar behavior through host operations.

| Area | How Rust is checked |
| --- | --- |
| `loops.json`, `saga.json`, `agent.json` | [test_plans.py](../sdk-core/tests/test_plans.py) replays every case on native and Wasm. With `MZ_PLAN_HOSTS=1` it adds the Python extension and Java |
| `generated.json` | [test_expansion.py](../sdk-core/tests/test_expansion.py) compares the expanded declarations with the file and with the Python SDK |
| Values, identities, rules and applications of the contracts | Tests in the crate, [test_rules.py](../sdk-core/tests/test_rules.py) and [test_parity.py](../sdk-core/tests/test_parity.py) |
| Traces | [test_parity.py](../sdk-core/tests/test_parity.py) and [test_effects.py](../sdk-core/tests/test_effects.py) |
| `tools.json` | Not replayed. [test_tools.py](../sdk-core/tests/test_tools.py) gives its own cases to Rust and to the reference core, and compares facts and answers |
| `invocation.json`, `provider.json` | Not replayed. [test_effects.py](../sdk-core/tests/test_effects.py) and [test_decisions.py](../sdk-core/tests/test_decisions.py) have cases of their own |
| `keys.json`, `batches.json` | Not replayed. The identities of the contracts cover how a key is written |
| `policies.json`, `registration.json` | They belong to the runtime |

**A new case in a file that is not replayed says nothing about Rust.** Add a test to `sdk-core/tests` as well.

## Cases

A case of the core is a list of steps for one machine. [The runtime files](#the-runtime-files) have a format of their own. Each step has one command with its arguments by name, and what comes of it.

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

Three more files have a shape of their own.

- `provider.json` has two groups of independent cases. In `commands` a request `frame` gives the kind of handler, its name, its timeout and the values it takes. In `outcomes` the `kind` of a handler and the `event` that ended it give an `Outcome` message. The events are `returned`, `invalid`, `timedout` and `raised`. Every `error` is of the kind `protocol`, so a case has only its message. [The SDK core](sdk-core.md#call-providers) explains the kinds and events under their names in host.proto.
- A case in `batches.json` stages facts and then flushes. `[65, 1]` in `facts` stands for 65 facts of the form `{"end": {"result": "x"}}`, whose text is one `x` long. Each batch is its first ordinal and its number of facts.
- `generated.json` is one application as ProtoJSON without its schemas, so it is not an artifact. The loop is `climb`, the saga is `sell` and the agent is `buyer`. [test_registration.py](../tests/conformance/test_registration.py) declares them in Python. `settings` shows selected parts of the text in the artifact. For an agent it names the model, the instructions, the tools, the limits and what each tool may use, without empty grants.

## The runtime files

`registration.json` and `policies.json` say what the runtime tells its engine, by meaning and not by row. A runtime with another engine can use them unchanged. It needs a function like [runtime_rows.py](../tests/conformance/runtime_rows.py), which turns its own rows into these facts and rejects any row that has no place here. The exact rows of this runtime are in [test_artifact.py](../tests/runtime/test_artifact.py).

Every field is present. `null` says that there is no value, so `"reserve_ms": null` never holds a place and `"reserve_ms": 0` holds one at once. An object with one key such as `{"granted": {}}` is an alternative with its name as the key. Compare results as canonical JSON, where `1`, `1.0` and `true` differ.

### Installation

`facts` lists what one installation adds. Each fact arrives `diff` times at `time`, where 0 is the first closed snapshot of the installation. Compare them as a multiset, so that a repeated fact is an error. Their order means nothing.

| Fact | Meaning |
| --- | --- |
| `driver` | Each row of the view starts the function |
| `saga` | The function can commit an inverse, so it can undo what it acquired |
| `decision`, `page` | The function makes final decisions, and at most `limit` of them for one row |
| `action` | An action, and whether a new target can replace what it holds |
| `local_action` | The engine carries out the action without a provider |
| `inverse` | The action reverses `undoes`, and `answer` is its result as canonical JSON text |
| `lookup` | How long to wait before each question about an unknown outcome |
| `observable` | How long an answer lasts. With `null` it does not expire |
| `tracked` | The engine follows the rows of the view |
| `pool` | The view's field that gives a pool its limit or its price |
| `sample` | The observable that counts a pool |
| `unit` | The number 1, which a constant multiplies. A runtime that stores constants directly has no such fact and leaves it out of the comparison |
| `deployment` | The start of every local operation ID and of every text that refuses a request. A nonce is 32 lowercase hex digits, drawn anew by each installation. Check that first, then compare it as `$nonce` |

### Policies

The command of a step is the kind of request: `call`, `decision` or `allocation`. Steps are independent. `rules` is ProtoJSON or the name of a valid case in [rules.json](../tests/contracts/rules.json), and `settings` is the `RuleSettings` of the declaration. The other arguments are optional.

| Argument | Meaning |
| --- | --- |
| `release` of a call | Compile the rules for undoing a hold |
| `firm` of a call | `false` for an observation, which cannot refuse |
| `accept`, `release` of a decision | The label that accepts a review, and the labels that release it |
| `applied` of an allocation | A provider uses up what it takes |

Each step has either `gives` or `error`. `"gives": null` means that the request has no rules.

- **`defer_ms`** delays the place in line. **`reserve_ms`** is how long others can pass before the request holds its place.
- **`conditions`** must each come to at most zero. A failure waits or refuses. They are in the order of their numbers, which start at 0. Every check comes first in the order of the request. Then comes one condition for each pool key that the request takes from, in the order of its first take. A condition without terms is left out and keeps its number.
- **`sizes`** are amounts that must not be negative. The request waits while one is. Their order means nothing.
- **`taking`** is the pool key that an allocation takes from. An allocation that gets smaller skips the condition.
- **`postings`** change a balance. Their order means nothing. `when` is `granted`, `held` until the request ends, `refused` by the condition with that number, or `ended` as an outcome or a review label. A change expires after `expires_ms`. With `null` it stands, or ends with the hold.
- **`change`** says how the amount counts. `raise` and `lower` fix it when the change happens, and they stay apart because a possible reduction never makes up for a take. `follow_price` prices it again whenever the price changes.

An `amount` is a sum, so its order means nothing and each value appears once. Multiples of the same value are added first. A constant of zero is left out.

| Term | Value |
| --- | --- |
| `{"constant": 5}` | 5 |
| `{"times": 2, "live": …}` | Twice a live field |
| `{"times": -1, "sampled": …}` | Less the newest count of a sampled pool |
| `{"times": 1, "used": …}` | What requests have taken from a pool |
| `{"times": 1, "undo_used": …}` | What undoing holds has taken, which has a balance of its own |
| `{"times": 1, "count": …}` | The count of a counter |
| `{"estimate": 2000}` | The usage that the provider reports. The hold was for 2000 |

In this posting a call held an estimated 2000 tokens. If it fails, the usage that the provider reports replaces the estimate and counts for a minute.

```json
{
  "when": {"ended": {"as": "failed"}},
  "balance": {"used": {"name": "tokens", "key": "support"}},
  "change": "raise",
  "amount": [{"estimate": 2000}],
  "expires_ms": 60000
}
```

[test_runtime.py](../tests/conformance/test_runtime.py) also gives every text in [values.json](../tests/contracts/values.json) to the runtime. It must accept the valid ones byte for byte and reject the others.

## The reference core

[`mz-workflows-core`](../packages/core/src/mz_workflows_core/) implements the commands of the vectors in Python. It is a second implementation to compare the Rust core with. It is a development dependency. No SDK imports it, and no production worker runs it.

| Machine | Start with | Commands |
| --- | --- | --- |
| [`Invocation`](../packages/core/src/mz_workflows_core/invocation.py) | The declarations by name, `fn`, `args`, `read_at`, `budget`. `root` is the first event | See below |
| [`Walk`](../packages/core/src/mz_workflows_core/loops.py) | State, inputs, and the first position and width of a range | `next`, `resume` |
| [`Saga`](../packages/core/src/mz_workflows_core/saga.py) | Nothing | `next`, `committed`, `reversed` |
| [`Conversation`](../packages/core/src/mz_workflows_core/agent.py) | Limits and the state of a run | `next`, `request`, `replied`, `unanswered`, `accepted`, `rejected`, `propose`, `used` |
| None, for [provider calls](../packages/core/src/mz_workflows_core/provider.py) | | `assigned`, `command`, `outcome` |

`Walk`, `Saga` and `Conversation` correspond to the machines `loop`, `saga` and `agent` of `mz_plan`. The next table helps to compare a case of `Invocation` with a session of the Rust core.

| Command | Host operation |
| --- | --- |
| `take`, `receive` | `Output.frames`, `Input.frame` |
| `read`, `call`, `clock`, `sleep`, `complete`, `decide`, `compensate`, `enter_tool`, `leave_tool` | The operation of the same name |
| `authorize`, `claim`, `declare` | `declare`. The core asks for the rules with `RunPolicy` |
| `observe`, `questions`, `wait` | `observe`, `wait`. The core asks for the rules of each observation with `RunPolicy` |
| `answer` | `inspect` |
| `recall` | None. `declare` returns a handle for the earlier answer |
| `pause`, then `suspend` | `pause`, which ends the call |
| `suspend` after `Blocked` or `sleep` | `unwound` |
| `stopped` | `Rejected` with `CODE_STOPPED` |
| `close` | `abort` |

Numbers and most error messages differ between the two. In the reference core, calls and handles share one sequence for an invocation. In a Rust session tokens and handles are separate, and tokens go on across jobs.

### Two traces

In the first, `support` asks `quote` the same question twice. It is a case in [invocation.json](../tests/conformance/invocation.json). The [host operations](../sdk-core/proto/README.md#drive-a-session) show the same exchange with the Rust core.

| Command | Returns | Batch to send |
| --- | --- | --- |
| Start with `support` and `{}` | `Enter(1, "support", "{}")` | |
| `call(1, "quote", '["pen",2]')` | Nothing | First 1: `lookup` |
| `receive(found)` with a reference and no result | `Enter(2, "quote", '["pen",2]')` | |
| `complete(2, '"4.00"')` | `Returned('"4.00"')` for call 1 | |
| `call(1, "quote", '["pen",2]')` | `Returned('"4.00"')` | |
| `complete(1, '"8.00"')` | `Finished(4)` | First 2: `end`, `repeat`, `end` |

The answer to the second call comes from memory, and the `repeat` tells DDIR about it.

The second trace waits for an action that has not run yet.

| Command | Returns | Batch to send |
| --- | --- | --- |
| Start with `support` and `{}` | `Enter(1, …)` | |
| `declare(1, "purchase", "commit", target)` | Handle 2 | |
| `wait(1, [2], [])` | Nothing | First 1: `declare`, `fetch` with `effects: [1]` |
| `receive(values)` with one empty answer | `Blocked` | |
| `suspend(1)` | `Finished(3)` | First 3: `end` with `suspended` |

The invocation is over, and nothing of it stays in the worker. DDIR assigns the action as separate work, possibly to another worker. Once its receipt is visible, a new `Invoke` runs `support` from the top. The same `wait` then returns `Answered`.

## Implementing the commands

This matters only for another core that has these commands, and not for a binding.

1. Generate the messages from the schema and pass the contract fixtures and frames. Everything else depends on canonical text.
2. Write one loop that reads a step, calls the command, compares the result or error, and then takes every ready batch. [replay.py](../tests/conformance/replay.py) is that loop in Python.
3. Run `batches.json`, `keys.json`, `provider.json`, `loops.json` and `saga.json` first. They stand alone. Then run `invocation.json`, `tools.json` and `agent.json`.

The vectors do not cover the memory of 128 reads and 128 answers for each call. A smaller one is valid and asks again more often. They also do not cover how a host runs user code or uses the socket.

## Changing a vector

The files are written by hand. Work out the expected result from the contract, because output copied from an implementation only shows that it agrees with itself. Add a case for each new behavior and keep it short. No command regenerates these files. The [contract fixtures](contracts.md#fixtures) and the protocol fixtures have generators, which the check never runs.
