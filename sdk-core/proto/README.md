# Host operations

[host.proto](host.proto) is the private interface between the Rust worker core and the Python or Java SDK that embeds it. The core and its host ship together, so the schema makes no compatibility promise. Applications never see it.

The [plan](../../docs/plans/2026-12-24-rust-sdk-core.md) describes the division of work. A host may support a subset of the Rust operations.

## Entry points

| Function | Returns |
| --- | --- |
| `build(declarations)` | A serialized `BuildResult` containing the canonical artifact and fingerprint or a validation error |
| `expand(request)` | A serialized `BuildResult` after expanding the models, loops, sagas and agents in an [Expansion](expansion.proto) |
| `rules(request)` | A serialized `RuleResult` with normalized logical rules or an error, given a `RuleRequest` |
| `value(request)` | A serialized `ValueResult` with canonical JSON, a key or an error, given a `ValueRequest` |
| `open(artifact bytes)` | A session and a serialized `Output` with the hello frame and `Idle`. An invalid artifact gives `Closed` and no session |
| `step(session, serialized Input)` | A serialized `Output` |
| `close(session)` | Nothing. It releases the session |
| `link()`, `step(link, serialized LinkInput)`, `close(link)` | The [connection](#share-a-connection) that the workers of a process share, and a serialized `LinkOutput` |

The builder accepts a serialized [Application](../../proto/mz_workflows_contracts/application.proto) with declarations in any order. It sorts sets, preserves tuple and identity order, normalizes settings and inlines nonrecursive definitions. The host can write the result to disk without loading a provider. Opening an artifact checks its exact bytes so a worker never changes the fingerprint of an installed application.

A rule request carries the artifact and the [policy output](../../proto/mz_workflows_contracts/rules.proto). The core combines repeated terms, drops zero coefficients and preserves the order of rules and their failure actions. The runtime validates the result independently and compiles the rules. An empty rules message is a successful result with presence.

A value request works outside a session. Use `canonicalize` to normalize arbitrary JSON text. Use `validate` with a serialized Schema to require **already canonical** text. Use `identify` with a Schema and Identity to validate a target and derive its key, including the escaping of compound keys. Pass an empty Identity for a scalar target. The result is plain text for a key and JSON text for the other two operations.

The host owns the socket, the callbacks and all waiting. Each call returns before the host runs a callback or does I/O. The core retains no pointer into host memory. Only the adapter sees native handles and buffers. The host never decodes a frame. [runtime.proto](../../proto/mz_workflows_contracts/protocol/runtime.proto) alone defines the frames.

## Drive a session

Send all `frames` in order, then act on `transfer`.

| Transfer | What the host does | Next input |
| --- | --- | --- |
| `Idle` | Receive an assignment | `frame` |
| `AwaitReply` | Receive a reply | `frame` |
| `Run` | Start the workflow or compute | `read`, `call`, `declare`, `observe`, `wait`, `pause` or `complete` with its token |
| `Resume` | Give the callback its value, handle or outcome | The same |
| `RunPolicy` | Decode a fresh payload and run the policy | `policy_result` with the policy token |
| `RunProvider` | Run the named handler within the timeout | `provider_result` with the provider token |
| `Unwind` | Unwind the callback and run its cleanup | `unwound` with its token |
| `Rejected` | Raise an error where the input came from | Whatever was valid before |
| `Closed` | Unwind all callbacks and close the session | None |

`introduce` is valid before the first `frame`. Its output has a `Hello` with the language and a digest of the code of this worker. Send it instead of the one from `open`. Give equal code an equal digest in every process, and leave it empty if you cannot tell.

`leave` is valid after `Idle` and changes nothing. Its output has the frame that asks the runtime for no more jobs. Take it before the first job and keep it. To stop the worker, send it once, at any time after the hello and also during a job. Go on as before until the runtime closes the connection normally.

`abort` is valid in every state before `Closed`. A step after `Closed` returns the same `Closed` without frames.

In this trace `support` asks `quote` the same question twice.

| Input | Frames | Transfer |
| --- | --- | --- |
| `open` | `Hello` | `Idle` |
| `frame` with `Invoke` | | `Run(1, "support", "{}")` |
| `call(1, "quote", '["pen",2]')` | `Batch` with a lookup | `AwaitReply` |
| `frame` with `Found` and no result | | `Run(2, "quote", '["pen",2]')` |
| `complete(2, '"4.00"')` | | `Resume(1, '"4.00"')` |
| `call(1, "quote", '["pen",2]')` | | `Resume(1, '"4.00"')` |
| `complete(1, '"8.00"')` | `Batch`, `Finish` | `Idle` |

If a row that `quote` reads is blocked, the core answers `Unwind(2)`. `unwound(2)` then gives `Unwind(1)`, and `unwound(1)` gives the last frames and `Idle`.

## Share a connection

All workers of a process use one WebSocket with the subprotocol `mz-workflows.process.1`. A `Link` turns the frames of their sessions into the messages of that socket, and back. [The protocol](../../docs/protocol.md#one-connection-for-each-worker-process) says what is in them.

| Input | When | Output |
| --- | --- | --- |
| `open` with the frame of a hello | A worker starts | `opened` with its number |
| `send` | A session has a frame to send | `quiet`, or `failed` if the frame is too long |
| `end` | The host is done with a worker | `quiet`. The place is free after `over` |
| `next` | The socket can take a message | `message`, or `quiet` if nobody has anything to send or may send it |
| `received` | A message has arrived | `frame` for one of the sessions, `over` for a worker that the runtime has ended, `failed`, or `quiet` |

- Ask for `next` again after every other input, because it can have made something ready. A `message` with `sent` completes a frame of that worker, which is the moment to let it hand over another one.
- `failed` concerns one worker. End it, and go on with the others.
- `broken` is final. Close the socket.
- Calls on one link must not overlap. Give the link to the thread that owns the socket, and pass frames between that thread and the workers.

## Actions and observations

1. A callback declares an action with its token, the action name and a canonical JSON target. The core checks the grant and the key. If the declaration requires a policy, the host runs that policy under its own token and returns serialized logical rules. Rust normalizes them and stages the declaration. The callback receives a handle.
2. A wait takes handles from one callback. The core groups outstanding requests, sends a fetch and waits for one reply. A missing answer unwinds the invocation. On replay, the callback gets fresh tokens and handles. A refusal can be handled in the callback. If an unknown outcome escapes the callback, its host returns `pause` after cleanup.
3. The runtime assigns provider work separately. An action carries an operation ID that the host passes through to the service. A lookup uses that same ID. Only an assignment can request an external write. The provider transfer carries the timeout, and the host supplies the clock and enforces it.
4. The host distinguishes an intentional refusal, a retryable failure, an unknown outcome, an invalid result, a timeout and an unexpected failure. A usage of zero is distinct from an absent usage. Rust maps the event to a wire outcome. A bad receipt after a possible write leaves the effect unknown. The outcome ends the assignment without a `Finish` frame.

See the [native and Wasm examples](../tests/test_effects.py) for the serialized operations and their expected frames.

## Time and decisions

A workflow or compute asks for `Clock` to read the assignment time in epoch milliseconds.
`Sleep` returns `Resume` if its deadline has arrived. Otherwise the host unwinds and the core
ends the assignment with a deadline. A later assignment starts the workflow from the beginning.

A decision gets a read-only callback. Send `Decide` with the proposed result and any review.
For a decision with rules, include the fallback result. The core asks for the policy with
`RunPolicy.decision` set and the original row as input. Return `PolicyResult` as for an action.
The core emits the final proposal. The runtime owns settlement and the ledger.

## Errors

- **`Rejected` changes nothing.** The error goes to the code that made the request, which can catch it. After `CODE_STOPPED` the host unwinds that code again. If the error leaves the callback, the host sends `abort`.
- **An unexpected workflow or policy exception ends its call.** When the callback has ended, the host sends `fail` with its token and a `reason`. The core reports it to the runtime and unwinds the callers. The reason is public, so it holds the type of the exception and its place in the code. The message can hold secrets and stays in the log of the host.
- **An error during `Unwind` does not count.** The suspension came first, so the host logs the error and sends `unwound`.
- **Cancellation sends nothing.** The host waits for an active `step` to return and then sends `abort` with `REASON_CANCELLED`. A late completion gets `Closed`.
- **Other failures of an open job** can put a last failure frame into the output with `Closed`. The host tries to send it.
- **Codes are stable.** Branch on `code` and never on `message`. Treat an unknown code of `Closed` as `CODE_INTERNAL`. Never reuse the number of a code or field.

## Generate

Rust uses `prost-build` with `sdk-core/proto` as its include directory. The prefix `mz_workflows_host` keeps the registered file name unique in a Python process. Use standalone `protoc` for Java because the Python distribution lacks the Java generator.

```sh
out=$(mktemp -d)
uv run --locked python -m grpc_tools.protoc -I mz_workflows_host=sdk-core/proto \
  -I proto --python_out="$out" --pyi_out="$out" mz_workflows_host/{host,expansion}.proto
protoc -I sdk-core/proto -I proto --java_out="$out" host.proto expansion.proto \
  mz_workflows_contracts/{schema,application}.proto
```

A host may set `Input.call_budget` on an assignment, from zero to 1024. This bounds the
nested calls a workflow can execute before it records a gap. The default is 128 on each new
assignment. Cached answers cost nothing. Provider jobs ignore this setting.

## Loops, sagas and agents

The stateless entry point `mz_plan` takes UTF-8 JSON. Each request has a `machine`, an opaque
`state` and one `event`. Begin with null state. Each successful response has `state` for the
next request and `next` for the host. On an error the response contains only `error` and the
host still has its previous state. The snapshot belongs to the same core version and application.
Treat it as trusted internal data. It contains no callback addresses or session pointers.

For example, the first request of a loop can be

```json
{"machine":"loop","state":null,"event":{"start":{"state":"0","inputs":"8"}}}
```

The host sees `{"step":{"position":0,"state":"0","inputs":"8"}}` in `next`. It runs the
named step through the usual compute path, then sends `{"resume":{"reached":{"stopped":false,
"position":1,"state":"3"}}}` as the next event with the saved snapshot. A range is itself
a walk over two parts. The generated computes and their schemas come from `mz_expand`.

Use the fixture events directly. Each entry contains one event alongside its expected `gives`
or `error`. The fixture format omits empty optional fields. The host keeps JSON nulls on the wire.

- [Loop events](../../tests/conformance/loops.json) tell the host which step or range to call.
- [Saga events](../../tests/conformance/saga.json) tell the host which commit to reverse.
  Use `Inspect` after a wait to obtain the terminal answer including `acquired`. A `Compensate`
  refers to the original handle and returns a fresh handle for the inverse. Handles are local to
  a callback. Replay the declarations to obtain fresh handles on a new assignment.
- [Agent events](../../tests/conformance/agent.json) request model turns, tool calls, output
  checks and proposals. The host resolves each name to local code. A tool starts with `EnterTool`,
  a serialized contract Function with its name and grants, and the effects from earlier turns.
  In a generated agent step the name selects the grants that the artifact lists for that tool. These
  apply while it runs and include `climb$range` for a tool that calls the loop `climb`. An unknown
  name or a grant beyond the list gets `CODE_NOT_GRANTED`. In any other function the tool has exactly
  the grants that the host sends, and the function has to cover them.
  `Declare` returns an existing handle for an equal request. A conflicting request gets
  `CODE_DECLINED` and makes no new declaration. `LeaveTool` collects outstanding answers before
  returning `Resume.left`. Report those effects, including unknowns, with the tool result.

The `used` event reports how a tool call ended. The host classifies the end, and the core writes what
the model hears. `left` is required and comes from `Resume.left`. The other fields are optional.

| Field | Send it for | The model hears |
|---|---|---|
| `content` | The result as JSON | The result |
| `acts` | `true` if the tool can hold or commit. The default is `false` | `Done.` if `content` is null and nothing went wrong |
| `failure` | An explicit refusal or error, such as `CODE_DECLINED` | The text unchanged |
| `invalid` | What is wrong with the arguments | `Invalid arguments.` and the text |
| `unexpected` | The type name of any other exception | `The tool failed with KeyError.` |
| `unknown` | The reason of an unknown outcome that ended the tool | A warning not to repeat the action, with the reason |

Send at most one of `failure`, `invalid` and `unexpected`. More than one is an error. Log an unexpected
exception in the host and never send its message, which can hold secrets.

There is one warning even if both `unknown` and `left.unknown` are set. It names both reasons if they
differ, `unknown` first. It follows a failure, and it replaces `content` and `left.refusal`. After this
event the model hears `The tool failed with KeyError.`, the warning and `(timed out)`:

```json
{"used":{"left":{"effects":{},"unknown":"timed out"},"acts":true,"unexpected":"KeyError"}}
```

### Ask a provider

The `model` machine writes the request for OpenAI or Anthropic and reads the response. The host
owns the credentials, the transport and the retries. Every field of a `Request` and a `Reply` is present.
Here is a request with one previous tool call and its result. The nested `reply` shows the shape
of a `Reply`. A final answer sets `output` and has an empty `calls` list. Keep `raw` unchanged
between turns so the provider can recover its signed or encrypted content.

```json
{
  "agent": "dispatch", "account": "west", "instructions": "Choose a dock.", "prompt": "Load A",
  "output": {"type": "object", "properties": {"dock": {"type": "string"}}, "required": ["dock"]},
  "tools": [{"name": "free", "description": "List free docks.", "parameters": {"type": "object"}}],
  "history": [{
    "reply": {
      "calls": [{"id": "1", "tool": "free", "arguments": {}}],
      "output": null, "stopped": null, "detail": "",
      "raw": [{"type": "tool_use", "id": "1", "name": "free", "input": {}}]
    },
    "results": [{"id": "1", "tool": "free", "content": ["B"], "error": false}],
    "note": ""
  }]
}
```

| Event | `next` |
| --- | --- |
| `{"start":{"provider":"openai","model":"gpt-5.2","effort":null,"max_tokens":16000}}` | `{"ready":{"version":"openai-1/gpt-5.2/None/16000"}}` |
| `{"request":{"request":Request}}` | `{"send":{"body":...}}` |
| `{"response":{"body":...}}` | `{"reply":{"reply":Reply,"usage":12}}` or `{"failure":{"message":"..."}}` |
| `{"status":{"code":429}}` | `{"retry":{}}` or `{"failure":{"message":"..."}}` |
| `{"bound":{"request":Request,"max_tokens":16000}}` | `{"bound":{"units":18345}}` |

- The state holds only the settings, so every later event leaves it unchanged. `bound` also works
  with null state.
- The provider is `openai` or `anthropic`. A null `effort` means `medium` for Anthropic and leaves
  the reasoning settings out for OpenAI. The version contains every setting that changes answers.
- The body has no `agent`, `account` or credentials. A field that does not apply is absent. For
  Anthropic the output schema is already in the form that Claude enforces. A host that streams
  adds that itself and passes the collected message to `response`.
- Send `status` for an HTTP status other than success. A `failure` is final, because asking again
  cannot help.
- `usage` is null if the provider did not count it. The whole estimate then stays spent.
- `response` takes the body as JSON or as a string with the original text. Use the text if the
  model can write a number that JSON here cannot hold, such as an integer beyond 64 bits. The turn
  then stops with `schema` and keeps its usage. As JSON, such a body is an `error`.

[The model tests](../tests/test_model_plan.py) show the complete bodies for both providers.

### Compare the hosts

[The replay check](../tests/test_plans.py) compares the encoded response at each step, then
uses a different host's response to drive the next event. Set `MZ_PLAN_HOSTS=1` after building
the Python extension and running `sdk-java/test.sh` to include PyO3 and Java FFM alongside
the C ABI and Wasm.
