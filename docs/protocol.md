# Pinned function evaluation

This branch uses version 5 of the [worker protocol](../proto/mz_workflows_contracts/protocol/runtime.proto). Upgrade the runtime and workers together. The [SQL reference](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/docs/protocol.md) documents the earlier protocol.

Use a trusted local worker. Application code must be deterministic. The protocol can verify granted access and the structure of the supplied evidence. It cannot prove that arbitrary code computed its answer correctly.

## Worker concurrency

Run one runtime for the installed [artifact](contracts.md). The runtime loads it from the database and never imports application code. Each worker opens one binary WebSocket at `/connect` and sends a `Hello` with the protocol version and, in `manifest`, the fingerprint of its artifact. The runtime rejects mismatches before assigning a slot. A slot belongs to one connection for the session. Configure the number of slots with `mz-workflows run --workers`.

[Assignment](../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) pairs waiting jobs with free slots. A job occupies one owner or one service resource. The assignment ID consists of the slot and its starting Materialize timestamp. Every response must echo this ID. That timestamp pins all reads and is the workflow's `ctx.read_at`. Later assignments on the same slot have different IDs.

The [pump](../packages/runtime/src/mz_workflows_runtime/engine.py) forwards source edits at their original timestamps. It seals only complete cuts. A single progress message can close several distinct event times. The pump drains tails in timestamp order, retains the oldest active lookup pin and publishes the changes at each timestamp in one Materialize transaction. Public outputs can lag current application inputs.

## Ordered facts

An `Invoke` supplies the owner, function and arguments. The worker runs that question and streams one or more `Batch` messages. The first ordinal is 1. Each subsequent batch starts at the next ordinal. A fetch or lookup ends its batch and receives one response. Batches of other facts need no acknowledgment.

| Fact | Meaning |
| --- | --- |
| `fetch` for a row | Read an authorized source and key. The runtime records the pinned read and returns a read ID. A missing payload, blocked source and present JSON `null` are distinct. |
| `reread` | Use a previous read ID from this call again at a new position. |
| `lookup` | Ask a registered child question. The runtime supplies an occurrence reference. A hit also supplies the result. On a miss the next facts execute under the new child grant. |
| `repeat` | Cite an earlier child reference from the same caller. DDIR verifies its first use and resolves the dependency. |
| `declare` | Declare a lifecycle, action and target once, with the [rules](#rules) of the request. The fact ordinal is the declaration ID. |
| `fetch` for a group | Ask for receipts by declaration ID and observations by name, arguments and rules. The response preserves order within each list. |
| `compensate` | Name an earned forward declaration. The runtime derives the inverse target from the pinned receipt and the rules from that declaration. This fact's ordinal names the new declaration. |
| `end` | Return a value or a final decision with its rules, or report a suspension. Retire the current grant and resume its caller. |

For example, a root asks for a price, the child reads West and returns 4, and the root uses the same child again. The five facts are a lookup, a fetch, the child's return, a repeat and the root's return of 8. A single `Finish(count=5)` completes the entire invocation. Before finish neither the child nor the root is available for reuse.

The [relay](../packages/runtime/src/mz_workflows_runtime/stream.py) checks access before serving data or looking at rules. It validates the values a worker sends as [canonical JSON](contracts.md) of the schemas in the artifact. Rows from Materialize keep their original text. It derives resource identity and operation provenance itself. The worker supplies the rules, which say what a request takes. Application values remain JSON. The engine uses the same fixed records for every deployment.

A pinned lookup never waits for the next source cut. A value in `rows` answers directly. On a miss the relay checks the source-wide block at the same pin before reporting absence. An ordinary call uses `reuse`. A step uses `steps`, where a seal takes precedence over a live answer. Only a sealed step lets the calling workflow continue immediately.

The worker flushes before a dependent request, at 64 facts, around 64 KiB or at completion. The runtime streams bounded chunks into the pump and applies backpressure. A frame is limited to 8 MiB. The relay permits up to 512 active grants, 262,144 worker facts, 262,144 projected facts and 64 MiB of projected payload per assignment. A single projected fact can contain up to 8 MiB. [Projected payload](#projected-payload) says what counts. Oversized attempts fail. The SDK retains the live stack and at most 128 memoized reads and 128 compute answers per frame. Declaration bindings survive only until their declaring frame closes.

### Projected payload

The limits of 8 MiB and 64 MiB count what a fact means. How the engine stores it makes no difference, so another runtime accepts and rejects the same replies. Each projected fact counts a fixed number of bytes and the UTF-8 length of its texts. An absent text counts nothing, just like an empty one. A number, a flag or an option is part of the fixed size whether it is present or not. The call that a fact belongs to counts nothing. A size may equal its limit.

| Projected fact | Fixed | Texts |
| --- | --- | --- |
| `lookup` or `repeat` | 16 | The occurrence of the child |
| The answer to a `lookup` that is reused, in addition | 0 | The occurrence, function, arguments and result. A sealed answer projects nothing |
| `fetch` for a row | 16 | The source, the key and the payload of the reply |
| `reread` | 16 | |
| `declare` or `compensate` | 40 | The resource ID, action, key and target. For `compensate` they are those of the inverse |
| `compensate`, in addition | 16 | |
| Each sampled pool key that an allocation with `applied_by` uses | 0 | The resource ID, target, pool, key and the resource ID of the provider's action |
| Each effect in a group | 40 | The operation ID if there is an answer, and the receipt if this workflow acquired it. A refusal or an unknown outcome does not count its text. An unknown outcome counts 8 bytes more than its operation ID |
| Each observation in a group | 56 | The observation ID, name, arguments and the text of the answer |
| Each member of a group whose answer is withheld, instead | 24 | |
| The rules of one request or decision, unless they are empty | 24 | The resource ID and target of a request, and the [terms](#terms-of-rules) |
| `Final` | 56 | `Until.source`, `Until.accept` and `otherwise` |
| Each result of a `Final`, one for each member of a page | 8 | The result |
| Each entry of `Until.release` | 0 | The label and the value |
| `end` | 32 | The function, the arguments of a compute, and the returned value or `Final.result`. A driver row does not count |

A final result therefore counts twice, once for its `end` and once as results. The occurrence of a child is the ordinal of its `lookup` in decimal. Resource and observation IDs are the [digests](contracts.md#identity). A hold of a provider's action projects its rules twice, for the hold and for its release. An observation projects its rules only if its answer is not withheld. A request that is sent again counts again, with its rules.

#### Terms of rules

The terms are those of the compiled [policy](conformance.md#policies). Each counts 32 bytes and these texts:

| Part of a term | Bytes |
| --- | --- |
| A constant | 0 |
| A live field | Its view, field and key, and 2 |
| The newest count of a sampled pool | The pool and key, and 2 |
| The usage that a provider reports | 6 |
| The balance of a pool or counter | Its name and key, and 1. The balance for undoing holds counts 8 more |

- A **condition** has a term for each value or balance in its amount. Multiples of the same one are added first, and a sum of zero is left out. Each term counts 6 more if a failure refuses, and the pool, key and 1 if the condition has `taking`.
- A **size** has a term for each value in its amount. Each counts 4 more, and `taking` as in a condition. Equal sizes with the same `taking` count once.
- A **posting** has a term for each value in its amount, which counts the value and the balance. Each counts 5 more for `granted`, 4 for `held`, 6 for `refused` and the length of the outcome or label for `ended`. Equal terms count once. Terms that differ in their number, such as takes of 2 and 3 units, count separately, although the policy format adds them up.

For example, a call that takes one unit of `stock/a` from a pool of 10 has five terms. The constant and the balance of the condition count 32 and 39 bytes. The postings `held`, `done` and `failed` count 43, 43 and 45.

## The worker's core

The [core](../packages/core/src/mz_workflows_core/invocation.py) is the part of a worker that is the same in every language. It is a state machine over the application, canonical JSON and protocol messages. It orders and batches facts, keeps the call stack, checks grants, remembers reads and answers, groups waits and decides how each call ends. It runs no user code and does no I/O.

A binding calls a command for each request of the user's code. The command returns an [event](../packages/core/src/mz_workflows_core/events.py), or nothing if the runtime has to answer first. The binding then sends every staged batch and passes the reply back. [The Python binding](../src/mz_workflows/sdk/worker.py) owns the user's functions, types and policies, the greenlet that lets `ctx.read` wait, and the WebSocket. After an error or a cancellation it closes the core, so user code that unwinds cannot send anything more.

The core also owns each suspension. Once a call has to stop, the core accepts only the command that suspends it, for the original reason. User code that catches the exception of the binding cannot declare more work or return a result instead. An unknown outcome does not stop a call by itself, so user code can catch `EffectUnknown` and go on.

## Rules

The worker evaluates the policy of a request and sends the result as [logical rules](contracts.md#rules) in `Declaration.rules`, `Query.rules` or `Final.rules`. It does so once for each fact, on the target, arguments or driver row as they are on the wire. The runtime never runs a policy.

- The field is present exactly when the application declares rules for that action, observable or decision, even if the policy yields none. The relay rejects a missing or unexpected field, after it has checked that the caller may make the request at all.
- Rules name pools, counters and live fields. Their limits, prices and windows, and the place in line, come from the application. The [compiler](../packages/runtime/src/mz_workflows_runtime/rules.py) checks names and bounds and turns the rules into the rows that DDIR stores.
- One assignment can send the same request twice only with the same rules.
- The release of a hold follows the rules that the hold was declared with. A compensation follows the rules of the forward declaration it names, and the worker sends none for it.

The worker chooses the keys and amounts. The relay can tell that a rule is well formed, and not that it is the one the application's policy yields.

## Finish and publication

[Staging](../packages/runtime/src/mz_workflows_runtime/ddp/program/intake.ddp) holds provisional rows by assignment. Trusted projections can expand one worker fact into several rows. The relay numbers those rows separately and checks the worker's final count. No batch needs a new Materialize timestamp. Only a finish can obtain a ticket for evaluation.

After finish the pump reads a strict-serializable Materialize timestamp and waits for a new closed cut covering it. Replies receive tickets in arrival order within the cut. DDIR joins the assignment to its original owner, question and pin, including a compute selected for repair. It combines earlier batches with any facts arriving at the finish cut.

[Validation](../packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp) checks sequence coverage, a single assigned root, caller and child links, ordered receipt uses, suspension and reversal order. Occurrence identity distinguishes repeated executions of the same question. When equivalent occurrences agree, the last completion supplies replacement evidence. DDIR supplies the implicit driver read. The [resolver](../packages/runtime/src/mz_workflows_runtime/ddp/program/resolver.ddp) and [graph](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) determine whether a valid completion still has authority.

A stale assignment cannot settle a successor. An invalid stream cannot publish a partial decision. Completion clears staging even when a proposal loses. A protocol error, timeout or disconnection during an exchange stops the private runtime. Use a fresh installation for another experiment. This branch has no crash recovery or worker reconnection protocol.

## Final returns

A decision reads only declared sources and returns a value or a `Proposal`. The runtime checks the result against the schema in the artifact. For a page it takes the ordered business identities from the driver row and checks that each input has one answer. DDIR checks page membership and resolves the entire page atomically. An edit after the pin can invalidate a permanent proposal even if it restores the same bytes.

## Final allocations and conditional results

The worker evaluates the policy on the pinned driver, whatever the body did to its copy, and sends the rules with the proposal. The runtime compiles them and validates all possible result values, including the fallback and release alternatives. [Admission](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp) tests the rules and the business keys. A proposal that has to wait stays in the engine, and the worker hears nothing more about it. A pending decision binds its review source, acceptance label and release alternatives. Only the first qualifying resolution settles it. A terminal binding survives later edits.

`Final.deadline_ms` is the time at which a decision that still waits for its rules settles for `otherwise`. It requires rules. `Until.timeout_ms` counts from the grant and requires a release value for the label `expired`. The engine selects that value when the time comes. Both fields are positive milliseconds, and leaving one out sets no limit.

## Loops and the work budget

The protocol has no notion of a loop. [The SDK](../src/mz_workflows/sdk/loops.py) builds one from two computes. `climb` is one step. `climb$range` calls the left half of a stretch, then the right half with the state it reached. State and inputs travel as JSON text in the arguments, so a different incoming state is a different question.

The worker's `batch_size` limits how many calls one invocation executes, independently of the transport batch size. Reused answers are free. The default is 128 and the maximum is 1,024. A call beyond the limit ends in a gap, and DDIR assigns a later invocation to that call. The assigned call itself always runs.

## Suspensions

A blocked row, suspended child, missing wait group, future deadline, step, gap or pause can suspend a call. A pause (`End.paused`) means that the call read an unknown outcome and stops until it is settled. DDIR rejects a pause in a call that read none. A deadline must be later than the assignment pin. A group requested with `ctx.all` consumes its replies together. A definitive refusal is a terminal answer.

A single member uses direct peeks for the shared and private receipt keys. For two or more members, a [temporary DDIR program](../packages/runtime/src/mz_workflows_runtime/ddp/waits.ddp) joins the requested positions to the receipt index at the assignment pin. If any member is missing, DDIR returns only missing positions. The worker receives an empty answer for every member. Otherwise DDIR returns every answer and the relay checks any compensation grant against the active owner.

The relay stages the group bounds and one fact per position. A withheld position carries no value, operation, grant or price. At finish DDIR checks coverage, rejects any mix of disclosed and pending members, and records only missing members as waits. An intervening settlement can wake the workflow but cannot change that choice.

A saga can reverse its own successful forward commits after a refusal. The worker keeps declaration IDs for the earned prefix. DDIR checks the receipt at each position, reverse order and the stopping point after a failed inverse. The provider receives the original target and receipt from the trusted binding.

## Observations and seals

Observation identity includes the build, owner, observable, version and canonical arguments. The runtime computes this identity as an [ID](contracts.md#identity) in the namespace `observe`. The value is a list of those five texts in that order. Resource identity is an ID in the namespace `resource` of the list of action and key. The worker receives only the callable and arguments for provider execution. DDIR tracks expiry and compares consumed answers.

A step first checks for a seal at the pin. A sealed result resumes the workflow immediately. Otherwise the workflow suspends on the requested child. DDIR seals only a valid step with current authority and schedules the continuation. Ordinary calls remain reactive.

## Allocation actions

The [allocation rules](../packages/runtime/src/mz_workflows_runtime/ddp/program/allocations.ddp) compare requests against current authority and the shared [balances](../packages/runtime/src/mz_workflows_runtime/ddp/program/ledger.ddp). A held amount supports replacement, release or promotion. A local allocation and its balance and history publish together. Its receipt becomes visible at the next timestamp, alongside any source edits there.

### Sampling what is left

A sampled pool uses a provider count with a pinned start. DDIR discards a count that overlaps an application and waits for a clean sample. A failed count cannot establish availability.

## Provider requests and settlement

DDIR reserves the offer and usage bound when assigning service. The runtime requests authorization at a fresh source fence. [Delivery](../packages/runtime/src/mz_workflows_runtime/ddp/program/delivery.ddp) compares the reserved offer with current authority and emits one [disposition](../packages/runtime/src/mz_workflows_runtime/ddp/program/dispatch.ddp) keyed by assignment.

| Disposition | Runtime action |
| --- | --- |
| `send` | Dispatch the supplied command with its stable operation ID and registered handler arguments. |
| `skip` | Acknowledge the withdrawn request without a provider call or delivery record. |
| `transfer` | Acknowledge promotion without a provider call. DDIR carries forward the original receipt and operation identity. |

All three require a separately fenced settlement. Withdrawal after a send cannot erase the obligation to settle it. For external calls the worker echoes the operation ID and assignment. The runtime validates the receipt or definitive refusal and any reported usage. Omitted usage keeps the estimate. Explicit zero releases the reservation. There is no automatic resend.

`Outcome.unknown` says that an action may have happened, and why nobody knows. It frees the worker like any reply, and [doubts.ddp](../packages/runtime/src/mz_workflows_runtime/ddp/program/doubts.ddp) keeps the resource closed. A reader saves that it relied on this operation in doubt, and settling the operation makes that evidence definitive. The operation ID stays the same, and the reader runs again once. `Frame.inquire` carries the original `Act` to a lookup handler. A row in `mw.settlements` has the same effect. The first answer wins, and a person goes before a lookup in the same cut. An unknown or retryable outcome of an observable stops the experiment, and so does a retryable outcome of an action.

## Maintenance

Run one `mz-workflows maintain` at a time. [Maintenance](../packages/runtime/src/mz_workflows_runtime/maintenance.py) retires bounded pages of superseded mirror rows identified by the indexed obsolete view. If blind retractions are available it uses them. Otherwise it deletes the selected versions by key. The runtime trims DDIR lookup history separately as assignment pins advance.

See the [binary fixtures](../tests/protocol/frames.txt), [identity vectors](../tests/protocol/vectors.json), [stream tests](../tests/ddir/test_stream.py) and [formal model](../formal/MODEL.md#worker-facts).
