# Pinned function evaluation

This branch uses version 2 of the [worker protocol](../proto/mz_workflows/protocol/runtime.proto). Upgrade the runtime and workers together. The [SQL reference](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/docs/protocol.md) documents the earlier protocol.

Use a trusted local worker. Application code must be deterministic. The protocol can verify granted access and the structure of the supplied evidence. It cannot prove that arbitrary code computed its answer correctly.

## Worker concurrency

Run one runtime for the installed manifest. Each worker opens one binary WebSocket at `/connect` and sends a `Hello` containing its manifest and version. The runtime rejects mismatches before assigning a slot. A slot belongs to one connection for the session. Configure the number of slots with `run --workers`.

[Assignment](../src/mz_workflows/runtime/ddp/program/assignment.ddp) pairs waiting jobs with free slots. A job occupies one owner or one service resource. The assignment ID consists of the slot and its starting Materialize timestamp. Every response must echo this ID. That timestamp pins all reads and is the workflow's `ctx.read_at`. Later assignments on the same slot have different IDs.

The [pump](../src/mz_workflows/runtime/engine.py) forwards source edits at their original timestamps. It seals only complete cuts. A single progress message can close several distinct event times. The pump drains tails in timestamp order, retains the oldest active lookup pin and publishes the changes at each timestamp in one Materialize transaction. Public outputs can lag current application inputs.

## Ordered facts

An `Invoke` supplies the owner, function and arguments. The worker runs that question and streams one or more `Batch` messages. The first ordinal is 1. Each subsequent batch starts at the next ordinal. A fetch or lookup ends its batch and receives one response. Batches of other facts need no acknowledgment.

| Fact | Meaning |
| --- | --- |
| `fetch` for a row | Read an authorized source and key. The runtime records the pinned read and returns a read ID. A missing payload, blocked source and present JSON `null` are distinct. |
| `reread` | Use a previous read ID from this call again at a new position. |
| `lookup` | Ask a registered child question. The runtime supplies an occurrence reference. A hit also supplies the result. On a miss the next facts execute under the new child grant. |
| `repeat` | Cite an earlier child reference from the same caller. DDIR verifies its first use and resolves the dependency. |
| `declare` | Declare a lifecycle, action and target once. The fact ordinal is the declaration ID. |
| `fetch` for a group | Ask for receipts by declaration ID and observations by name and arguments. The response preserves order within each list. |
| `compensate` | Name an earned forward declaration. The runtime derives the inverse target from the pinned receipt. This fact's ordinal names the new declaration. |
| `end` | Return a value, a final decision or a transition, close a structural range, or report a suspension. Retire the current grant and resume its caller. |

For example, a root asks for a price, the child reads West and returns 4, and the root uses the same child again. The five facts are a lookup, a fetch, the child's return, a repeat and the root's return of 8. A single `Finish(count=5)` completes the entire invocation. Before finish neither the child nor the root is available for reuse.

The [relay](../src/mz_workflows/runtime/stream.py) checks access before serving data or calling application policy. It validates canonical values against the registered schemas. Resource identity, charges, allocations and operation provenance come from trusted code and pinned data. Application values remain JSON. The engine uses the same fixed records for every deployment.

A pinned lookup never waits for the next source cut. A value in `rows` answers directly. On a miss the relay checks the source-wide block at the same pin before reporting absence. An ordinary call uses `reuse`. A step uses `steps`, where a seal takes precedence over a live answer. A range uses `range_reuse`. Only a sealed step lets the calling workflow continue immediately.

The worker flushes before a dependent request, at 64 facts, around 64 KiB or at completion. The runtime streams bounded chunks into the pump and applies backpressure. A frame is limited to 8 MiB. The relay permits up to 512 active grants, 262,144 worker facts, 262,144 projected facts and 64 MiB of projected payload per assignment. A single projected fact can contain up to 8 MiB. Oversized attempts fail. The SDK retains the live stack and at most 128 memoized reads and 128 helper answers per frame. Declaration bindings survive only until their declaring frame closes.

## Finish and publication

[Staging](../src/mz_workflows/runtime/ddp/program/intake.ddp) holds provisional rows by assignment. Trusted projections can expand one worker fact into several rows. The relay numbers those rows separately and checks the worker's final count. No batch needs a new Materialize timestamp. Only a finish can obtain a ticket for evaluation.

After finish the pump reads a strict-serializable Materialize timestamp and waits for a new closed cut covering it. Replies receive tickets in arrival order within the cut. DDIR joins the assignment to its original owner, question and pin, including a helper or range selected for repair. It combines earlier batches with any facts arriving at the finish cut.

[Validation](../src/mz_workflows/runtime/ddp/program/validation.ddp) checks sequence coverage, a single assigned root, caller and child links, ordered receipt uses, suspension, ranges and reversal order. Occurrence identity distinguishes repeated executions of the same question. When equivalent occurrences agree, the last completion supplies replacement evidence. DDIR supplies the implicit driver read. The [resolver](../src/mz_workflows/runtime/ddp/program/resolver.ddp) and [graph](../src/mz_workflows/runtime/ddp/program/graph.ddp) determine whether a valid completion still has authority.

A stale assignment cannot settle a successor. An invalid stream cannot publish a partial decision. Completion clears staging even when a proposal loses. A protocol error, timeout or disconnection during an exchange stops the private runtime. Use a fresh installation for another experiment. This branch has no crash recovery or worker reconnection protocol.

## Final returns

A decision reads only declared sources and returns a value or a `Proposal`. The runtime decodes the result against the registered schema. For a page it also checks that the driver decoder preserves the ordered business identities and that each input has one answer. DDIR checks page membership and resolves the entire page atomically. An edit after the pin can invalidate a permanent proposal even if it restores the same bytes.

## Final allocations and conditional results

The runtime evaluates the registered policy on the pinned driver and sends its rules with the proposal. It validates all possible result values, including the fallback and release alternatives. [Admission](../src/mz_workflows/runtime/ddp/program/admission.ddp) tests the rules and the business keys. A proposal that has to wait stays in the engine, and the worker hears nothing more about it. A pending decision binds its review source, acceptance label and release alternatives. Only the first qualifying resolution settles it. A terminal binding survives later edits.

`Final.deadline_ms` is the time at which a decision that still waits for its rules settles for `otherwise`. It requires rules. `Until.timeout_ms` counts from the grant and requires a release value for the label `expired`. The engine selects that value when the time comes. Both fields are positive milliseconds, and leaving one out sets no limit.

## Incremental ranges

A range question identifies a transition, scope, loop name, inputs, state, start and power-of-two width. Only a unit transition executes the body and returns an outgoing state. A structural range uses its left half, then the right half seeded by the left result if execution continues. DDIR validates descent, continuity and stopping and derives the boundary from the last child. Cached boundaries can replace entire subtrees.

The worker's `batch_size` controls transition work per invocation independently of the transport batch size. The default is 128 and the maximum is 1,024. Exhaustion produces a gap that DDIR can assign for repair. A unit repair executes even with a `batch_size` of zero.

## Suspensions

A blocked row, suspended child, missing wait group, future deadline, step, gap or pause can suspend a call. A pause (`End.paused`) means that the call read an unknown outcome and stops until it is settled. DDIR rejects a pause in a call that read none. A deadline must be later than the assignment pin. A group requested with `ctx.all` consumes its replies together. A definitive refusal is a terminal answer.

A single member uses direct peeks for the shared and private receipt keys. For two or more members, a [temporary DDIR program](../src/mz_workflows/runtime/ddp/waits.ddp) joins the requested positions to the receipt index at the assignment pin. If any member is missing, DDIR returns only missing positions. The worker receives an empty answer for every member. Otherwise DDIR returns every answer and the relay checks any compensation grant against the active owner.

The relay stages the group bounds and one fact per position. A withheld position carries no value, operation, grant or price. At finish DDIR checks coverage, rejects any mix of disclosed and pending members, and records only missing members as waits. An intervening settlement can wake the workflow but cannot change that choice.

A saga can reverse its own successful forward commits after a refusal. The worker keeps declaration IDs for the earned prefix. DDIR checks the receipt at each position, reverse order and the stopping point after a failed inverse. The provider receives the original target and receipt from the trusted binding.

## Observations and seals

Observation identity includes the build, owner, observable, version and canonical arguments. The runtime computes this identity. The worker receives only the callable and arguments for provider execution. DDIR tracks expiry and compares consumed answers.

A step first checks for a seal at the pin. A sealed result resumes the workflow immediately. Otherwise the workflow suspends on the requested child. DDIR seals only a valid step with current authority and schedules the continuation. Ordinary calls remain reactive.

## Allocation actions

The [allocation rules](../src/mz_workflows/runtime/ddp/program/allocations.ddp) compare requests against current authority and the shared [balances](../src/mz_workflows/runtime/ddp/program/ledger.ddp). A held amount supports replacement, release or promotion. A local allocation and its balance and history publish together. Its receipt becomes visible at the next timestamp, alongside any source edits there.

### Sampling what is left

A sampled pool uses a provider count with a pinned start. DDIR discards a count that overlaps an application and waits for a clean sample. A failed count cannot establish availability.

## Provider requests and settlement

DDIR reserves the offer and usage bound when assigning service. The runtime requests authorization at a fresh source fence. [Delivery](../src/mz_workflows/runtime/ddp/program/delivery.ddp) compares the reserved offer with current authority and emits one [disposition](../src/mz_workflows/runtime/ddp/program/dispatch.ddp) keyed by assignment.

| Disposition | Runtime action |
| --- | --- |
| `send` | Dispatch the supplied command with its stable operation ID and registered handler arguments. |
| `skip` | Acknowledge the withdrawn request without a provider call or delivery record. |
| `transfer` | Acknowledge promotion without a provider call. DDIR carries forward the original receipt and operation identity. |

All three require a separately fenced settlement. Withdrawal after a send cannot erase the obligation to settle it. For external calls the worker echoes the operation ID and assignment. The runtime validates the receipt or definitive refusal and any reported usage. Omitted usage keeps the estimate. Explicit zero releases the reservation. There is no automatic resend.

`Outcome.unknown` says that an action may have happened, and why nobody knows. It frees the worker like any reply, and [doubts.ddp](../src/mz_workflows/runtime/ddp/program/doubts.ddp) keeps the resource closed. Its evidence is the operation ID with the suffix `:unknown`, so settling the operation under its own ID reruns the reader. `Frame.inquire` carries the original `Act` to a lookup handler. A row in `mw.settlements` has the same effect. The first answer wins, and a person goes before a lookup in the same cut. An unknown or retryable outcome of an observable stops the experiment, and so does a retryable outcome of an action.

## Maintenance

Run one `mz-workflows maintain` at a time. [Maintenance](../src/mz_workflows/runtime/maintenance.py) retires bounded pages of superseded mirror rows identified by the indexed obsolete view. If blind retractions are available it uses them. Otherwise it deletes the selected versions by key. The runtime trims DDIR lookup history separately as assignment pins advance.

See the [binary fixtures](../tests/protocol/frames.txt), [stream tests](../tests/ddir/test_stream.py) and [formal model](../formal/MODEL.md#worker-facts).
