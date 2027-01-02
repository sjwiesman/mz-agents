# Pinned function evaluation

The runtime uses version 8 of the [worker protocol](../proto/mz_workflows_contracts/protocol/runtime.proto). Upgrade the runtime and workers together. The [SQL reference](https://github.com/sjwiesman/mz-agents/blob/a63416b7f4b2678349b2f11915764d234c78bd30/docs/protocol.md) documents the earlier protocol.

Use a trusted local worker. Application code must be deterministic. The protocol can verify granted access and the structure of the supplied evidence. It cannot prove that arbitrary code computed its answer correctly.

## Worker concurrency

Run one runtime for the installed [artifacts](contracts.md). The runtime loads them from the database and never imports application code. A worker process opens [one connection](#one-connection-for-each-worker-process) for all of its workers. Each worker sends a `Hello` with the protocol version and, in `manifest`, the fingerprint of its artifact. The runtime rejects a [build that is not deployed or has other code](#builds) before assigning a slot. A slot belongs to one worker and ends with it. The next worker gets a new number. `mz-workflows run --workers` limits how many each build can have at once.

[Assignment](../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) pairs waiting jobs with free slots. The job that has waited longest goes to the worker process that runs the fewest. A job occupies one owner or one service resource. The assignment ID consists of the slot and its starting Materialize timestamp. Every response must echo this ID. That timestamp pins all reads and is the workflow's `ctx.read_at`. Later assignments on the same slot have different IDs.

The [engine](../packages/runtime/src/mz_workflows_runtime/engine.py) forwards source edits at their original timestamps. It seals only complete cuts. A single progress message can close several distinct event times. The engine drains tails in timestamp order, retains the oldest active lookup pin and publishes the changes at each timestamp in one Materialize transaction. Public outputs can lag current application inputs.

## One connection for each worker process

The process connects to `/connect` with the WebSocket subprotocol `mz-workflows.process.1`. Every binary message is a [packet](../proto/mz_workflows_contracts/protocol/packet.proto): the number of a worker and one of these.

| Packet | Direction | Meaning |
| --- | --- | --- |
| `open` | To the runtime | A new worker, with the frame of its `Hello`. The numbers count up from 1 |
| `data` | Both | A piece of a frame, and whether more follows. Every piece but the last has 64 KiB |
| `credit` | To the worker | The runtime has consumed frames that cost this much |
| `end` | Both | The process has nothing more to say for this worker, or the runtime has ended it, with a cause and a reason |

The rest of this document speaks of the frames of one worker. The pieces of a frame keep their order, and the workers do not notice each other:

- **Turns.** Workers that have something to send take turns, one piece at a time, in both directions. A frame of 8 MiB delays the others by one piece.
- **Credit.** A worker starts with 1 MiB. Each piece costs its size and 64 bytes. A worker can begin a frame while it has any credit left, and finishes it even if that costs more. The runtime gives the credit back once the engine is done with the frame. It does so in lumps of at least 256 KiB, so a worker with small frames seldom hears of it. A limit within a frame would wait forever, because the engine takes only whole frames.
- **Nothing is compressed.** That would take the runtime a quarter of a second for a frame of 8 MiB, and every process would wait for it.
- **Reading never waits**, neither for the engine nor for a write. The next frame of a worker reaches the engine once the answers to its last one have left, so a worker that asks without reading fills no memory.
- **The runtime ends each worker exactly once**, and says nothing more about it. It also answers the `end` of a process that way, behind the last frame of the worker. Another worker can take the place only then.

| Cause | What the process does |
| --- | --- |
| `LEFT` | Nothing. The worker wanted that |
| `FULL` | Tries again after 10 seconds |
| `FAILED`, `EXPIRED` | Starts another worker after a second. If that goes on and no job ends, it drains and exits with an error |
| `REFUSED` | Drains and exits with an error. No worker with this build or code can do better |

A worker that breaks one of these limits ends, and the others go on. A packet that nobody can read ends the connection, because it could be from any of them. The connection also ends if a message cannot leave for as long as the longest job may take, or if the process has no worker for as long as a `Hello` may take.

When the connection ends, everything that arrived in full still counts. All workers of the process are then lost at the same moment, before any of them can get another job. The log of the runtime names their jobs. One end of all this is [link.rs](../sdk-core/core/src/link.rs) in the core of the SDKs, and the other one is [packets.py](../packages/runtime/src/mz_workflows_runtime/packets.py) with [connections.py](../packages/runtime/src/mz_workflows_runtime/connections.py) in the runtime.

The runtime closes a connection without the subprotocol with code 1008, and the reason tells the user to upgrade the SDK.

## How a worker leaves

A worker that wants to stop sends `Leave`, at any time after its `Hello` and also in the middle of a job. The runtime closes its slot and gives it no other job. The job that it has goes on, with every reply and permission that it needs, and its answer counts. A job can cross the `Leave` on the wire. It belongs to the worker as well. When the worker has nothing left the runtime ends it with the cause `LEFT`. A leaving worker does not count towards `--workers`, so its replacement can start at once. If the worker or its connection ends earlier, it is lost like any other.

## Sessions

A session is one run of the runtime against an installation. Its receipts, observations and decisions live in the memory of DDIR, so they end with it. A second session on the same database would repeat every completed action. The runtime therefore records its session in the table `sessions` before it sends the first job, and `mz-workflows run` refuses a database that another session has used. A session without a worker has done nothing and leaves no record. Two runtimes that start at the same time cannot both continue, because each one writes its record before it reads the others.

Install the application in a new database to start again. `--allow-repeats` skips the check. Use it only if every action can safely happen twice.

## Builds

A **build** is one artifact, named by its fingerprint. The table `deployment` holds every build of the installation and `activations` says which one runs. Both reach the runtime through its subscription, so an activation has a timestamp like the edit of an order.

**The code of a function is one more row that it reads.** The runtime keeps a row `("@code", function)` whose value is the active build, and each evaluation reads it without asking. The rules for edited rows then cover an upgrade as well.

- A live answer of another build is stale and runs again. An equal answer stops there.
- The guard refuses a decision, a commit or a freeze if the code changed after its pin.
- Failures and pauses that depended on the old code are over.

[builds.ddp](../packages/runtime/src/mz_workflows_runtime/ddp/program/builds.ddp) pairs jobs with workers of the active build only. A provider call belongs to its operation, so its result counts whatever build is active when it arrives. If a pending operation belongs to an action that the active build does not have, nothing is sent and the operation ends as a failure or stays unknown.

A worker sends its language and a digest of its code in `Hello`. The first digest for a build and language counts for the session, and the runtime refuses a worker with another one. An empty digest is never compared. A worker can connect before its build is deployed at the timestamp that the runtime has reached, so a hello waits for one fence before it is refused.

`deploy` compares the new build with every build of the installation and not only with the active one, because an activation can go back to any of them. [upgrade.py](../packages/runtime/src/mz_workflows_runtime/upgrade.py) lists what must not change. [Upgrade](../formal/spec/Upgrade.tla) models an activation at every moment.

## One ordered input

The runtime has two parts. The [listener](../packages/runtime/src/mz_workflows_runtime/listener.py) owns everything that waits: sockets, Materialize and one random session ID. It puts what happens into one queue. The [engine](../packages/runtime/src/mz_workflows_runtime/engine.py) takes one entry at a time and answers with effects. It has no clock, no random numbers and no tasks, and a lint rule keeps it that way. It derives every ID from the session ID.

| Entry | What happened | It leads to |
| --- | --- | --- |
| `Boot` | The session starts with an artifact and limits | The first inputs of DDIR |
| `Cut` | Materialize closed a timestamp | Jobs, releases and published rows |
| `Connected`, `Received`, `Disconnected` | A worker of some process began, delivered one frame or ended | A slot, a pinned read or staged facts |
| `Gone` | A worker process lost its connection | The loss of all its workers at once |
| `Fenced` | A strict serializable read returned a timestamp | Finished work that the next covering cut takes |
| `Idle` | An embedding test asks when no work is left | An answer once nothing can follow |

`mz-workflows run --journal FILE` writes each entry to a file before the engine takes it. `mz-workflows replay FILE` runs the engine and DDIR on the entries again, without a database, workers or providers. It prints the same frames and the same rows, byte for byte, for any number of DDIR threads. A failure in the engine or the dataflow therefore needs only its journal. Failures of the listener, of user code and of Materialize show only in what reached the engine.

The journal holds application rows, arguments and provider answers. Only its owner can read the file. It stops at `--journal-limit`, and the part before that still replays.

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

The worker flushes before a dependent request, at 64 facts, around 64 KiB or at completion. The runtime streams bounded chunks into DDIR and applies backpressure. A frame is limited to 8 MiB. The relay permits up to 512 active grants, 262,144 worker facts, 262,144 projected facts and 64 MiB of projected payload per assignment. A single projected fact can contain up to 8 MiB. Oversized attempts fail. The SDK retains the live stack and at most 128 memoized reads and 128 compute answers per frame. Declaration bindings survive only until their declaring frame closes.

## The worker's core

The [Rust core](../sdk-core/core/src/invocation.rs) is the part of a worker that is the same in every language. It is a state machine over the application, canonical JSON and protocol messages. It orders and batches facts, keeps the call stack, checks grants, remembers reads and answers, groups waits and decides how each call ends. It runs no user code and does no I/O.

For each request, the binding passes an [input](../sdk-core/proto/host.proto) to the core. The core returns the frames to send and the next operation for the binding. The binding sends the frames in order, then runs the indicated callback or waits for a reply. [The Python binding](../src/mz_workflows/sdk/worker.py) owns the user's functions, types and policies, the greenlet that lets `ctx.read` wait, and [process.py](../src/mz_workflows/sdk/process.py) owns the connection. After an error or a cancellation it closes the core, so user code that unwinds cannot send anything more.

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

After finish the runtime reads a strict-serializable Materialize timestamp and waits for a new closed cut covering it. Replies receive tickets in arrival order within the cut. DDIR joins the assignment to its original owner, question and pin, including a compute selected for repair. It combines earlier batches with any facts arriving at the finish cut.

[Validation](../packages/runtime/src/mz_workflows_runtime/ddp/program/validation.ddp) checks sequence coverage, a single assigned root, caller and child links, ordered receipt uses, suspension and reversal order. Occurrence identity distinguishes repeated executions of the same question. When equivalent occurrences agree, the last completion supplies replacement evidence. DDIR supplies the implicit driver read. The [resolver](../packages/runtime/src/mz_workflows_runtime/ddp/program/resolver.ddp) and [graph](../packages/runtime/src/mz_workflows_runtime/ddp/program/graph.ddp) determine whether a valid completion still has authority.

A stale assignment cannot settle a successor. An invalid stream cannot publish a partial decision. Completion clears staging even when a proposal loses. What a worker does wrong ends this worker and [nothing else](#when-a-worker-or-its-code-fails).

## Final returns

A decision reads only declared sources and returns a value or a `Proposal`. The runtime checks the result against the schema in the artifact. For a page it takes the ordered business identities from the driver row and checks that each input has one answer. DDIR checks page membership and resolves the entire page atomically. An edit after the pin can invalidate a permanent proposal even if it restores the same bytes.

## Final allocations and conditional results

The worker evaluates the policy on the pinned driver, whatever the body did to its copy, and sends the rules with the proposal. The runtime compiles them and validates all possible result values, including the fallback and release alternatives. [Admission](../packages/runtime/src/mz_workflows_runtime/ddp/program/admission.ddp) tests the rules and the business keys. A proposal that has to wait stays in the engine, and the worker hears nothing more about it. A pending decision binds its review source, acceptance label and release alternatives. Only the first qualifying resolution settles it. A terminal binding survives later edits.

`Final.deadline_ms` is the time at which a decision that still waits for its rules settles for `otherwise`. It requires rules. `Until.timeout_ms` counts from the grant and requires a release value for the label `expired`. The engine selects that value when the time comes. Both fields are positive milliseconds, and leaving one out sets no limit.

## Loops and the work budget

The protocol has no notion of a loop. [The SDK](../src/mz_workflows/sdk/loops.py) builds one from two computes. `climb` is one step. `climb$range` calls the left half of a stretch, then the right half with the state it reached. State and inputs travel as JSON text in the arguments, so a different incoming state is a different question.

The worker's `batch_size` limits how many calls one invocation executes, independently of the transport batch size. Reused answers are free. The default is 128 and the maximum is 1,024. A call beyond the limit ends in a gap, and DDIR assigns a later invocation to that call. The assigned call itself always runs.

## Suspensions

A blocked row, a required row that is missing, suspended child, missing wait group, future deadline, step, gap or pause can suspend a call. A pause (`End.paused`) means that the call read an unknown outcome and stops until it is settled. DDIR rejects a pause in a call that read none.

A call that needs a row and finds none ends with `End.missing`. The core decides this from an ordinary fetch or reread, so the runtime learns of it only at the end. The last fact before the end must be that read, and it must have found nothing. DDIR rejects anything else. The read stays evidence like any other absence, so the call runs again once the row exists. A present JSON `null` is a row. A blocked source ends the call as `suspended` instead. A call that ends this way decides nothing: holds stay as they are, and nothing is published or frozen. Two other suspensions do have such effects. A sleep until a future deadline requests what the workflow has declared so far and lets go of holds that it no longer declares. A step lets DDIR freeze the answer of its child. `mw.missing_rows` lists the rows that calls wait for.

A deadline must be later than the assignment pin. A group requested with `ctx.all` consumes its replies together. A definitive refusal is a terminal answer.

A single member uses direct peeks for the shared and private receipt keys. For two or more members, a [temporary DDIR program](../packages/runtime/src/mz_workflows_runtime/ddp/waits.ddp) joins the requested positions to the receipt index at the assignment pin. If any member is missing, DDIR returns only missing positions. The worker receives an empty answer for every member. Otherwise DDIR returns every answer and the relay checks any compensation grant against the active owner.

The relay stages the group bounds and one fact per position. A withheld position carries no value, operation, grant or price. At finish DDIR checks coverage, rejects any mix of disclosed and pending members, and records only missing members as waits. An intervening settlement can wake the workflow but cannot change that choice.

A saga can reverse its own successful forward commits after a refusal. The worker keeps declaration IDs for the earned prefix. DDIR checks the receipt at each position, reverse order and the stopping point after a failed inverse. The provider receives the original target and receipt from the trusted binding.

## Observations and seals

Observation identity includes the owner, observable, version and canonical arguments. It leaves out the build, so new code can use the answers that are there. The runtime computes this identity as an [ID](contracts.md#identity) in the namespace `observe`. The value is a list of those four texts in that order. Resource identity is an ID in the namespace `resource` of the list of action and key. The worker receives only the callable and arguments for provider execution. DDIR tracks expiry and compares consumed answers.

A step first checks for a seal at the pin. A sealed result resumes the workflow immediately. Otherwise the workflow suspends on the requested child. The relay records with the call that it is a freeze, also when the child has no answer yet. DDIR seals only a valid step that the workflow still reaches, and schedules the continuation. A caller that stopped for a freeze continues as soon as there is a seal, whoever asked for it. Ordinary calls remain reactive.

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

All three require a separately fenced settlement. Withdrawal after a send cannot erase the obligation to settle it. For external calls the worker echoes the operation ID and assignment. The runtime validates the receipt or definitive refusal and any reported usage. Omitted usage keeps the estimate. Explicit zero releases the reservation. Only an [idempotent](#when-a-worker-or-its-code-fails) action is ever sent again.

`Outcome.unknown` says that an action may have happened, and why nobody knows. It frees the worker like any reply, and [doubts.ddp](../packages/runtime/src/mz_workflows_runtime/ddp/program/doubts.ddp) keeps the resource closed. Its evidence is the operation ID with the suffix `:unknown`, so settling the operation under its own ID reruns the reader. `Frame.inquire` carries the original `Act` to a lookup handler. A row in `mw.settlements` has the same effect. The first answer wins, and a person goes before a lookup in the same cut. A refusal by a person does not count while a repeat of an [idempotent](#when-a-worker-or-its-code-fails) action is under way, because the repeat can still take effect. Deleting that row takes the answer back.

## When a worker or its code fails

[failures.ddp](../packages/runtime/src/mz_workflows_runtime/ddp/program/failures.ddp) decides what follows a failure. The other rows go on in every case.

| What goes wrong | What the engine does |
| --- | --- |
| Workflow code raises an error | The call ends with `End.failure`, which holds the type and place of the error and never its message. Its reads stay evidence, so a change to one of them runs it again |
| The worker is lost during an evaluation | Another worker runs it after a second, and after the next loss in 10 seconds. The third in a row [of one kind](#who-is-to-blame) parks it until one of the rows it read changes, and for at least 100 seconds |
| The worker is lost before a call was sent | The job goes back as it came |
| The worker is lost after an action was sent | The outcome is unknown, unless the action is idempotent |
| An observable has no usable answer, or anything says `Outcome.retryable` | The engine asks again after 1 second and after 10. The third time of one kind parks it |
| An undo is refused | The hold stays and nothing is sent |
| A request does not match what its key has for good, or a hold that nothing can update | It waits and `mw.failures` lists it as `stuck`. Only another request helps, so `mw.retries` does not |
| A view has several rows for a key that something needs | None of them counts. `mw.failures` lists each owner that this stops as `ambiguous`, with the view and the key. It goes on when one row is left, and `mw.retries` does not help. Workflows that read the answer of such an owner wait without a failure of their own |

A worker is **lost** when it or its connection ends before the runtime has let it [leave](#how-a-worker-leaves), when it breaks the protocol or when its time is up. The time counts in the timestamps of Materialize, from the assignment of an evaluation and from the send of a call. It is `--timeout` for an evaluation, and at least 5 seconds more than the declared timeout for a call. The runtime ends a lost worker, and nothing that it still sends counts. A finished reply that contradicts itself also counts as a loss, but its worker stays connected. A worker process that runs on can still finish a provider call, which is why the outcome is unknown.

### Who is to blame

When a connection closes, every job in that worker process may be lost, and nobody can say which one did it. [blame.ddp](../packages/runtime/src/mz_workflows_runtime/ddp/program/blame.ddp) finds out.

- **A process that dies.** After two in a row, the job makes its next attempt alone in its process. If that one dies as well, the job is parked. An answer of any kind in between starts the count again.
- **A timeout or a broken reply** is the job's own. Three in a row park it, and it never needs a process to itself. A row can lose a worker in both ways, and then each kind counts alone, with 10 seconds between the attempts.

The mark belongs to the job. For an evaluation, this means the workflow and its driver key. An edit, a request in `mw.retries`, a change of build or a rollback can let the job run again. Its next attempt still needs isolation after two process deaths. A suspended evaluation keeps the mark without reserving a worker. For example, a rollback can leave an order waiting for a fee when a process loss arrives. The loss counts, and the provider's answer to the fee request clears no deaths for the order.

An evaluation reply clears the mark. So does confirmed withdrawal of the driver or a terminal binding once no assignment remains. A duplicate row or a source still loading cannot establish withdrawal. While the assignment runs, its process remains protected even if the row disappears. If the key returns before the assignment ends, its history continues.

For a provider call the mark belongs to the resource. An idempotent action goes out again for as long as it takes, and after two process deaths it goes out alone.

[assignment.ddp](../packages/runtime/src/mz_workflows_runtime/ddp/program/assignment.ddp) finds the process. It takes an idle one, or gives the one with the fewest jobs nothing new until it is empty. While other jobs wait, at most a quarter of the processes are used this way, and at least one. With a single process all other jobs wait for the one that runs alone. With one worker in each process nobody has company anyway.

The runtime cannot tell a crash from a lost connection. Code that freezes a whole process without ending it looks like a timeout in each of its workers.

**Idempotent actions.** An action with `Provider.idempotent` goes out again under the same operation ID until there is a definitive answer. The first pause is as long as the doubt has lasted, at least a second, and at most 5 minutes. So the service must decide each operation once and repeat that answer, whether it was a receipt or a refusal. [Repeat](../formal/spec/Repeat.tla) shows what goes wrong otherwise.

`mw.failures` lists everything that is parked. A row in `mw.retries` asks for one more try of a workflow row. It forgets the failures from before that moment, and a new failure needs a new row.

## Maintenance

Run one `mz-workflows maintain` at a time. [Maintenance](../packages/runtime/src/mz_workflows_runtime/maintenance.py) retires bounded pages of superseded mirror rows identified by the indexed obsolete view. If blind retractions are available it uses them. Otherwise it deletes the selected versions by key. The same command prunes [scheduler history](introspection.md#worker-capacity-and-progress) while preserving open assignments. The runtime trims DDIR lookup history separately as assignment pins advance.

See the [binary fixtures](../tests/protocol/frames.txt), [identity vectors](../tests/protocol/vectors.json), [stream tests](../tests/ddir/test_stream.py) and [formal model](../formal/MODEL.md#worker-facts).
