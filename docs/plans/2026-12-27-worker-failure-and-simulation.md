# Survive user code, and prove it by simulation

Proposed plan · 27 December 2026 · baseline `0a651b9`

**Make the runtime a deterministic function of one ordered log of inputs. Then search that log for schedules that break it.** A worker crash, a hung handler and a new build become ordinary inputs with defined results. The same property gives us the test method: a simulator chooses the inputs, checks properties after every cut, and replays any failure exactly.

This plan covers the boundary between the runtime and user code. Resuming the connection to Materialize is out of scope, and so is rebuilding engine state after the runtime process exits. [One guard](#step-0-write-down-the-contract-and-stop-the-worst-case) covers the hazard that this leaves. The plan replaces the "Session stopped" contract in the [testing strategy](2026-12-24-testing-strategy.md) and supplies its replay format. The other checks there stand.

## Where we are

Today one worker problem stops the whole runtime. I ran the real pump, DDIR server, relay and Python SDK worker in one process with a virtual clock and a stand-in for Materialize. The spike is not in the repository.

| What I did | What happened |
| --- | --- |
| One row makes user code raise `KeyError` | The runtime stops for every workflow |
| An observable raises `ConnectionError` | The runtime stops |
| An idle worker disconnects | Its slot stays in DDIR. The next job goes to it and the runtime stops. The [SDK guide](../sdk-core.md#cancellation) says it only loses its slot |
| A replacement worker connects, with `--workers 1` | Refused with "no slot". The count of connections never goes down |
| A worker dies while its provider call runs | The runtime stops. `delivery_log` has no record of the call, so nobody is told that it may have happened |
| A second `mz-workflows run` starts on the same database | It sends the commit again, **even one that had succeeded**. Receipts live only in DDIR memory |
| Two workers have the same `build` and different code | Both are accepted. Six equal orders got three answers from each version |

Three things are in our favor.

- **The runtime is nearly deterministic already.** The full DDIR transcript, 1,427 messages, was identical in four processes with random hash seeds. Each new seed gave a different one.
- **The engine already has the hard part.** [doubts.ddp](../../packages/runtime/src/mz_workflows_runtime/ddp/program/doubts.ddp) handles a call that may have happened, and an [invalid stream](../../tests/ddir/test_stream.py) already frees its slot and reruns.
- **A small prototype of recovery held.** It abandons a lost evaluation and records a lost call as unknown. It passed 60 of 60 schedules that kill two of three workers at random times. A variant that sends lost calls again was caught in 8 of 20.

The simulator also found three holes in that prototype, one after another: the idle disconnect, a job assigned to a connection that had just closed, and a grant for a worker that died while waiting for it. Each needs an explicit rule below.

## Part 1. Remove nondeterminism from the runtime

> Given the same artifact, engine build and input log, the runtime sends the same frames to the same sessions and commits the same mirror rows, byte for byte.

Some things are decided outside and cannot be removed: arrival order, Materialize timestamps, provider answers and when a worker dies. Each becomes **an entry in the log, written before anything reacts to it**. Everything after the log is computed.

```text
sockets ──┐                                               ┌─► frames to workers
cuts ─────┼─► sequencer ─► log ─► core + DDIR ─► effects ─┤
fences ───┘   (the only place                             └─► mirror transactions
               where order is chosen)
```

The log has seven kinds of entry: `Boot(session)`, `Cut(time, rows)`, `Fence(request, time)`, `Connected(session, build)`, `Frame(session, bytes)`, `Disconnected(session)` and `Activate(build)`. The shell owns sockets, psycopg and the process. The core imports none of them.

| Source today | Where | Change |
| --- | --- | --- |
| Random operation, proposal and refusal IDs | `uuid4` in [inputs.py](../../packages/runtime/src/mz_workflows_runtime/inputs.py), [stream.py](../../packages/runtime/src/mz_workflows_runtime/stream.py), [deployment.py](../../packages/runtime/src/mz_workflows_runtime/deployment.py) | Derive each from the session, assignment and purpose with `digest`. `Boot` carries the only random value, so two sessions never share an operation ID |
| Order of rows from DDIR | `Tail.drain` in [server.py](../../packages/runtime/src/mz_workflows_runtime/server.py) | Sort by time, key, value and diff. **This one changes behavior today.** The same run with one and two DDIR threads gave different results, and equal ones once sorted |
| Wall-clock timeouts | `asyncio.timeout` in [engine.py](../../packages/runtime/src/mz_workflows_runtime/engine.py) | A lease in Materialize time, decided in DDIR at a cut |
| WebSocket keepalive | Library default of 20 seconds | Turn it off or set it explicitly. A dropped connection is only ever a `Disconnected` entry |
| Tickets and slot numbers follow task scheduling | The shared queue in `engine.py` | The sequencer assigns both |
| Fence read when a reply is dequeued | `closed_batches` | Log the timestamp that came back |
| Order of a protobuf map | `Final.release` in `stream.py` | Sort by label. Protobuf leaves the order open |

Pinned reads and staging need no change. A read depends only on its pin, and staged facts are invisible until a finish. The simulator checks both claims by varying their order.

**Keep it that way.** A lint rule bans `uuid`, `random`, `time`, `datetime.now`, `asyncio.sleep` and `asyncio.timeout` in the core. CI runs a sample of schedules twice, in separate processes, with different hash seeds and one, two and four DDIR threads. It compares output bytes. The DDIR transcript itself is compared only with one thread, because more threads split batches differently.

**Production gets this too.** With an optional bounded log, a failure in production replays on a laptop. Rows and provider answers are user data, so the log is off by default, stays with the customer and has a retention limit.

## Part 2. Decide what failure means

Use one distinction throughout. **Raised** means that user code ran and threw. It is deterministic, so running it again on the same evidence gives the same error. **Lost** means that nobody answered: a crash, a hang, a closed socket or a malformed frame. Another worker may well succeed.

| When it goes wrong | What the runtime knows | New behavior |
| --- | --- | --- |
| Idle | Nothing was running | Retract the slot. Accept a replacement |
| Evaluating, **lost** | Nothing was published | Drop the staged facts. Run it again elsewhere after a delay |
| Evaluating, lost too often | This input probably kills workers | Park it after 3 losses on the same evidence |
| Evaluating, **raised** | This code fails on this evidence | Park it at once. The reads made so far are its evidence |
| Assigned a call, no request written yet | The provider never saw it | Free it and offer it again. It is **not** unknown |
| Request written, action **lost** | It may have happened | Unknown, as after a timeout today. A lookup or a person settles it |
| Request written, observable lost or raised | Reads are safe to repeat | Ask again after a delay. After 3 failures, park the callers |
| Any frame from a session that has ended | It has no authority | Discard it |

**A parked question is a normal row and not a dead end.** It appears in a new view `mw.failures` with its owner, function, build, reason and time. It runs again when a row it read changes, when its function gets new code, or when a person asks for it. Its last answer shows as invalid. Its holds stay, because a failed run says nothing about them. Other rows are unaffected.

Two details from the prototype matter.

- **"Never sent" needs its own outcome.** The prototype recorded 34 lost calls, and in up to 15 of them the worker was gone before the grant arrived. Calling those unknown would give a person work for nothing.
- **A session gets a new number and never reuses one.** `--workers` limits the connections open at once and not the total. That changes the premise of the `ranked` theorem, so the proof changes with it.

Counting losses, delays and parking belong in the dataflow, like all policy. The core only reports `Disconnected` and malformed frames.

## Part 3. Upgrade user code while the runtime runs

An upgrade cannot restart the runtime, because receipts and holds live in its memory. So the runtime switches builds in place.

**Treat the code of a function as one more row that it reads.** Each saved call already depends on the rows it read. Add an implicit read of `("@code", function)` whose value is the build. Activating a build is then an edit to those rows at one cut, and the engine's own rules do most of the work.

| At activation, given... | What follows |
| --- | --- |
| A live answer from v1 | It becomes stale and runs again on v2. If the answer is equal, its callers do not run |
| A v1 evaluation still running | Its finish frees the slot, and its answer is already stale |
| A permanent decision still being computed by v1 | The guard rejects it, as for any input that changed after the pin. v2 decides |
| A decision, commit, receipt or frozen answer that exists | It stands |
| A v1 provider call in flight | It settles under its operation ID and is not sent again |
| A hold from v1 | It stays if v2 asks for the same target, and otherwise is updated or undone |

The steps are `mz-workflows deploy v2.pb`, start the v2 workers, `activate`, then stop the v1 workers. Work goes only to workers of the active build. Rolling back activates v1 again. `deploy` refuses until a v2 worker has connected, so an activation never leaves the application without workers.

**Check before activating.** `deploy` compares the two artifacts and the open work.

| Change | Verdict |
| --- | --- |
| Code, new functions, new actions | Allowed |
| A receipt, target or result schema that cannot read values already stored | Refused. Rename the action or version the function |
| Removing an action that has open holds, calls or unknown outcomes | Refused until they are gone, because nothing could undo them |
| Views, their columns or live fields | Refused for now. This needs a new subscription, so it waits for the work on reconnecting |

Two identities have to change first.

- **`build` must cover the code.** A worker sends a digest of its code in `Hello`, and the runtime refuses a second digest for the same build and language. This changes the protocol.
- **Observations must not depend on `build`.** The build is part of their identity today, so every deploy would repeat every observation, including paid model calls. `version=` already exists for this purpose.

At first a deploy reruns every live workflow. Limit how many run at once. A digest for each function can narrow this later.

## Part 4. The simulator

One process and one thread. The core, the real DDIR server and real SDK workers run on a virtual clock. The simulator plays Materialize, the network and the providers. If nothing is ready to run, the clock jumps to the next event.

```text
seed ─► choices ─► workload + faults ─► input log ─► core + DDIR ─► properties at every cut
           └──────────── saved on failure, then shrunk ◄───────────────────┘
```

**Real:** core, relay, DDP program, DDIR server, Python SDK, Rust worker core. **Simulated:** Materialize's subscription, clock and commits, sockets, providers. A second kind of worker sends raw frames without an SDK, so it can be late, malformed or hostile in ways that our SDKs never are.

**Kill and freeze are different faults.** A killed worker never runs again. A frozen one loses its connection, keeps running and finishes its provider call later. The second kind finds double sends.

| Fault | Where it can strike |
| --- | --- |
| Kill, freeze and resume, close the socket | Before hello, idle, between any two frames, between authorize and grant, before and after the provider acts, after finish is sent |
| Raise, hang, return an invalid value | Any function, policy or handler, always or once |
| Delay, duplicate, corrupt or oversize a frame | Every frame |
| Activate, roll back, deploy again | Any cut, including the one that closes a finish |
| Source edits, sparse or dense progress | Any cut, including the one where a lease expires |

Each run picks a random subset of the faults, because a run with all of them rarely gets far. Small limits such as a lease of 5 ms or a batch of one fact make rare paths common.

### Properties

The providers keep their own journal of what really happened. The checks use that journal, the inputs and public views, and never the engine's own idea of what should run.

| Always true | |
| --- | --- |
| **One effect** | No operation ID is sent twice. No action key takes effect twice unless a refusal or an undo came between |
| **No silent call** | Every send ends as a receipt, a refusal or an unknown outcome that a person can see |
| **No authority after loss** | Frames of an ended session change nothing |
| **Contained** | A failure changes no output outside the rows that depend on it, and never stops the runtime |
| **Balanced** | Pool use equals what the journal and open calls account for |
| **One build** | An answer rests on one build. A decision key has one winner across builds |
| **Deterministic** | The same log gives the same bytes |

| True once the faults stop | |
| --- | --- |
| **Progress** | With one healthy worker, every row reaches an answer, a parked failure or a wait with a named cause, within a number of cuts computed for that scenario |
| **Same end** | Outputs equal those of a run without faults on the same final inputs, except where an outcome is unknown or a decision was first to win |
| **No leaks** | Free slots equal open sessions. Nothing is staged, leased or pinned without an owner |

**Also assert that interesting things happen.** As in Antithesis, a `sometimes` check fails the nightly search if no run ever reached it. Start with these: a late finish arrives after its retry won, a grant reaches a dead session, a lease expires in the cut that carries the reply, a hold outlives its build, and a rollback happens before every v2 answer is in. Without them a green search can mean that it never got there.

### Failures become tests

A failure saves the list of choices and the input log, not just the seed, because a seed stops meaning the same thing once the generator changes. Shrinking removes orders, workers, faults and cuts while the same property still fails. One command replays it. The small version goes to `tests/simulation/regressions/` and runs on every change.

Every property needs at least one deliberately broken runtime that it catches, as TLC mutations do now. Begin with these: resend after a loss, forget to retract a slot, accept a late finish, drop an unknown outcome, keep a v1 answer after activation.

### What it costs

DDIR takes 79% of the time, at about 42 ms for each cut that closes. A schedule of about 40 cuts takes one to two seconds. Four cores should therefore cover **about 1,000 schedules in ten minutes**, which I estimate from short runs. That is enough for a check on each change, but too few to rely on luck. So enumerate the short schedules around each fault first, use random search for long ones, and profile a cut early, because any gain there buys search directly.

### What it cannot show

The simulator trusts its model of Materialize and does not exercise real sockets, process death, or Java and TypeScript workers. Keep a small set of system tests that use `SIGKILL` and `SIGSTOP` on real workers in all three languages, with real Materialize. Replay the log that each one records through the simulator and require the same output. That also tests the model of Materialize.

## Order of work

The simulator comes before the fixes, so each fix starts from a failing schedule.

### Step 0. Write down the contract and stop the worst case

**Complete.** [Sessions](../protocol.md#sessions) · [Models](../../formal/MODEL.md#lost-workers-and-upgrades)

- Say in the [protocol](../protocol.md) what happens today when a worker is lost, and correct the claim about idle workers. The tables of parts 2 and 3 move there with the steps that make them true.
- Make `run` refuse a database that has a delivery log from an earlier session, unless told otherwise. **Do this first.** When a runtime stops, starting it again is the natural reaction, and today that repeats completed commits.
- Add TLC models `Lease` (loss, late replies, parking) and `Upgrade` (activation with work in flight), with mutations.

**Done when** the models hold, each mutation breaks its named property, and a second `run` fails with a clear message.

### Step 1. Make the runtime deterministic

**Complete.** [One ordered input](../protocol.md#one-ordered-input) · [Tests](../../tests/ddir/test_replay.py)

- Split `engine.py` into a core and a shell with a sequencer. Fix every row of the table in part 1 except leases, which come in step 3.
- Add the lint rule and the double-run check.

**Done when** a recorded log replays to identical frames and mirror rows across processes, hash seeds and one, two and four DDIR threads, and the existing tests pass.

### Step 2. Build the simulator

**Complete.** [Guide](../simulation.md) · [Known failures](../../tests/simulation/regressions/)

It found all six failures that a schedule can express on unmodified code. Each shrinks to at most one order and one worker. The raw-frame worker moves to step 3, which decides what a malformed frame means. Until then the simulator corrupts, repeats and drops single frames of an SDK worker.

- Add the virtual clock, simulated Materialize, network and providers, the properties, replay and shrinking under `tests/simulation/`.
- Use the timing of each fault as the first dimension to enumerate.

**Done when** it finds every failure in [Where we are](#where-we-are) that the step 0 guard has not fixed, on unmodified code, and each shrinks to at most two orders and two workers.

### Step 3. Survive lost workers and failing code

**Complete.** [What the engine does](../protocol.md#when-a-worker-or-its-code-fails) · [For users](../../README.md#when-code-or-a-worker-fails) · [Mutants](../../tests/simulation/test_mutants.py)

Three things differ from the outline. The simulator changes fields of the frames of an SDK worker, which reaches the same cases as a worker without an SDK. An observable that has failed three times parks after about 11 seconds, so a longer outage needs a row in `mw.retries`. An undo that was refused shows in `mw.failures`, because the hold would otherwise stay without a sign.

The work found these bugs, some by simulation and some by reading:

| Bug | What it would have done |
| --- | --- |
| A worker left in the cut in which a row arrived | The row was never assigned. Nothing said so |
| A NUL character in the text of a refusal | Stopped the runtime |
| A number beyond the range of `numeric` in an answer | Broke the public view for every row |
| Rules that do not compile | Stopped the runtime |
| A refused undo | The hold stayed and nothing said so |
| A person answered while a repeat was under way | The workflow heard of a refusal, and the action happened |

- Retract slots, number sessions, add leases, the "never sent" outcome, delays, parking and `mw.failures`. Isolate malformed frames, and add a worker to the simulator that sends raw frames without an SDK.
- Update `MODEL.md`, TLC and Lean, including the slot limit.

**Done when** 10,000 schedules pass with every fault except upgrades, every mutant is caught and every `sometimes` check is reached.

### Step 4. Upgrade in place

**Built. The search of 10,000 schedules is still running.** [For users](../../README.md#deploy-new-code) · [Builds on the wire](../protocol.md#builds) · [Test under load](../../tests/ddir/test_upgrade.py)

An activation is one edit. The code of a function is a row that each evaluation reads, so the rules for changed rows decide what runs again. These things differ from the outline or are limits:

| | |
| --- | --- |
| **Names** | A build is the fingerprint of its artifact, which includes the `build` string. The digest covers the files that define the handlers. It tells apart workers of one build and never picks the build |
| **Cost** | Every activation runs all live functions again, also those whose code is the same. Their calls and decisions stand, so nothing is sent twice |
| **What cannot change** | The key, columns and readiness of a view, and the types of an action or observable under the same name. `deploy` refuses it. An action that becomes `idempotent` needs a new name |
| **Going back** | Any earlier build works, unless a later one stopped declaring an action idempotent. `activate` then refuses even with `--force` |
| **Removed actions** | `activate` refuses while the old build has an open hold or an unknown outcome for one. With `--force` the hold ends in `mw.failures` until a build that has the action is active again |
| **Counts** | `mw.builds` keeps the workers of a session that died, because only the session itself updates them |

- Add the code digest, the implicit read, builds on slots, `deploy`, `activate` and the compatibility check. Remove `build` from observation identity.

**Done when** 10,000 schedules pass with activations and rollbacks at arbitrary cuts, and a real deploy under load loses no work and repeats no effect.

### Step 5. Keep searching

**Complete on this branch.** [Where it runs](../simulation.md#where-it-runs) · [Real processes](../../tests/conformance/embedded/README.md#kill-and-freeze-workers)

- **Every change:** saved regressions, enumerated short schedules, ten minutes of random search, the double-run check, and real workers in three languages that are killed and frozen.
- **Nightly:** long search with fresh seeds, all single faults and switches, `sometimes` checks. GitHub starts it only once the workflow file is on `main`.
- **Before a release or a DDIR update:** the whole corpus on the candidate binary.

## Decisions

Approved on December 27, 2026.

| Question | Decision | Why |
| --- | --- | --- |
| Can a lost call be sent again? | Unknown by default. `idempotent=True` lets an action resend with **the same operation ID** | Many providers accept an idempotency key. Without this, every crash during such a call needs a lookup or a person |
| Does an exception in workflow code retry? | No. Park until its evidence or code changes | Workflow code does no I/O, so a retry repeats the error. The cost is that a rare transient error, such as running out of memory in Python, also parks |
| Does a deploy switch everything at once? | Yes, at one cut | A gradual rollout means two versions deciding over shared balances. Comparing v2 answers before activation is a safer later step |
| Should we buy Antithesis? | Not now. Use its style of properties and revisit after step 4 | Our nondeterminism is small enough to remove, and replay in our own process is faster to debug. Its strength would be the parts the simulator fakes: real Materialize, sockets and processes |
| Is this branch still separate from `main`? | Yes. It goes to production without merging | `main` keeps the SQL reference |
