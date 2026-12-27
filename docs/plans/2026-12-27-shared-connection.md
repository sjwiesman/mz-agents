# One connection for each worker process

Proposed plan, reviewed adversarially · 27 December 2026 · baseline `dc5f68c`

**A worker process opens one WebSocket and runs n workers over it. Each worker stays as separate as it is today with a socket of its own.** If the process or its connection dies, all of its workers are lost. Nothing else that one worker does may stop or slow another. [Limits](#limits) lists the exceptions.

| Word | Meaning |
| --- | --- |
| Worker process | An operating system process with user code. It has one connection. People deploy, scale and stop it |
| Worker | One slot and one job at a time. It has its own `Hello`, core session, time limits and `Leave` |

The engine knows workers by a number that the listener gives out, and that stays. Slots, assignments, leases, fences and streams do not change. `--workers` of the runtime still counts workers.

## 1. The protocol

Every WebSocket message is a packet: the number of a worker and one of these.

| Packet | Direction | Meaning |
| --- | --- | --- |
| `open` | to the runtime | A new worker, with its whole `Hello` |
| `data` | both | A piece of a frame, and whether more follows |
| `credit` | to the worker | The runtime has consumed this many bytes |
| `end` | both | This worker is over, with a cause: `left`, `refused`, `full`, `failed` or `expired` |

- **Numbers** count up from 1 without gaps. So a number is over, open or invalid, and one integer is enough to tell.
- **Ending is a handshake.** The process sends `end` after every frame that the worker handed over. The runtime answers with `end` once the engine has taken it. Only then may a replacement open. This bounds the memory, because a process cannot open and end workers faster than the engine follows.
- **An end never overtakes an answer.** The listener puts the end of a worker behind its complete frames, also when the connection is lost. Only a frame without its last piece is dropped. Otherwise an action that has succeeded would count as unknown.
- **A process that dies is one entry** for the engine, which closes all of its slots before the next cut. Otherwise a sibling could still get a job in between, and lose it.
- **The connection closes** when the process wants no more workers. The runtime closes one that has had no worker for the hello timeout.
- **A packet that cannot be read** ends the connection, because nobody can say who sent it. A broken frame or a broken limit ends only its worker. The listener gives the engine an empty frame for it, which the engine already refuses, so the decision stays in the journal.
- **The new version is a WebSocket subprotocol.** The path stays `/connect`, so nobody has to change an address. All three SDKs have moved, so the runtime tells a worker without the subprotocol to upgrade.

`Connected` gets the number of the process, so the journal gets a new format.

## 2. No worker slows another

- **Send limit.** The engine consumes only whole frames, and a frame can have 8 MiB. So a worker may begin a frame while it has any credit left, and its credit can become negative. A limit that stopped it in the middle would wait forever. One worker can hold at most the limit and one frame.
- **Turns.** Frames go out in pieces, and the workers that have something to send take turns. The size of a piece is fixed, and so is the largest WebSocket message.
- **Readers never wait** for a writer or for the engine. That rules out a deadlock in which both sides wait to write.
- **To a worker** no credit is needed, but the runtime takes the next frame of a worker only after its last answer is written. A broken SDK could otherwise ask for thousands of answers at once.
- **A frozen process.** The WebSocket library starts the ping timeout only after the ping is written. While data is stuck there is no timeout at all. So each write gets a deadline, and then the connection ends.
- **Load.** Today the free worker with the lowest number gets the oldest job. With processes, the first one would get everything while the others idle. So a job goes to the process with the fewest running jobs.

The packets, limits and turns are one state machine without input or output in the Rust core. Only the connection thread touches it. The runtime has its own version in Python, and golden traces compare the two.

## 3. Threads

One worker per process, the default, runs as today: on the main thread, in one event loop. The rest is for more.

| SDK | The connection and signals | Each worker |
| --- | --- | --- |
| Python | The main thread | Its own thread and event loop |
| Java | A thread of its own, in a new `WorkerProcess` | A platform thread, and its handlers too. Virtual threads share cores, so one that computes holds up the others |
| TypeScript | The main thread | A worker thread, which loads the entry file again |

**Python**
- A new thread does not inherit settings such as the decimal precision. The same code would then give another answer. Each worker starts with a copy of the context from after the import.
- An async client that two loops share mostly works, and sometimes hangs. Nothing can detect that reliably. A helper makes one client for each worker, and our adapters for Claude and OpenAI have to use it. `start` hooks run once for each worker.
- The artifact and the digest of the code are computed once per process. Today a replacement would read the files again and could be refused after an update in place.

**TypeScript** takes the entry file and the number of workers. Functions cannot move between threads.

## 4. A worker that fails

| What happens | What the process does |
| --- | --- |
| User code raises | Nothing. The call fails, as today |
| `failed` or `expired` | Ends the job and opens a new worker after a pause |
| Several of those in a row without a finished job | Drains and exits with status 1, so that a supervisor sees it |
| `refused`, for the build or the code | Drains and exits. Its other workers finish their jobs |
| `full` | Tries again later, and logs it |
| A `start` hook fails at the beginning | Exits at once |
| SIGTERM | Every worker leaves and none is replaced. A second signal exits at once |

**Drain** always means that every worker sends `Leave` and ends its job.

**Threads that hang.** Node can stop one from outside. Python and Java cannot, so the process counts them. At the limit it drains the healthy workers and then exits without waiting for the stuck ones.

## 5. Blame

Three losses in a row park a row. A row that kills its process takes the jobs of its neighbors along, and they could be parked with it.

**The rule: a job whose process died twice in a row makes its next attempt alone in its process.** If the process dies again, nobody else can be to blame, and the job is parked. A timeout or a broken reply is the job's own fault, so three of those park it as today, and it is never isolated for them.

1. A poisonous row and seven innocent ones run in one process. It dies. All eight run again after a second, anywhere.
2. The poisonous one kills another process. It has lost two, and so may some of the innocent ones.
3. Each of these now runs alone. The innocent ones finish and are cleared. The poisonous one is parked.

The first version allowed one suspect in each process. A review broke it: three different poisonous rows could still park an innocent one, and a crash of many processes would have recovered one job at a time.

- **Alone.** The engine prefers a process that is idle. Otherwise it reserves the one with the fewest jobs, gives it nothing new and waits until it is empty. Only some of the processes can be reserved at once, but at least one.
- **The cost.** With a single process, its other workers wait while such a job runs.
- **The mark belongs to the job** and not to its question. It ends when the job answers or nobody needs it any more. An edit, a retry by a person or a new build lets a parked row run again, but still alone. Otherwise a row that changes all the time could crash its neighbors forever.
- **Every kind of job counts**, also observations, lookups and repeated idempotent actions. Any answer starts the count again, also an error or `Retryable`. A repeated action still goes on forever, as today, but it no longer hurts anybody.
- **A call that waits to run alone** counts its pool units in each cut, like any other call that waits for a worker. The first version wanted to leave it out, but then others could take the units each time and it would never start. A process is kept free for it, so the wait ends.
- **Frozen code.** Python code that holds the global lock can make its neighbors time out. An innocent row is parked only if that happens to it three times in a row.

With one worker per process every attempt is alone, so nothing changes. An action that is under way when a process dies has an unknown outcome, as today. More workers mean more of those for each crash, and the guide has to say so.

## 6. How we will know

**Properties**
- A lost worker has a cause of its own, or its process was killed or cut.
- A row is parked only for three losses of its own, or if its last process died with nobody else in it.
- With k workers that have something to send, the next piece of each leaves within k pieces.
- A job never goes to a busier process while a less busy one has a free worker.

**Simulator.** Processes have one to eight workers. The network gets a rate in bytes, buffers that fill up and writes that block. Without those it cannot see most of these bugs. Handlers can kill their process, and not only workflow code. Rows change during a crash, and poisonous rows come in batches.

**Planted bugs.** A limit that stops within a frame. Credit that never returns. Frames that are not cut. Unfair turns. Stop reading when one queue is full. An end that overtakes an answer. A number used twice. Every worker reports a process of its own. The mark is lost on an edit. A third attempt with company.

**Models.** TLC for the packets with frames that exceed the limit, and for blame. `Lease.tla` gets processes. The matching in `Guard.tla` and in Lean follows the new rules.

**Real processes.** In each language one worker sleeps, one computes and one holds the global lock of Python, beside healthy ones. The hand-over between threads never runs in the simulator, so it is one small module with a stress test.

**Benchmark.** Seven normal workers beside one that blocks, floods or sends 8 MiB frames. The baseline is eight processes with a worker each. The same setup against itself gives the noise. It sets no limits, because the times depend on the machine.

## 7. Order

1. **Load, then blame** in the dataflow, the models and the simulator. Real connections report one worker per process until step 3. Both are done.
2. **The protocol** in the listener and the core, tested with one to eight workers from the start. Done.
3. **`serve --workers N`** in Python, then Java, then TypeScript. Done.
4. **The benchmark** and the guides, which use "worker process" throughout. The log names the process and its jobs when one dies. Done. The [benchmark](../sdk-measurements.md#one-bad-worker-in-a-process) found two ways in which a frame of 8 MiB held up everybody: the socket compressed it, and the core of the Python SDK kept the interpreter to itself.

## Limits

- All workers of a process share a TCP connection. A lost packet delays all of them.
- Python code that holds the global lock, such as a runaway regular expression, stops the whole process. If it lasts too long the process prints where it is stuck and exits. Use more processes for such code.
- A replaced worker keeps the modules of its process, including broken state in them.
- Several calls of `serve` in one process look like several processes, so blame cannot connect them.

## Not in this change

- An ID or a name for a worker process in `mw.builds`.
- More or fewer workers in a running process. Start or stop processes instead.
- A default other than one worker per process.
