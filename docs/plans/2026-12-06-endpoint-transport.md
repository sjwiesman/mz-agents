# Workers connect to the runtime over a WebSocket

## 1. Summary

The runtime talks to an endpoint over HTTP/1.1 and JSON: one request per batch of
invocations, observations, or one action. Measured on one machine, a lone invocation
costs about 1,000 µs over HTTP, of which the workflow body and JSON are about 190 µs.
The rest is the Python HTTP stack on both sides.

The plan replaces that with protocol version 2:

- **Workers connect to the runtime.** Each worker process opens one long-lived WebSocket
  to the runtime, announces its manifest and capacity, and receives work over it. The
  runtime listens. Workers listen on nothing.
- **Independent, multiplexed messages.** One connection carries every invocation,
  observation and action for that worker, as binary protobuf messages. Values stay as JSON bytes inside a protobuf envelope, so
  recorded reads stay byte-identical and canonical hashing is unchanged.
- **Deploy stores manifests in Materialize.** Which code versions exist is a durable fact
  of the engine. Which workers serve them is a property of current connections.
- **No more `needs` rounds.** A body that misses a key asks for it on the connection and the
  worker runs it again locally on the grown snapshot, instead of ending the round, going back
  to the runtime and receiving the whole snapshot again.

The transport alone halves per-round latency at low load. Fetching in the middle of a
round removes whole round trips. Workers connecting out is what lets one endpoint run on
many processes without the runtime having to discover them (section 4.1).

This is a research project, so v2 replaces v1 outright. HTTP, the batch envelopes, `needs`,
the round loop and endpoint URLs are removed rather than kept beside the connection.

## 2. Where the time goes today

### 2.1 Measurements

The benchmark scripts live outside the repo for now (phase 0 brings them in). Setup:
macOS, localhost, Python 3.13. The endpoint runs in its own process. The request is
`tests/protocol/blender/02-run1-pending-warm.json` (618 bytes, answered with about 700
bytes) on `tests/sdk/blender_app.py`. Times are per invocation.

| Path | 1 in flight | 4 in flight | batch 16, 1 in flight | batch 16, 4 in flight |
|---|---|---|---|---|
| In process, no serialization | 163 | | | |
| In process, JSON both ways | 194 | | | |
| HTTP (httpx → uvicorn/Starlette), today | 1,022 | 544 | 236 | 196 |
| gRPC unary (grpc.aio) | 749 | 364 | 223 | 192 |
| gRPC bidirectional stream | 569 | 320 | 216 | 185 |
| WebSocket (`websockets`), binary messages | 556 | 310 | 230 | 196 |
| Length-prefixed frames on raw TCP (asyncio) | 487 | 277 | 202 | 179 |

The WebSocket row comes from a later run of `scripts/transport_bench.py`, in which the gRPC
stream measured 628 and 376 with 1 and 4 in flight. Over the two runs, a WebSocket is
60 to 70 µs per invocation faster than a gRPC stream at low load and within about 60 µs of
raw TCP, and the two are equal in batches.

What this shows:

- **The fixed cost per request is the problem, not serialization.** JSON accounts for
  about 30 µs. HTTP adds about 830 µs per request, a gRPC stream about 380 µs, a
  WebSocket about 350 µs, and raw frames about 300 µs. Part of the last two is the executor hop the SDK makes for every
  batch.
- **Batching already hides the transport under load.** With 16 per batch, every
  transport comes within about 15% of the body's own cost. Throughput there is bound by
  the endpoint, which runs a batch's bodies one after another on one process under the GIL.
- **gRPC costs about 80 µs over raw framing** in Python. What it buys (per-RPC deadlines,
  cancellation and flow control) goes unused by a design that multiplexes every item on
  one stream and carries its own deadlines, cancellation and credits (section 4.1).

So the transport is the bulk of latency when traffic is light, which is the common case:
a case waking on one signal, an approval, an observation's answer. Under heavy load the
transport matters little, and the CPU of one endpoint process is the limit. More worker
processes is what raises throughput.

### 2.2 Round trips per decision

The transport cost is paid per round, not per decision. A body that touches a key missing
from the snapshot ends the round with `needs` (`NeedKeys`, `sdk/_round.py`). The runtime
then fetches the keys at the same `read_at` and sends the whole snapshot again, and the
body runs again from the top (§5.3). A first run of a case, or a run whose reads depend on
earlier reads (an order row naming a customer row naming a policy row), takes several
rounds. Each round pays:

1. a runtime → endpoint → runtime trip,
2. a database lookup,
3. the body again, from the top, and
4. the snapshot serialized again, growing each round.

Every other system surveyed (section 3) works to cut round trips per decision rather than
make each one cheaper. Restate preloads state and fetches missing keys lazily on the open
stream. Temporal returns the next task in the response and dispatches activities eagerly.
Inngest checkpoints consecutive steps. Phase 2 does the same for us.

### 2.3 Real workloads (phase 0)

`scripts/round_profile.py` reads the runtime's `invoke`, `fetch`, `round` and `record` spans and the
endpoint's `body` spans. The workloads:

- **Scenarios:** every file of `tests/scenarios`, on both engines, one file at a time.
  Materialize ran 311 invocations and 332 runs; ddir ran 294 invocations and 294 runs.
- **Demos:** the 17 `examples/workflows` demos, on Materialize only, with 197 invocations
  and 304 runs.

The endpoint runs in process, so `transport` here is the ASGI hop plus JSON and pydantic
both ways. Times are medians per span.

| Per span (median) | Materialize, scenarios | Materialize, demos | ddir, scenarios |
|---|---|---|---|
| `fetch`: snapshot keys | 6.2 ms | 4 to 66 ms by demo | 0.55 ms |
| `round`: transport plus body | 1.2 ms | 1.1 to 3.6 ms (23 ms with a LangChain body) | 0.82 ms |
| `body` | 0.26 ms | 0.3 to 0.7 ms | 0.19 ms |
| `record`: the run's write | 45.6 ms | 40 to 190 ms by demo | 13.1 ms |
| Rounds per run | 1.77 | 2.22 | 1.88 |
| Rounds answered `needs` | 44% | 55% | 47% |

| Total | Materialize, scenarios | ddir, scenarios |
|---|---|---|
| `fetch` | 64.6 s | 0.89 s |
| `record` | 66.5 s | 3.90 s |
| `round` | 0.88 s | 0.50 s |
| of which `body` | 0.20 s | 0.13 s |

Per run, at the medians, the database work against the transport:

| Engine | Database work | Transport |
|---|---|---|
| Materialize | about 11 ms of fetches plus 46 ms of record | about 2 ms |
| ddir | about 1 ms of fetches plus 13 ms of record | about 1.2 ms |

Replacing in-process HTTP with real HTTP adds about 0.3 ms per round. A WebSocket would
take about 0.5 ms per round off real HTTP (section 2.1), which is about 1 ms per run:

- about 2% of a run on Materialize, and
- about 6% on ddir.

What this changes:

- **The transport is not where the time goes, on either engine.** Recording the run
  dominates: 46 ms on Materialize and 13 ms on ddir. On ddir, the record likely waits for
  its epoch's write-ahead log fsync (`wal_sync`, `ddir/store.py`); that is not yet measured.
  On Materialize, fetches add another 6 to 60 ms per round.
- **Fetching in the middle of a round (phase 2) saves about as little as the transport, on
  these workloads.** Nearly half of all rounds are `needs`, which is about 0.9 extra rounds
  per run. A missing key must be fetched either way, so phase 2 saves the rest of the extra
  round: the trip, the body run again from the top, and the snapshot sent again. That is
  about 1 ms per run on either engine. Its value lies elsewhere:
  - **Heavy bodies.** The round median is 23 ms in `langchain_invoices` and 10 ms in
    `payables`, almost all of it body. A body that rebuilds an agent framework's state pays
    that again every round.
  - **Large snapshots and long chains.** Restart resends the whole snapshot every round,
    so its bytes grow quadratically with the keys loaded (section 2.4).

  It does not save network round trips: a `fetch` and its `values` are a round trip, just
  as a `needs` round is (section 2.4).

  Phase 2 also needs a channel on which the endpoint can ask mid-invocation, so it depends
  on phase 1's connection.
- **About 0.6 ms per round is pydantic and JSON on both sides** (`round` minus `body`, in
  process). A new transport does not remove it. Mapping to protobuf would still cost
  something.
- **Two scenarios are timing-sensitive on Materialize.** `test_6_sla_pager` also fails on a
  clean `HEAD`. `test_12_dunning` failed once during profiling and passed when run alone.
  Both pass on ddir.

### 2.4 Loading state mid-invocation (synthetic)

`scripts/needs_bench.py` mocks a body that follows a chain of `depth` dependent reads past
its input, against a store whose lookups wait 0.5 ms. Runs invoke one at a time.

| Mode | Depth 0 | 4 | 8 | 16 | 32 | KB sent at 32 | Body runs at 32 |
|---|---|---|---|---|---|---|---|
| HTTP/1.1, restart (today) | 0.8 ms | 7.6 | 14.7 | 29.9 | 63.5 | 131 | 33 |
| HTTP/2 over TLS, restart | 1.3 | 9.8 | 18.8 | 37.7 | 80.2 | 131 | 33 |
| HTTP/3, restart | 0.9 | 7.5 | 15.0 | 32.7 | 75.3 | 131 | 33 |
| WebSocket, restart (phase 1 alone) | 0.4 | 4.9 | 9.9 | 20.9 | 47.4 | 131 | 33 |
| WebSocket, fetch mid-round (phase 2) | 0.3 | 4.4 | 8.3 | 16.0 | 31.2 | 8 | 1 |

- **Restart grows quadratically in bytes and in reads replayed.** Every round resends the
  whole snapshot and runs the body from the top. With 20 KB values at depth 32, restart
  sends about 11 MB per invocation against 646 KB with mid-round fetch, and takes 102 ms
  (HTTP/1.1) against 34 ms.
- **A heavy body is where phase 2 pays most.** With 10 ms of setup per body run, depth 32
  costs 394 ms in restart and 42 ms with mid-round fetch, because the body runs once.
- **A warm snapshot is resent every round.** With the 24 warm keys of the largest snapshot
  in the phase 0 profiles, depth 16 sends 124 KB with restart against 9.5 KB with mid-round
  fetch, in 39 ms (HTTP/1.1) against 16 ms.
- **A remote worker gains little from phase 2.** At 10 ms of round-trip time, depth 32
  takes 493 ms in restart and 450 ms with mid-round fetch. The message count is
  2 × (depth + 1) either way, so the network round trips are the same. Only prefetching,
  or batching independent reads with `ctx.all`, reduces them.
- **These phase 2 rows assume the body goes on from the miss.** Phase 2 reruns the body
  locally instead (section 4.5): the snapshot is still sent once and the dispatch is saved,
  but the body's work before each miss runs again, so the heavy-body gain above does not
  carry over.
- **HTTP/3 does not help.** Per request it is about equal to HTTP/1.1, and 20 to 30% faster
  than HTTP/2, with Python's libraries (`aioquic`, `hypercorn`, `httpx`). With large values
  it is far slower: 997 ms at depth 32, against 213 ms for HTTP/2. TLS adds about 0.1 ms
  per request on an open connection.

### 2.5 Batching on the WebSocket

`scripts/transport_bench.py`, µs per invocation over the blender invocation, by
(items per message) × (messages in flight):

| Shape | WebSocket, one dispatch per message | WebSocket, drained | HTTP/1.1 |
|---|---|---|---|
| 1 × 1 | 565 | 567 | 1,092 |
| 1 × 16 | 280 | 239 | 1,565 |
| 1 × 64 | 261 | 220 | 1,919 |
| 16 × 4 (batched) | 199 | 196 | 209 |

The in-process floor with JSON both ways is about 210 µs.

- **Pipelining alone leaves about 30% on the table.** That cost is per message: a frame,
  an event-loop wakeup, and a hop to a body thread.
- **Draining recovers most of it.** When the worker takes every message already received
  and runs them in one hop, single-item messages come within about 10% of explicit batches
  and reach the floor. Batching is no longer needed in the protocol.
- **HTTP/1.1 needs batching.** Without it, many requests in flight collapse to 1.5 to 1.9 ms
  each, which is why today's coalescer exists.

### 2.6 Tails

The medians hide where the time goes, and both slow paths are in Materialize, not the
transport. `scripts/round_profile.py --sql` wraps each statement and commit in a span and
reports p50, p90, p99 and the mean per span (Materialize, every scenario file).

| Span | p50 | p90 | p99 | Mean | Where the tail comes from |
|---|---|---|---|---|---|
| `fetch` | 7.7 ms | 245 ms | 1,306 ms | 113 ms | The `world_rows` lookup: p50 78 ms, p90 1,080 ms. The `current` lookup is p50 5 ms. |
| `record` | 49 ms | 876 ms | | 219 ms | The write transaction's `COMMIT`: p50 32 ms, p90 841 ms. |

The `round` span (transport and body) is 0.7% of total time.

- **The fetch tail is an unindexed view.** `world_rows` is left unindexed (`03_current.sql`),
  so each lookup is a slow-path peek that builds a temporary dataflow on the busy
  `quickstart` cluster. Statement lifecycle logging shows its dependencies ready at +8 ms; the
  rest is execution. Indexing `world_rows (key)` and `reissue_yields (effect_id)` cut the
  mean fetch on `test_redo` from 95 to 133 ms to 13.6 ms. The change was reverted: the memory
  cost of indexing every user row is not yet assessed (Q7).
- **The record tail is not yet explained.** About 5% of commits take about 1 s. The
  `INSERT` statements run in 0 to 2 ms on the server, so the client waits at commit. It is
  not slow-path reads (it persisted with both indexes) nor concurrent records (at most one in
  flight), and it does not reproduce in a small scratch database. Read timestamps run 165 to
  1,467 ms behind the wall clock. Next suspects: the tests' own `UPDATE`s on a sync
  connection (about 1.2 s each), or an effect across the whole cluster.
- **Neither tail is the transport**, so protocol v2 does not address them.

### 2.7 Credits and cores

For CPU-bound bodies, cores come from processes, not credits. `scripts/credit_bench.py
--procs N` runs N worker processes, one WebSocket each, with threads for bodies as today,
and keeps a given number of invocations in flight per connection. Bodies burn CPU time per
thread (`time.thread_time`), so threads waiting on the GIL do not count it. 16-core Mac,
Python 3.13 with the GIL. Each cell is throughput and p50 latency.

| Body | Procs | 1 credit/proc | 2 | 4 | 32 |
|---|---|---|---|---|---|
| 20 ms of CPU | 1 | 49/s, 20 ms | 50/s, 40 ms | 50/s, 80 ms | 50/s, 622 ms |
| 20 ms of CPU | 12 | 576/s, 20 ms | 584/s, 41 ms | 584/s, 81 ms | 559/s, 618 ms |
| 0.25 ms of CPU | 1 | 1,743/s, 0.57 ms | 2,801/s, 0.71 ms | 3,037/s, 1.3 ms | 3,365/s, 9.5 ms |
| 0.25 ms of CPU | 12 | 16,395/s, 0.72 ms | 20,683/s, 1.1 ms | 25,390/s, 1.9 ms | 31,362/s, 12 ms |
| 0.25 ms of CPU, one 6.2 ms fetch | 1 | 115/s, 8.8 ms | 228/s, 8.9 ms | 449/s, 9.0 ms | 2,747/s, 11.5 ms |
| 0.25 ms of CPU, one 6.2 ms fetch | 12 | 1,337/s, 9.0 ms | 2,637/s, 9.1 ms | 5,001/s, 9.8 ms | 19,017/s, 20 ms |

- **A CPU-bound body needs one or two credits per process.** The second keeps the next
  invocation queued while the previous answer travels. Beyond that a credit adds only
  latency: 32 threads in one process give the same 50/s at p50 622 ms. Twelve processes
  give 11.7 times one.
- **A body that waits needs about `wait / CPU` credits.** With 0.25 ms of CPU and 6.2 ms on a
  fetch, 32 credits reach 69% of one core. A thread blocked on a fetch releases the GIL, so
  credits beyond the core count help here.
- **The link between runtime and worker is not the bottleneck.** A round trip costs about
  0.3 ms, and one runtime process drove 31,000 invocations a second across 12 connections.
  With 0.25 ms bodies the worker spends about 30% of its core on JSON, the WebSocket and the
  hop to a body thread; for bodies of a millisecond or more that is negligible.

## 3. What others do

| System | Who dials | Transport | Streaming | Encoding | Serverless | Versioning |
|---|---|---|---|---|---|---|
| Temporal | worker → server | gRPC | unary long-poll | protobuf, `Payload{metadata, data}` | poll-based pools (preview) | proto evolution plus capability flags |
| Restate | server → SDK | HTTP/2, or HTTP/1.1 request/response | bidirectional, one stream per invocation | 8-byte frame header plus protobuf | `REQUEST_RESPONSE` mode plus suspend and replay | content type `vN`, manifest min/max |
| Inngest `serve` | server → app | HTTP, JSON | none, a request per step | JSON | native, plus checkpointing | SDK headers |
| Inngest Connect | worker → gateway | WebSocket | multiplexed, both directions | protobuf envelope, payload as bytes | not applicable | capabilities on connect |
| Zeebe | worker → gateway | gRPC | server stream (8.4+), or long-poll | protobuf | not applicable | proto |
| Dapr / DurableTask | SDK → sidecar | gRPC | server stream plus unary replies | protobuf | not applicable | proto |
| Hatchet | worker → engine | gRPC | server stream | protobuf | not applicable | engine version gates |
| DBOS | none, in process | Postgres | not applicable | not applicable | not applicable | not applicable |

Details and sources:

- **Temporal**: workers long-poll `PollWorkflowTaskQueue` and answer with
  `RespondWorkflowTaskCompleted`
  ([service.proto](https://github.com/temporalio/api/blob/master/temporal/api/workflowservice/v1/service.proto)).
  - Sticky queues send only incremental history to a worker that has the workflow cached.
  - Eager workflow start cut p50 from 29.3 ms to 16.7 ms
    ([blog](https://temporal.io/blog/improving-latency-with-eager-workflow-start)).
  - User data travels as `Payload` bytes with an encoding in its metadata.
- **Restate**
  ([protocol spec](https://github.com/restatedev/service-protocol/blob/main/service-invocation-protocol.md)):
  - The server pushes `POST /invoke/{service}/{handler}`.
  - In `BIDI_STREAM` mode, completions arrive while user code runs. `REQUEST_RESPONSE`
    serves Lambda, and the SDK declares which mode it supports in its manifest.
  - `StartMessage` carries an eager `state_map`. A `partial_state` flag tells the SDK to
    fetch missing keys on the stream.
  - `SuspensionMessage` ends the stream on a wait.
  - The protocol version is negotiated by content type, and the discovery manifest lists
    the minimum and maximum versions it supports.
- **Inngest Connect** ([docs](https://www.inngest.com/docs/setup/connect),
  [connect.proto](https://github.com/inngest/inngest/blob/main/proto/connect/v1/connect.proto)):
  - Inngest added it to stop paying a new HTTP request per step, to escape HTTP timeouts,
    and to need no inbound load balancer.
  - Each worker holds one outbound WebSocket that multiplexes requests up to
    `maxWorkerConcurrency`, with a `ConnectMessage{kind, bytes payload}` envelope.
  - Work is delivered under a lease the worker extends, and work whose lease lapses is
    redelivered. A worker drains when it gets `GATEWAY_CLOSING`.
- **Zeebe** ([blog](https://camunda.com/blog/2024/03/reducing-job-activation-delay-zeebe/)):
  - Moving from `ActivateJobs` long-polling to `StreamActivatedJobs` push cut p50 job
    activation overhead from about 70 ms to 14 ms, and p99 from 1.7 s to 390 ms.
  - Long-polling remains as the fallback.

Patterns that recur:

1. **Workers connect out, and work is pushed down the connection.** Every system with
   long-running workers has the worker connect to the engine, and the ones that started
   with polling moved to a stream, with credits or slots for backpressure. Only Restate and
   Inngest `serve`, which target serverless functions, have the engine connect to user code.
2. **A request mode survives for serverless.** The message set is the same, and the
   request mode ships the state in, runs as far as it can, and answers "blocked on X".
3. **Fewer round trips per decision** matter more than cheaper round trips: eager state,
   lazy fetches on the open stream, eager dispatch.
4. **Protobuf envelope, opaque payload bytes.** The engine never reparses user data.
5. **Version and capabilities negotiated once at connect**, and leases or acks, so a
   dropped connection means redelivery, not lost work.

## 4. Design

### 4.1 Decisions

- **Workers connect to the runtime.** The runtime serves a WebSocket at `/connect`, and
  each worker process opens one connection and keeps it open. This replaces the
  runtime dialing endpoint URLs, for these reasons:
  - **Spreading work across processes.** Python bodies are bound by the GIL, so an endpoint
    under load runs as many processes. A long-lived connection sticks to the process it
    reached, and a load balancer in front of the processes balances connections, not
    messages. If the runtime connected, it would have to discover every process itself.
    When workers connect, each connection is one process with its own advertised capacity, and
    the runtime sends work by available capacity.
  - **Adding and removing workers.** A new process is serving as soon as it connects. A
    process being stopped asks to drain, finishes what it has, and disconnects.
  - **Network.** Only the runtime accepts connections. Workers can run behind NAT, in
    another VPC or on a laptop.
  - **Attack surface.** Workers run action bodies that hold production credentials. Under
    this design they listen on no port. The runtime's port must authenticate workers
    instead (section 4.3), and workers authenticate the runtime by TLS: `serve --runtime`
    accepts `ws://` only for loopback hosts, and anything else must be `wss://` with
    certificate verification unless `--insecure` is passed. `run --listen` on a non-loopback
    address refuses to start without a token.

  What it costs: the set of workers changes while the runtime runs, which deploy, routing
  and rollout planning must handle (section 4.3). It also rules out serverless workers,
  which cannot hold a connection open. Those are out of scope, and pattern 2 shows how a
  request mode could return over the same messages.
- **A WebSocket, not gRPC.** Both give one long-lived, two-way connection. This design uses
  none of what gRPC adds:
  - **Its per-RPC features.** Deadlines, cancellation and flow control in gRPC apply to an
    RPC. Here there is one RPC per worker, and every item carries its own deadline,
    cancellation and credit.
  - **Its codegen.** Code generation for other languages comes from protobuf, which the
    messages use either way.

  Against that, a WebSocket is:
  - 60 to 70 µs faster per invocation at low load (section 2.1);
  - a small pure-Python dependency (`websockets`), where `grpcio` is a large C extension
    with limited fork support, which `serve --workers N` would have to work around;
  - able to pass through ordinary HTTP/1.1 proxies and ingresses, where gRPC needs HTTP/2
    end to end;
  - reachable from browsers and edge runtimes, which cannot open a gRPC bidirectional
    stream.

  Inngest Connect made the same choice: a protobuf envelope over a WebSocket. What it gives
  up is gRPC's tooling (`grpcurl`, reflection) and a generated stub for the one connect
  call. It must also frame and route messages itself, which the multiplexing by request ID
  needs either way.
- **One connection per worker process.** One connection carries every invocation,
  observation and action, multiplexed by request ID. Backpressure comes from credits
  (below), not from the transport. A connection is not tied to one invocation (Restate's
  model), because per-invocation setup is the cost being removed.
- **Protobuf envelope, JSON value bytes.** Snapshot values, args, results and outputs stay
  JSON text in `bytes` fields, written with `protocol.wire`. Three things depend on this:
  - Principle 2 (the runtime records values byte-identical to `current`),
  - `numeric` exactness (`Decimal`), and
  - canonical hashing for identities (§3.4, §7).

  JSON is not the cost (section 2.1). Structural fields (keys, statuses, reads, effects
  without their args) become protobuf fields.

  Protobuf framing is not faster than JSON framing: 25 µs against 21 to 30 µs for the
  blender invocation. The gain is elsewhere. Today's path costs 130 µs because the runtime
  parses every value (`_Snapshot.wire()`) and both sides build pydantic models; on a 1.28 MB
  snapshot the total falls from 185 ms to 0.42 ms when values are never parsed. So:
  - the runtime copies `val::text` into `Entry.value` and never parses a value;
  - the worker parses a value on first read, with one kept decoder (`wire.loads` builds a
    decoder per call: 2.0 ms for 1,000 small values against 0.77 ms);
  - no pydantic models per message.

  Protobuf is kept for those unparsed values, smaller structural messages (an answer is
  537 B against 1,233 B) and codegen for other languages.
- **One item per message; each side coalesces what is ready.** Each message is one
  invocation, one observation or one act, answered as it finishes, in any order. There is no
  batch envelope. The per-message cost that batches saved today is recovered without one
  (section 2.5):
  - **Receiving.** The worker takes every message already received in one go and hands them
    to its body threads in one dispatch.
  - **Sending.** Each side writes what is queued in one flush, with `TCP_NODELAY`.

  Every other system surveyed sends one item per message on a push stream (section 3).
  Batching appears only in pull APIs, to save round trips a push stream does not make.
  "A batch lost whole" becomes "a connection lost whole", with the same rule: each item
  retries, and an item that was in flight on a lost connection retries alone.
- **Capacity per kind, declared once by the worker, scheduled by the runtime.**
  Invocations, observations and actions are counted separately, so a burst of slow model
  calls cannot hold up the workflow bodies that would decide to undo those calls:
  - **Unit.** One credit is one request ID in flight. Transport buffers count bytes, not
    items, so they are only a backstop, as Zeebe found.
  - **Ceilings.** `Hello` declares a fixed ceiling per kind (`Capacity`) for the life of the
    connection. There is no `Credit` or `Release` message: the runtime holds both the backlog
    and the ceilings, so it allocates alone.
  - **Adapting.** The runtime runs below each ceiling and adapts it from what it measures
    (section 4.7). Credit is never revoked: lowering a limit cancels nothing in flight.
  - **Accounting.** Every item ends with exactly one terminal message, and only that returns
    credit. `Cancel` returns none. `Draining` stops new work.
  - **Control messages need no credit.** `Welcome`, `Values`, `Cancel` and `Draining` are
    never held back, so a body waiting on a fetch cannot wait behind its own credit.

  A connection that drops returns every credit it held, and its items retry elsewhere. This
  is safe because invocations are pure and observations are memoized. An act lost this way
  follows the lost-response rules (section 4.6).
- **v1 is removed, not kept beside v2.** No HTTP, no `Mz-Agents-Protocol` header or `426`,
  no batch envelopes, `413` splitting or `MAX_BATCH`, and no endpoint URLs. The version is
  negotiated in the upgrade by subprotocol (`Sec-WebSocket-Protocol: mz-workflows.v2`). A
  mismatch is refused in the HTTP handshake, before any protobuf is parsed, with the
  supported list in the response.
- **No `needs`.** Fetching in the middle of a round (section 4.5) is the only way a body gets
  a key it was not sent, so the runtime's round loop, the `round` field and `NeedKeys` on the
  wire go away.
- **Tests run over an in-memory session**, the same messages without a socket, in place of
  `httpx.ASGITransport` and `MockTransport`.

### 4.2 Messages

Each WebSocket binary message is one protobuf message: `WorkerMessage` from the worker,
`RuntimeMessage` from the runtime. The upgrade request carries the subprotocol and the
token. The worker's first message is `Hello`. The runtime answers `Welcome`, or closes the
connection with a close code and a reason saying why.

```proto
// Upgrade request:
//   Sec-WebSocket-Protocol: mz-workflows.v2
//   Authorization: Bearer <token>

message WorkerMessage {
  uint64 id = 1;                   // Echoes the RuntimeMessage it answers; 0 for Hello and Draining.
  oneof body {
    Hello hello = 2;
    RoundResult round = 3;         // As InvokeResponse today, or an ItemError; carries Timing.
    Fetch fetch = 4;               // Keys an invocation needs before it can go on (phase 2).
    ObserveResult observed = 5;    // Result, ItemError, or throttled{retry_after_ms}; carries Timing.
    ActResult acted = 6;           // Result, ItemError, or throttled{retry_after_ms}; carries Timing.
    Draining draining = 7;         // Send no new work; disconnect once in-flight work is answered.
  }
}

message RuntimeMessage {
  uint64 id = 1;                   // Request ID, unique on the connection.
  oneof body {
    Welcome welcome = 2;
    Invoke invoke = 3;
    Values values = 4;
    Observe observe = 5;
    Act act = 6;
    Cancel cancel = 7;
  }
  reserved 8;                      // Closing: a close frame with 1001 or 1012 says the same.
}

message Hello {                    // No secret and no protocol version: both are in the upgrade.
  string worker = 1;               // A name for logs.
  SdkInfo sdk = 2;
  bytes manifest = 3;              // JSON; holds code_version and build.
  Capacity capacity = 4;
  uint32 max_message_bytes = 5;    // The largest message this worker accepts.
}

message Capacity {                 // Ceilings for this connection, fixed until it closes.
  uint32 invoke = 1;
  uint32 observe = 2;
  uint32 act = 3;
}

message Welcome {
  string code_version = 1;
  string connection = 2;           // The runtime's name for this connection, for logs on both sides.
  Capacity effective = 3;          // min(ceiling, the most the runtime will use). For logs only.
  Limits limits = 4;
  uint32 ping_interval_ms = 5;
}

message Limits {
  uint32 max_message_bytes = 1;    // The largest message the runtime accepts.
  uint32 max_fetches = 2;          // Fetches one invocation may send before it is restarted.
  uint32 max_keys = 3;
  uint32 max_hold_ms = 4;          // How long one invocation's read transaction stays open.
}

message Entry {
  string key = 1;
  bytes value = 2;                 // JSON text exactly as `current` holds it; never parsed by the runtime.
  reserved 3;                      // digest, for a value cache (Q5).
}

message Invoke  { /* as InvokeRequest today */ repeated Entry values = 7; repeated string absent = 8; uint32 deadline_ms = 11; }
message Observe { /* as today */ string code_version = 8; uint32 deadline_ms = 9; }
message Act     { /* as today */ string code_version = 9; uint32 deadline_ms = 10; }

message Fetch { repeated string keys = 1; }   // Must name a key the runtime has not sent.

message Values {                   // Success only. A fetch that cannot be answered ends in Cancel.
  uint64 read_at = 1;              // The Invoke's read_at.
  repeated Entry present = 2;
  repeated string absent = 3;
  bool more = 4;                   // Another Values for the same Fetch follows.
}

message Cancel {
  enum Reason { DEADLINE = 0; RESTART = 1; SUPERSEDED = 2; }
  Reason reason = 1;               // RESTART: a new Invoke with a new id follows.
}

message ItemError {                // One arm of RoundResult, ObserveResult and ActResult.
  enum Type { BAD_REQUEST = 0; NOT_FOUND = 1; CODE_VERSION = 2; INTERNAL = 3; DEADLINE = 4; TOO_LARGE = 5; }
  Type type = 1;                   // Never TOO_LARGE for an act whose body ran.
  string message = 2;
}

message Timing {                   // Measured by the worker for one item.
  uint64 queued_us = 1;            // Ready and not running, including after Values arrived.
  uint64 cpu_us = 2;               // CPU time of the item's own attempts.
  uint64 wait_us = 3;              // From Fetch sent to Values received by the worker.
  uint64 run_us = 4;               // First attempt started to answer.
}
```

The manifest travels in `Hello`. There is no separate manifest call.

### 4.3 Workers, versions and deploy

Two sets are kept apart:

- **Deployed manifests say which code versions exist.** `deploy` writes each manifest it
  deploys into an engine table: the code version, the manifest and its hash, inserted and
  never updated. Each deploy also inserts the deployed set of hashes, and the newest set is
  current. The runtime reads that set and builds everything it builds from manifests today:
  - `EngineSchema` and its maintenance SQL,
  - the `Registry`'s workflow, action and observable lookups,
  - `_pin_single_versions`.

  None of it depends on which workers are connected, so a version whose workers are all
  momentarily away does not change routing, and a runtime with no workers connected yet
  still runs maintenance. Rows of both tables leave through maintenance: a manifest in no
  current set, older than the retention, whose `code_version` no kept `runs` or `requests`
  row names; and every set but the newest, older than the retention.
- **Connections say which workers can serve a version now.** The runtime accepts a worker
  only if:
  - the upgrade request's `Authorization` token matches (checked with
    `hmac.compare_digest` before the upgrade, refused with 401), and
  - its manifest's hash, which covers its build, is in the current deployed set.

  An accepted worker joins its code version's pool. Work for a version goes to a connected
  worker of its pool (section 4.7). Work for a version with no connected worker waits
  (section 4.4).

**The build is part of the manifest.** `Manifest` gains `build`: `MZ_WORKFLOWS_BUILD` when
set (a git SHA or image digest), otherwise the SHA-256 of the source files of the target's
top-level package, sorted by path. It covers the app's own code, not third-party packages.
The manifest hash then covers bodies, so two builds with one `code_version` cannot share a
pool: a worker built from code that was not deployed is refused with a status naming its
code version and manifest hash, and the operator sees "deploy first". Changing a body
without changing `code_version` therefore needs a deploy. One shared token still lets its
holder serve any deployed version; tokens scoped per worker are out of scope for the POC.

**Deploy is additive.** A deploy's set is the current set plus what it deployed.
`deploy --replace` makes the set exactly what was deployed, as today; `mz-workflows dev`
passes it. `mz-workflows retire <code_version>` is the only other way a version leaves the
set. It refuses, and prints counts, while a rollout names the version as live or canary, an
unsealed case is assigned to it, or an effect or open call recorded it. `retire --force`
removes it anyway and undoes nothing: its cases park ("version retired" in `why`), and what
they maintain stays held. A version that is gone raises `Park`, not a `LookupError` retried
for ever. Ending those cases is a rollout or `Client.cancel`.

**Which version runs an act or an observation.**
- An act runs on the code version of the newest valid run that declared it. `eligible`
  gains a `code_version` column, and the first `attempting` row records it, so a retry after
  a restart calls what the first attempt called. Args produced by v1 code are decoded by
  v1's action body.
- When that version is no longer deployed or does not declare the action (an undo of an
  orphan from a retired version), the newest deployed version that declares it.
- The generated SQL has one row per action, so deploy refuses a set whose manifests disagree
  on an action's budget, conflict policy, settle window or undo and update links. Retry and
  idempotency may differ by version.
- An observation routes by the request's `code_version` when that version is deployed and
  declares `name@version`, else the newest deployed version that does. The memo key is
  (observable, version, args), so bodies at one name and version are interchangeable.
- `Act` and `Observe` carry `code_version`, and a worker refuses another one.

Where manifests come from, now that there are no endpoint URLs:

- **`mz-workflows deploy` takes `module:attr` targets** (as `serve` does today) or manifest
  JSON files. `mz-workflows manifest module:attr` writes the JSON for CI.
- **`mz-workflows run` takes no endpoints.** It takes `--listen HOST:PORT`, and `--deploy`
  is removed: deploy is an explicit step.
- **`mz-workflows serve module:attr --runtime URL [--workers N] [--token T]`** starts the
  worker processes (section 4.8). It reconnects with backoff, and drains on SIGTERM. The
  token moves out of `Endpoint(secret=)`: it is deployment configuration, not a
  declaration.
- **`mz-workflows dev`** deploys from the target with `--replace`, starts the runtime
  listening on a free localhost port, and connects one worker to it over a real WebSocket,
  so development exercises the same path as production.

A deploy drops the views the loops subscribe to, so in phase 1 a deploy still restarts the
runtime, which closes every connection with code 1012 after draining; workers reconnect
with backoff. Keeping connections across a deploy needs the runtime split into a listener
and dispatcher that stay up and engine loops that reload (phase 4).

Rollout planning (`rollout plan`, `Client.rollout`, `runtime/rollout.py`) runs the new
version's bodies against open cases, in the planning process. It imports the target
version's `Endpoint` (`module:attr`) and runs it over an in-memory session, with the
planner's own reads as the fetch. `_ready` checks the imported manifest's hash, build
included, against the deployed set instead of fetching `/manifest`, which also proves the
planner imported the build that is deployed. A `Plan` message sent to a worker could not
reach one from the CLI without an admin API into the runtime.

`Endpoint` keeps its name in phase 1 and is renamed `App` after it (Q2).

### 4.4 No worker connected

With HTTP, a refused connection and a lost response are both an `httpx.HTTPError`, so
the runtime treats both as "maybe sent". With workers connected to the runtime, the
dispatcher knows before it picks a worker whether any worker of a version is connected.
"No worker" is a distinct state in which nothing was sent. "Sent on a connection that then
died" keeps the lost-response rules.

**Work that waits for a worker holds nothing:** no outbox row, no key lock, no pool
connection, no read transaction and no work-queue slot. The dispatcher hands out leases,
one credit of one kind on one connection:

```python
dispatcher.try_lease(pool, kind) -> Lease | None              # Never waits.
await dispatcher.lease(pool, kind, until=None) -> Lease | None  # Background tasks only; None at `until`.
dispatcher.send(lease, message) -> Awaitable[Answer]          # NotSent if the connection closed before handoff.
```

`send` checks the connection is alive, marks the request ID in flight and gives the frame to
the connection's writer in one synchronous step. That step defines **sent**: before it,
nothing reached the worker (`NotSent`); after it, any failure is a lost response.

A queue handler calls `try_lease` first. With no lease it raises `Waiting(pool, kind)`, a new
exception beside `Park`: the queue sets the key aside in arrival order, not in flight and not
parked, and marks the oldest dirty again when the dispatcher reports free capacity of that
kind in that pool. `busy()` leaves out keys waiting on a pool with no connected worker, so
one version with no workers neither starves the others of queue slots nor stalls
`Simulation.settle`.

The engine does not need workers. Starts and signals are accepted, timers fire, cases
whose source rows leave are undone in the engine, and the Sealer seals finished cases
(`runtime/sealer.py` calls no endpoint). Only work that runs user code waits:

| Work | Today, against an unreachable endpoint | With no worker of its version connected |
|---|---|---|
| Invocation | Queue retries with backoff capped at 60 s (`watch.py`), opening a read transaction and logging a stack trace on each attempt. | Guesses its version (a per-case cache, else the single deployed version, else one lookup outside any transaction), takes a credit on a worker of that version, then opens its read transaction and reads the assignment inside it. A different assignment gives the credit back and starts again. With no credit it leaves the invoke queue, pinning no `read_at`. An inline continuation gives its credit back before waiting on observations. |
| Observation | A connection error counts as an attempt (`caller.py`). After `retry.max_attempts` the error is recorded in `results`, and the body sees `ObservableError`. | Waits without counting an attempt. Nothing is recorded in `results`. |
| Action | `attempting` is written before each send, and a connection error is a lost response (`effects.py`). Idempotent: retried within `ttl_ms`, then `unknown`. Not idempotent: `unknown` at once. | Takes a credit before the reservation. With none it leaves the effect queue and holds nothing. With one it admits as today; just before writing `attempting`, still under the key lock, a lease whose connection closed writes `released` and waits again. Retries after a first attempt continue as a background task, not in a queue slot. |
| Undo of an orphan effect | As an invocation: `undo:` cases need a worker serving the action. | As an invocation. |

An effect with no `attempting` row never becomes `unknown`, and uses no attempt and none of
its window, for want of a worker. An uncertain effect (an `attempting` row not followed by
an answer: a connection lost after handoff, or a runtime restart) has a window that runs on
the logical clock from its first `attempting` row, worker or not: an idempotent one that
finds no worker before the window closes ends `unknown`, and one that is not idempotent ends
`unknown` at once. That is the model's rule (`formal/MODEL.md`, G8), unchanged.

**Startup listens first.** The runtime loads the deployed manifests, starts the listener,
starts its watchers and queues, and only then runs effect recovery, as a background task.
Today `effects.recover()` runs before any loop (`runtime/runtime.py`), so one idempotent
`attempting` effect would block startup forever with no worker able to connect. Recovery
beside admission is already safe: the sweep does the same adoption while the loops run, and
`_live` keeps an effect from being handled twice. An idempotent `attempting` effect waits
with `dispatcher.lease(pool, ACT, until=first + ttl_ms)` outside the adoption semaphore, and
writes `unknown` at `until`.

**ddir grants only what can be sent.** In ddir the dataflow grants each eligible effect, and
a grant holds its key and counts as budget spend until `attempting` lands; it is not
retracted when the effect is invalidated. Waiting for a worker there would send effects whose
decision was withdrawn during an outage, and fill `on_exceed="fail"` budgets with grants
never sent. So ddir gains an input `serving(action)`, written when the first worker of an
action's pool connects and retracted when the last leaves. `eligible_all` is restricted to
served actions, a grant is retracted when its action stops being served or its effect leaves
`admissible`, and the handler takes a lease first and checks the grant still stands just
before writing `attempting`. This writes fewer `attempting` rows, so every safety property of
the gate holds; liveness L4 gains the hypothesis that a worker of every declared action is
eventually connected, which `formal/MODEL.md` states.

When a worker of the version connects, the waiting work goes to it at its capacity, oldest
first. Each invocation runs at a fresh `read_at` and sees what happened meanwhile, timers
that fired included.

Waiting has no deadline. A version whose workers never return holds its cases, and the
effects they maintain stay held rather than being undone. That is what a failure leaves
standing everywhere else. Retiring the version parks those cases (section 4.3); a rollout or
a cancel ends the wait. A worker refused at the upgrade or at `Hello` counts as no worker.

Visibility:

- The runtime logs once when a version loses its last worker and once when it regains
  one, not once per case.
- `mz-workflows why` and `CaseHandle.describe` show waiting work as "waiting for a
  worker of `<version>`".

### 4.5 Fetching in the middle of a round (phase 2)

A body that misses a key ends its attempt. The worker sends `Fetch{keys: deferred +
missing}`, merges the `Values` (same `read_at`, same read transaction) into its snapshot for
the invocation, and runs the body again from the top. Only the first `Invoke` carries a
snapshot, and the runtime sees one invocation. The body's reads before the miss are made
again, on the same values.

The body cannot go on from where it stopped. In the SDK no `await` in a body ever yields
(`Pending.__await__` resolves before its `yield`), and the commonest read, `rows[key]`, is a
synchronous `__getitem__`, so there is no point at which a body could be suspended. And part
of a body cannot be run again safely: `Round.defer` lets a body run on with placeholders,
and `ctx.all`, `ctx.first`, `Toolbox.call_all` and `Each` catch the miss from items that
already unwound. Only all of a body or none of it can be re-executed. Running on from a miss
would be correct only for the first miss of an attempt, with nothing deferred, no collector
on the stack and the stack kept whole; the Python SDK does not do this in phase 2.

What a local rerun costs, measured with one 6.2 ms fetch halfway through a 0.25 ms body, one
body thread and 64 credits: 2,351 invocations a second
against 3,459 if the body could park, about a third less. A body that misses on its first
read loses almost nothing; three chained misses lose 59%. For the median body (0.26 ms) that
is about 0.2 ms per run; for `langchain_invoices` (23 ms) about 18 ms. If heavy bodies come
to matter, the next step is one thread per in-flight invocation that blocks at the read
where parking is legal (about 16% slower than one body thread), not generator-based parking,
which could not park row reads or anything inside `ctx.all`.

This changes the protocol, not engine semantics:

- **Reads are unchanged.** `Values` carries keys at the `Invoke`'s own `read_at`, served from
  the same read transaction, and `Values.read_at` lets the worker check it. The runtime
  records each read's value from its own snapshot, never from the worker. The emission lists
  the same reads.
- **A transaction past its limits is restarted, never continued.** `Limits.max_fetches` and
  `max_hold_ms` replace the round limit (8 rounds or 5 s). At either, the runtime sends
  `Cancel{RESTART}` and a new `Invoke`, with a new request ID and a new `invocation_id`,
  whose snapshot holds the warm keys plus everything learned. The worker drops its snapshot
  with the cancelled request; a body never runs on values from two `read_at`s. A `Fetch`
  that names only keys already sent is a protocol violation.
- **The worker holds state only for the life of one invocation**: its grown snapshot and the
  `held` list, which an `Unhold` rerun keeps. If the connection is lost, the runtime runs the
  invocation again from the start on another worker, which is safe because an invocation is
  pure (Principle 1). Between invocations the worker holds nothing.
- **`ctx.all` still batches.** The SDK collects deferred keys exactly as today and sends one
  `Fetch` per attempt.
- **The warm snapshot stays** as a prefetch: the first message still carries every key the
  case's last run read, so most invocations never fetch.
- **One helper serves every invoker.** `serve_invocation(lease, invoke, fetch)` runs an
  invocation over the session, with `fetch` as the engine's read at the invocation's time.
  The Materialize invoker, the ddir invoker (its own round loop at a pinned frontier) and
  the rollout planner (which today uses `invoke_rounds` with its own fetch) all use it.

`formal/MODEL.md` needs no change: K1 says an invocation opens one read transaction, takes
`read_at`, and reads every key the body needs at `read_at`, and says nothing of rounds.

### 4.6 Failure semantics on a connection

| What happens | Runtime does |
|---|---|
| Connection reset or closed | Every item in flight on it fails, nothing is recorded, and each retries alone with backoff, on any connected worker of its version. For an observation the loss is one of its `retry.max_attempts`; `Draining` lets in-flight work finish, so a rolling restart costs no attempts. |
| An item was in flight on a connection that closed without `Draining` | It is a suspect: sent next only to a connection with no act in flight, and no act goes to that connection while it runs. After 3 such losses in a row it is poison: an invocation is parked, an observation recorded as an error. |
| A message would exceed the peer's `max_message_bytes` (default 16 MiB) | Not written. `Invoke` sends the input keys and as many warm keys as fit, and the body fetches the rest; a single value over the limit fails the item `TOO_LARGE` and parks the case. `Values` splits with `more`. `RoundResult` and `ObserveResult` answer `TOO_LARGE`. An `ActResult` whose body ran answers `ok` with a null result and a warning. The library's `max_size` is set above the limit, so it never fires. |
| An item-level error (bad value bytes, unknown name, a response that fails verification) | That item fails. An item error never closes the connection; only an envelope that does not decode, an unknown request ID or a second terminal message does. |
| A worker sends `Draining` | No new work goes to it. Its in-flight items finish normally. |
| Item answered `INTERNAL` or `DEADLINE` | That item retries with backoff. |
| Upgrade or `Hello` refused (subprotocol, token, undeployed manifest) | Refused with a status or close code and a reason saying why. The worker logs it and retries with backoff, so a deploy that lands later admits it. |
| Item refused (`NOT_FOUND`, `CODE_VERSION`) | That work is parked, as a 4xx is today. |
| No connected worker for a version | Its work waits without using attempts, and is sent when a worker of that version connects (section 4.4). |
| `attempting` written, and the leased connection closes before the act is handed to it | Nothing was sent. The effect is fresh in the model's terms: the same attempt goes to another worker of the pool, or waits for one with no deadline. It is not a lost response and uses none of the window. A runtime crash in this state makes it uncertain, as a crash between insert and send does today. |
| An act's answer never arrives after handoff | A lost response: retry with the same idempotency key within `ttl_ms`, then `unknown`. |
| An item passes its `deadline_ms` | Observe: cancelled and answered `DEADLINE`, as today. Act: a body cannot be stopped, so the attempt is treated as a lost response; a late `ok` for an effect still `attempting` is recorded as `confirmed`, a late refusal ignored. |
| Runtime restart with an idempotent effect `attempting` | Resumed in the background within its window, `unknown` when the window closes, worker or not (section 4.4). |

Keepalive: WebSocket pings in both directions, answered by the I/O loop whatever the bodies
do, so a connection whose pings stop is treated as reset. A hung body is caught by its
deadline instead. A hung item sends no terminal message, so its credit never returns: the
runtime counts credits overdue past `deadline + grace` and stops sending that kind to a
connection that has any. The worker's I/O loop runs a watchdog: a body attempt past
`deadline + grace` makes the process send `Draining` and exit, since a Python thread cannot
be killed, and the supervisor restarts it.

### 4.7 Credits and concurrency

Invocations are bound by the worker's CPU, while observations and actions wait on third
parties, so each kind gets its own limit and the runtime sets each from a different signal.
A worker declares only ceilings; all adapting happens in the runtime. Ceilings are
independent per kind: a credit of one kind is not the same resource as a credit of another
(a share of the body thread and a read transaction, against a thread waiting on a
provider), and an unused ceiling is a permission, not a reservation, so it costs nothing.

| Kind | Bound by | The runtime runs at | Signal |
|---|---|---|---|
| Invoke | Worker CPU; under phase 2 also the read transaction each in-flight invocation holds | Per connection, a target from a window of answers (below), capped at the ceiling | `cpu_us` and `wait_us` in each `Timing` |
| Observe | The provider's rate limits | Per target (observable, or model): halve on `throttled`, add one per window, never above the ceiling | `throttled{retry_after_ms}` |
| Act | The provider's rate limits, and `Budget(rate=...)` | As observe; `Budget` stays the primary limit | `throttled{retry_after_ms}` |

**The invoke limit.** Per connection, over a sliding window of the last 200 answers or 2 s:

    target = ceil(sum(wait_us) / sum(cpu_us)) + headroom      (headroom: a runtime setting, default 2)

Every 100 ms the limit moves one step toward the target, and only when they differ by 2 or
more. It does not rise while the window's mean `queued_us` exceeds twice its mean `cpu_us`.

- **It follows the share of time a body is not on the CPU.** A CPU-bound body runs at 2:
  one running, one queued to hide the round trip. A body with 0.25 ms of CPU and 6.2 ms on a
  fetch runs at 27 (section 2.7). This is Flink's buffer debloating applied to items: in
  flight = throughput × the time each one holds.
- **It must be a ratio of sums over a window.** Simulated on a mixed workload (half 2 ms of
  CPU, half 0.25 ms around a 6.2 ms fetch; a full core is 889/s), the windowed ratio of sums
  goes from 2 to 5 or 6 within a second and stays, with no direction changes once it moves
  one step per tick with the dead band. Applied to each `Timing` it swings between 2 and 41
  with 30 ms of queue; a mean of per-item ratios settles three times too high.
- **`wait_us` ends when `Values` reaches the worker**, and the time from then to the next
  attempt counts in `queued_us`. If the wait ran until the body next got the CPU, the limit
  would feed back on its own queue up to the ceiling. For the same reason it uses `wait_us`,
  not `run_us`, which includes time waiting for the GIL and the body thread.
- **Headroom trades throughput for latency.** At `+2` the mixed workload keeps the core 82 to
  89% busy (767/s, p50 6.5 ms); `+4` gives 853/s at p50 8.3 ms. It tracks a change of
  workload within about two seconds, and a fetch tail (10% at 245 ms) makes it noisier (15 to
  21) but not unstable.
- **The `queued_us` guard** never fires when the wait is measured cleanly. It is there for a
  CPU taken by something `Timing` does not see.
- **No limiters driven by latency** (Vegas, gradient). An invocation costs 0.3 ms to 1 s,
  and GIL contention looks like latency.

**The global invoke cap is allocated across connections.** Under phase 2 every in-flight
invocation holds a Materialize read transaction and a pool connection, so the runtime's
`invoke_concurrency` (16 today) sets the total, and it limits before cores do: 12 cores of
fetch-heavy bodies would want about 300. The runtime grants at most the cap in invoke leases
at once; each pool with waiting work is guaranteed one, so one version cannot starve another,
and the rest go to waiting work oldest first, on the connection with the most room under its
limit. `Welcome.effective` tells the worker the most the runtime will use, for its logs
("declared invoke 64; the runtime will use at most 16"). A worker sizes nothing from it: a
waiting invocation costs its snapshot, allocated when the `Invoke` arrives, so a high ceiling
reserves no memory. Shorter waits raise throughput per connection more than more connections
do (section 2.6).

**Provider SDKs retry throttling themselves** (`max_retries=2` by default in the Anthropic and
OpenAI clients), which hides the signal. Model observables should turn that off, or report
`throttled` when they gave up.

### 4.8 One process per core

Every SDK uses all the cores it is given by default, and the protocol never mentions cores.
A connection is one scheduling unit: it declares ceilings in `Hello` and reports `Timing`
with each answer. How an SDK reaches its ceiling (threads, processes, goroutines) is its own
business.

- **Every connection is equal.** Scaling out, on one machine or many, is more connections.
  The runtime does the scheduling, so workers need no coordination.
- **An invocation stays on its connection.** Its snapshot lives in that worker, so its
  `Values` and `Cancel` go back there.
- **Defaults follow the language.** One process with one connection where threads run in
  parallel (Go, the JVM, Rust); one process per core, each with its own connection, where a
  lock or a single thread serializes code (Python, Node, Ruby).
- **Detection respects container limits**, and `--workers N` overrides it. A pod limited to
  2 CPUs on a 64-core node must start 2 workers, not 64.
- **The conformance suite tests concurrency.** A worker that declares capacity N sustains N
  items at once, answers `Values` and `Cancel` while its bodies use the CPU, and reports
  timings truthfully.

The Python worker borrows gunicorn's supervision and Celery's prefetch limit, without a
shared socket:

```
mz-workflows serve app:endpoint --workers auto
  supervisor (no connection, no user code)
   ├─ worker 0 ── WebSocket ──► runtime
   ├─ worker 1 ── WebSocket ──► runtime
   └─ worker N-1 ...
```

- **Supervisor.** Takes an import path and starts workers with `spawn` (forking after
  threads, an event loop or TLS is unsafe). `auto` is the CPU affinity capped by the cgroup
  quota in `cpu.max`. It restarts a crashed worker with backoff, and on SIGTERM has each
  worker send `Draining`, finish and exit. Workers share nothing: the SDK is stateless and
  memoization lives in the runtime.
- **Inside each worker, three kinds of thread:**

  | Thread | Runs | Why it is separate |
  |---|---|---|
  | I/O loop (asyncio) | The WebSocket, envelope decode and encode, async observe and act bodies, routing `Values` and `Cancel`, the body watchdog | Stays responsive while bodies use the CPU |
  | Body thread (one) | Runs invocation attempts one at a time; an invocation waiting on `Values` holds its snapshot, not a frame | CPU work, serialized as the GIL serializes it anyway |
  | Sync call pool (`_BODIES`, 64) | Sync observe and act bodies doing blocking I/O | Blocking I/O releases the GIL |

- **One body thread, many waiting invocations.** A waiting invocation is its request, its
  grown snapshot and its `held` list: a dict, not a thread. A pool of body threads gains
  nothing: 32 threads gave the same 50/s at p50 622 ms, and a run lock that lets one body run
  at a time changes nothing, so the loss with threads is wakeups, not contention. The invoke
  ceiling, about 64 per worker, is bound by memory and read-transaction cost. Suggested
  defaults: invoke 64, observe 48, act 16, which fit the 64-thread sync call pool.
- **The worker sets `sys.setswitchinterval(0.00025)` at start**, configurable. With a busy
  body thread at the default 5 ms interval, the I/O loop waits about 20 ms (p50 19.9 ms, p99
  27.6 ms) for every `Values`, `Cancel` and answer: it gives the GIL up at each blocking call
  and waits a full interval to get it back, about four intervals per round trip, whatever
  the step length. At 0.25 ms the lag is 1.0 ms p50 and 1.8 ms p99, for 2.6% of body
  throughput. The setting is process-wide, so it also applies to user threads; the docs say
  so. If loop lag still matters, run invoke-only workers beside one with invoke capacity 0
  that serves observe and act.
- **Risk: memory per worker.** Each worker imports the agent libraries and holds its own
  model clients, often hundreds of MB, so memory may limit `auto` before CPU does.
- **Free-threaded Python later** (3.13t, 3.14t): the body thread becomes N body threads in
  one process, and the supervisor becomes optional. Keeping the body executor behind a small
  interface makes that a configuration change.

## 5. Phases

**Phase 0: measure first.** Done (sections 2.3 to 2.7).

**Phase 1: workers connect over a WebSocket, and HTTP is gone.**
- Write `proto/mz_workflows/runtime/v2/runtime.proto` (section 4.2). Check in the
  generated `_pb2.py` and `.pyi` files, kept out of ruff, and make `websockets` and
  `protobuf` core dependencies in place of `starlette` and `uvicorn`, and of `httpx`
  wherever only the endpoint client used it. The runtime never parses a value; the worker
  parses on first read with one kept decoder; no pydantic per message.
- Deployed manifests:
  - Add the engine tables for deployed manifests and deployed sets, their maintenance views,
    and `build` in the manifest (section 4.3); write them from `deploy`.
  - Load the `Registry`, `EngineSchema`, maintenance and version pinning from the tables
    instead of from endpoints.
  - Deploy is additive, with `--replace`; add `retire` and `retire --force`; a retired
    version parks.
  - Add `code_version` to `eligible` and to the first `attempting` row, route acts and
    observations by it, and refuse sets that disagree on an action's engine-visible
    declaration. Note it in `docs/sql-deltas.md`.
- Runtime side:
  - Add a `websockets` server for `/connect` that checks the subprotocol and the token
    before the upgrade, then `Hello`, and builds pools per code version.
  - Replace `EndpointClient` (`runtime/endpoints.py`) with a dispatcher of leases
    (section 4.4): `try_lease`, `lease`, `send` with the synchronous handoff, and
    `Waiting` in `WorkQueue` with `busy()` leaving out work no worker can serve.
  - Invoker: guess the version, lease, open the transaction, check the assignment.
    Effects: lease before the reservation, check the lease just before `attempting`, and
    run retries as background tasks.
  - Start the listener before recovery; recovery is a background task.
  - ddir: the `serving(action)` input and grant retraction (section 4.4), with the
    statement of liveness L4's hypothesis in `formal/MODEL.md`.
  - Per-item size limits, suspects and poison, observation attempts on loss, deadlines on
    all three kinds, overdue credits (section 4.6).
- SDK side:
  - Replace the Starlette app in `sdk/endpoint.py` with a worker that connects, sends
    `Hello`, answers items as they finish, reconnects with backoff, drains on SIGTERM, and
    runs the body watchdog.
  - Make `invoke_batch` and `observe_batch` per-item calls.
- CLI and clients:
  - `deploy` takes `module:attr` targets, and a new `manifest` command writes the JSON.
  - `run` takes `--listen`, and its endpoint list and `--deploy` go.
  - `serve` takes `--runtime` and `--token`; `ws://` only on loopback.
  - `dev` wires them together in one process, deploying with `--replace`.
  - Rollout planning imports the target and runs it in process.
- Add an in-memory session and move `testing.py`, `ddir/testing.py`, `examples/harness.py`,
  `tests/engine/harness.py` and the transport tests onto it.
- Rewrite `docs/protocol.md` as version 2: sections 1, 2, 4, 5 and 8 change, and the key,
  identity and value sections stay. Regenerate `docs/conformance/vectors.json` and
  `tests/protocol/blender/` in the v2 encoding. Update `docs/guide/operations` for the new
  topology, the shared token's reach and the TLS rule.
- `needs` still exists in this phase, as a `RoundResult` status, so the connection can land
  before the worker learns to fetch.
- Exit:
  - the suite is green on both engines;
  - a scenario test kills a worker mid-invocation and the case completes on another;
  - a scenario test stops every worker, starts a case that observes and then acts on an
    action that is not idempotent, and starts the workers again. The case completes with
    no `ObservableError` and no `unknown` effect;
  - a scenario test removes a case's row while every worker is stopped, starts the workers,
    and asserts nothing is sent, on both engines;
  - a runtime started with an idempotent effect left `attempting` and no worker reaches
    `started`, admits other effects, and writes `unknown` when the window closes;
  - the phase 0 benchmark shows the gain at low load (target: within 20% of the
    section 2.1 WebSocket numbers).

**Phase 2: fetching in the middle of a round, and no more `needs`.**
- Add `Fetch` and `Values`, with the invoker holding the read transaction open while it
  answers fetches, and restarts by `Cancel{RESTART}` and a new `Invoke`.
- The worker reruns an attempt locally on the grown snapshot (section 4.5); then delete
  `needs`, `round`, `missing` and the runtime's round loop.
- One `serve_invocation` helper for the Materialize invoker, the ddir invoker and rollout
  planning, replacing `invoke_rounds`.
- Reword `formal/MODEL.md`'s "ends the round pending" as "ends the run pending", and add
  fetch fixtures.
- Exit: one `Invoke` and one answer per invocation except on a restart, with phase 0's
  per-decision latency measured again.

**Phase 3: one process per core, and adaptive limits.**
- `serve --workers auto` with the supervisor, the three-thread worker and the switch
  interval (section 4.8).
- `Timing` in every answer; the windowed invoke limit, throttle-driven limits per target for
  observe and act, and the global invoke cap allocated across connections (section 4.7).
- Exit: CPU-bound invocations per second scale with workers on the `scripts/scale.py`
  workload, a fetch-heavy workload keeps cores busy without exceeding the global cap, and a
  rolling restart of workers loses no case.

**Phase 4: connections survive a deploy, and `Endpoint` becomes `App`.**
- Split the runtime into a listener, dispatcher and pool that stay up, and engine loops that
  reload on a new deployed set. If the generated SQL is unchanged, swap the registry in
  place; otherwise stop dispatching, wait a bounded grace for in-flight acts to be answered
  and recorded, cancel invocations and observations, and restart the watchers and queues.
- Rename `Endpoint` to `App` across the SDK, the docs and every example, in its own commit,
  with no alias.
- Exit: a deploy keeps every worker connected, and a deploy that changes the SQL loses no
  act.

## 6. Open questions

Decided:

- **Q1. A WebSocket, not gRPC** (section 4.1). Revisit if the runtime grows other RPCs beside
  the worker connection, such as an admin API, which gRPC would serve from the same
  `.proto`.
- **Q2. `Endpoint` becomes `App`, not `Worker`** (phase 4). The object is one code version's
  declarations, used by deploy, manifest and rollout planning with no worker involved; a
  worker is a process serving an app. Every example is already `app.py`.
- **Q3. Rollout planning runs in the planning process** (section 4.3).
- **Q4. `retire` is the only way a version leaves the set**, and `retire --force` parks
  (section 4.3).
- **Q5. No sticky warm state in v2.** The largest warm snapshot in the profiles is 24 keys,
  and a worker that keeps snapshots is no longer stateless. If size ever matters, `Entry`
  can carry a digest instead of the bytes, with a worker-side cache from (key, digest) to the
  parsed value, where a missing digest is an ordinary miss; field 3 is reserved for it. Look
  again at about 6 ms of worker decode per MB of snapshot.
- **Q6. Independent ceilings per kind**, no shared pool (section 4.7).
- **Q8. `Welcome.effective` reports the limit the runtime will use, for logs only**
  (section 4.7).

Open:

- **Q7. Index `world_rows`, or look up by key per relation.** Indexing removes the fetch tail
  (section 2.6) but holds every user row in memory. The record tail needs its own cause found
  first.
