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
- **No more `needs` rounds.** A body that misses a key asks for it on the connection and goes
  on, instead of ending the round and running again from the top with a bigger snapshot.

The transport alone halves per-round latency at low load. Fetching in the middle of a
round removes whole round trips. Workers connecting out is what lets one endpoint run on
many processes without the runtime having to discover them (section 4.1).

This is a research project, so v2 replaces v1 outright. HTTP, the batch envelopes, `needs`,
the round loop and endpoint URLs are removed rather than kept beside the connection.

## 2. Where the time goes today

### 2.1 Measurements

The benchmark scripts live outside the repo for now (phase 0 brings them in). Setup:
macOS, localhost, Python 3.13. The endpoint runs in its own process. The request is
`tests/protocol/blender/03-run1-r3-pending.json` (618 bytes, answered with about 700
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
    instead (section 4.3).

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
- **Credits per kind, counted in items, granted by the worker.** Invocations, observations
  and actions each have their own credit, so a burst of slow model calls cannot hold up the
  workflow bodies that would decide to undo those calls:
  - **Unit.** One credit is one request ID in flight. Transport buffers count bytes, not
    items, so they are only a backstop, as Zeebe found.
  - **Initial grant.** `Hello` carries one per kind.
  - **Accounting.** The runtime holds `available[kind]`. It takes one credit when it sends an
    item and returns it when the answer arrives.
  - **Changing capacity.** `Credit{kind, n}` grants more, for a worker whose capacity grows
    (Temporal's resource-based slot suppliers). `Draining` takes all credit away.
  - **Handing back.** `Release{id}` returns an item without counting it as a failure, as
    durabletask's `Abandon` and Zeebe's yield do.

  A connection that drops returns every credit it held, and its items retry elsewhere. This
  is safe because invocations are pure and observations are memoized. An act lost this way
  follows the lost-response rules (section 4.6).
- **v1 is removed, not kept beside v2.** No HTTP, no `Mz-Agents-Protocol` header or `426`,
  no batch envelopes, `413` splitting or `MAX_BATCH`, and no endpoint URLs. `Hello` carries
  one protocol version, and a mismatch is refused.
- **No `needs`.** Fetching in the middle of a round (section 4.5) is the only way a body gets
  a key it was not sent, so the round loop, the `round` field and `NeedKeys` go away.
- **Tests run over an in-memory session**, the same messages without a socket, in place of
  `httpx.ASGITransport` and `MockTransport`.

### 4.2 Messages

Each WebSocket binary message is one protobuf message: `WorkerMessage` from the worker,
`RuntimeMessage` from the runtime. The worker's first message is `Hello`. The runtime
answers `Welcome`, or closes the connection with a close code and a reason saying why.

```proto
message WorkerMessage {
  uint64 id = 1;                 // Echoes the RuntimeMessage it answers; 0 for Hello and Draining.
  oneof body {
    Hello hello = 2;             // Protocol version, secret, worker name, SDK info, capacity, manifest.
    RoundResult round = 3;       // As InvokeResponse today, or an item error.
    Fetch fetch = 4;             // Keys an invocation needs before it can go on (phase 2).
    ObserveResult observed = 5;
    ActResult acted = 6;
    Draining draining = 7;       // Send no new work; the worker disconnects once in-flight work is answered.
    Credit credit = 8;           // Grants `n` more items of `kind` (invoke, observe, act).
    Release release = 9;         // Hands item `id` back unanswered, as if never sent; not a failure.
  }
}

message RuntimeMessage {
  uint64 id = 1;                 // Request ID, unique on the connection.
  oneof body {
    Welcome welcome = 2;         // Accepted: the code version it is registered under.
    Invoke invoke = 3;           // As InvokeRequest today, plus deadline_ms.
    Values values = 4;           // Answer to a Fetch: keys at the invocation's read_at (phase 2).
    Observe observe = 5;
    Act act = 6;
    Cancel cancel = 7;           // Stop work on `id`; it is answered `deadline` or not at all.
    Closing closing = 8;         // The runtime is stopping: finish in-flight work and reconnect elsewhere or later.
  }
}
```

The manifest travels in `Hello`. There is no separate manifest call.

### 4.3 Workers, versions and deploy

Two sets are kept apart:

- **Deployed manifests say which code versions exist.** `deploy` writes each manifest it
  deploys into an engine table: the code version, the manifest and its hash, inserted and
  never updated. Each deploy also inserts the set of hashes it deployed, and the latest set
  is current. The runtime reads that set on start and builds everything it builds from
  manifests today:
  - `EngineSchema` and its maintenance SQL,
  - the `Registry`'s workflow, action and observable lookups,
  - `_pin_single_versions`.

  None of it depends on which workers are connected, so a version whose workers are all
  momentarily away does not change routing, and a runtime with no workers connected yet
  still runs maintenance.
- **Connections say which workers can serve a version now.** On `Hello`, the runtime
  accepts a worker only if:
  - its secret matches, and
  - its manifest's hash is in the current deployed set.

  An accepted worker joins its code version's pool. Work for a version goes to the
  connected worker of its pool with the most free capacity. Work for a version with no
  connected worker waits, as work for an unreachable endpoint waits today, and the runtime
  logs it once per version.

A worker built from code that was not deployed is refused with a status naming its code
version and manifest hash, so the operator sees "deploy first" rather than silently wrong
SQL.

Where manifests come from, now that there are no endpoint URLs:

- **`mz-workflows deploy` takes `module:attr` targets** (as `serve` does today) or manifest
  JSON files. `mz-workflows manifest module:attr` writes the JSON for CI.
- **`mz-workflows run` takes no endpoints.** It takes `--listen HOST:PORT`, and `--deploy`
  is removed: deploy is an explicit step.
- **`mz-workflows serve module:attr --runtime HOST:PORT [--workers N]`** starts N worker
  processes, each connected to the runtime. It reconnects with backoff, and drains on
  SIGTERM.
- **`mz-workflows dev`** deploys from the target, starts the runtime listening on a free
  localhost port, and connects one worker to it over a real WebSocket, so development exercises
  the same path as production.

Rollout planning (`rollout plan`, `Client.rollout`, `runtime/rollout.py`) runs the new
version's bodies against open cases. Today it calls the endpoint from the planning
process, and under this design that process can no longer reach a worker. Planning imports
the target version's `Endpoint` (`module:attr`) and runs it over an in-memory session in
the planning process. `_ready` checks the imported manifest's version and hash against the
deployed set instead of fetching `/manifest`.

`Endpoint` keeps its name in phase 1. Section 6 asks whether to rename it.

### 4.4 No worker connected

With HTTP, a refused connection and a lost response are both an `httpx.HTTPError`, so
the runtime treats both as "maybe sent". With workers connected to the runtime, the
dispatcher knows before it picks a worker whether any worker of a version is connected.
"No worker" is a distinct state in which nothing was sent. "Sent on a connection that then
died" keeps the lost-response rules.

The engine does not need workers. Starts and signals are accepted, timers fire, cases
whose source rows leave are undone in the engine, and the Sealer seals finished cases
(`runtime/sealer.py` calls no endpoint). Only work that runs user code waits:

| Work | Today, against an unreachable endpoint | With no worker of its version connected |
|---|---|---|
| Invocation | Queue retries with backoff capped at 60 s (`watch.py`), opening a read transaction and logging a stack trace on each attempt. | Waits for a worker before opening its read transaction, so it pins no `read_at`. Sent when one connects. |
| Observation | A connection error counts as an attempt (`caller.py`). After `retry.max_attempts` the error is recorded in `results`, and the body sees `ObservableError`. | Waits without counting an attempt. Nothing is recorded in `results`. |
| Action | `attempting` is written before each send, and a connection error is a lost response (`effects.py`). Idempotent: retried within `ttl_ms`, then `unknown`. Not idempotent: `unknown` at once. | Waits for a worker before writing `attempting`. Uses no attempt and none of the `ttl_ms` window, and never becomes `unknown` for want of a worker. |
| Undo of an orphan effect | As an invocation: `undo:` cases need a worker serving the action. | As an invocation. |

When a worker of the version connects, the waiting work goes to it at its advertised
capacity, oldest first. Each invocation runs at a fresh `read_at` and sees what happened
meanwhile, timers that fired included.

Waiting has no deadline. A version whose workers never return holds its cases, and the
effects they maintain stay held rather than being undone. That is what a failure leaves
standing everywhere else, and retiring the version (Q4) is how an operator ends it. A
worker refused at `Hello` (section 4.3) counts as no worker.

Visibility:

- The runtime logs once when a version loses its last worker and once when it regains
  one, not once per case.
- `mz-workflows why` and `CaseHandle.describe` show waiting work as "waiting for a
  worker of `<version>`".

### 4.5 Fetching in the middle of a round (phase 2)

Today a missing key raises `NeedKeys`. On the connection, the SDK instead sends
`Fetch{keys: deferred + missing}` for the invocation and blocks the body's thread until
the runtime answers `Values` with those keys at the invocation's own `read_at`, in the
same read transaction. The body goes on where it stopped.

This changes the protocol, not engine semantics:

- **Reads are unchanged.** Every value still comes from one read transaction at one
  `read_at`, and the emission lists the same reads. The round limit (8 rounds or 5 s)
  becomes a limit on fetches and on how long the read transaction stays open, with the same
  restart at a fresh `read_at`.
- **The worker holds state only for the life of one invocation.** If the connection is lost,
  the runtime runs the invocation again from the start on another worker, which is safe
  because an invocation is pure (Principle 1). Between invocations the worker holds nothing.
- **`ctx.all` still batches.** The SDK collects deferred keys exactly as today and sends
  one `Fetch` per stopping point.
- **The warm snapshot stays** as a prefetch: the first message still carries every key the
  case's last run read, so most invocations never fetch.

Bodies are synchronous, so a blocked body holds its thread. The SDK's body pool is sized
by the advertised capacity, and capacity counts blocked bodies.

`formal/` models runs and reads, not the transport, so no model changes are expected.
Phase 2 confirms this against `formal/MODEL.md` before it lands: a run's reads still come
from one snapshot.

### 4.6 Failure semantics on a connection

| What happens | Runtime does |
|---|---|
| Connection reset or closed | Every item in flight on it fails, nothing is recorded, and each retries alone with backoff, on any connected worker of its version. |
| A worker sends `Draining` | No new work goes to it. Its in-flight items finish normally. |
| Item answered `internal` or `deadline` | That item retries with backoff. |
| `Hello` refused (version, secret, undeployed manifest) | The connection is closed with a close code and a reason saying why. The worker logs it and retries with backoff, so a deploy that lands later admits it. |
| Item refused (unknown name, `code_version`) | That work is parked, as a 4xx is today. |
| No connected worker for a version | Its work waits without using attempts, and is sent when a worker of that version connects (section 4.4). |
| An act's answer never arrives | Retry with the same idempotency key within `ttl_ms`, then `unknown`. The `attempting` row is written before the message is sent, as it is today. |

Keepalive: WebSocket pings in both directions. A connection whose pings stop is treated
as reset.

## 5. Phases

**Phase 0: measure first.**
- Bring the benchmark into `scripts/transport_bench.py`, extended to run a whole
  `Simulation` workload.
- Add spans or counters for rounds per invocation, database fetch time, transport time and
  body time.
- Record a baseline over the `examples/workflows` demos, in particular the distribution of
  rounds per invocation, which phase 2 should bring to one.
- Exit: a table like section 2.1 for a real workload, checked in beside `scripts/baseline.py`.

**Phase 1: workers connect over a WebSocket, and HTTP is gone.**
- Write `proto/mz_workflows/runtime/v2/runtime.proto` (section 4.2). Check in the
  generated `_pb2.py` and `.pyi` files, kept out of ruff, and make `websockets` and
  `protobuf` core dependencies in place of `starlette` and `uvicorn`, and of `httpx`
  wherever only the endpoint client used it.
- Deployed manifests:
  - Add the engine tables for deployed manifests and deployed sets (section 4.3), and
    write them from `deploy`.
  - Load the `Registry`, `EngineSchema`, maintenance and version pinning from the tables
    instead of from endpoints.
- Runtime side:
  - Add a `websockets` server for `/connect` that checks `Hello` and builds pools per code
    version.
  - Replace `EndpointClient` (`runtime/endpoints.py`) with a dispatcher that sends each
    item to a connected worker by free capacity. It keeps the rule that items lost with a
    connection retry alone, and it takes over the coalescer's role, with credits in place of
    batches.
- SDK side:
  - Replace the Starlette app in `sdk/endpoint.py` with a worker that connects, sends
    `Hello`, answers items as they finish, reconnects with backoff and drains on SIGTERM.
  - Make `invoke_batch` and `observe_batch` per-item calls.
- CLI and clients:
  - `deploy` takes `module:attr` targets, and a new `manifest` command writes the JSON.
  - `run` takes `--listen`, and its endpoint list and `--deploy` go.
  - `serve` takes `--runtime`.
  - `dev` wires them together in one process.
  - Rollout planning imports the target and runs it in process.
- Add an in-memory session and move `testing.py`, `ddir/testing.py`, `examples/harness.py`,
  `tests/engine/harness.py` and the transport tests onto it.
- Rewrite `docs/protocol.md` as version 2: sections 1, 2, 4, 5 and 8 change, and the key,
  identity and value sections stay. Regenerate `docs/conformance/vectors.json` and
  `tests/protocol/blender/` in the v2 encoding. Update `docs/guide/operations` for the new
  topology.
- `needs` still exists in this phase, as a `RoundResult` status, so the connection can land
  before the SDK learns to block.
- Exit:
  - the suite is green on both engines;
  - a scenario test kills a worker mid-invocation and the case completes on another;
  - a scenario test stops every worker, starts a case that observes and then acts on an
    action that is not idempotent, and starts the workers again. The case completes with
    no `ObservableError` and no `unknown` effect;
  - the phase 0 benchmark shows the gain at low load (target: within 20% of the
    section 2.1 WebSocket numbers).

**Phase 2: fetching in the middle of a round, and no more `needs`.**
- Add `Fetch` and `Values`, with the invoker holding the read transaction open while it
  answers fetches (`runtime/invoker.py`).
- Make a missing key block the body instead of raising `NeedKeys`, then delete `needs`,
  `round`, `missing` and the round loop.
- Check `formal/MODEL.md` for any statement about rounds, and add fetch fixtures.
- Exit: one message out and one answer per invocation except on a restart, with phase 0's
  per-decision latency measured again.

**Phase 3: many worker processes.**
- Make `serve --workers N` start N processes. Each connects on its own, so the runtime
  needs no change beyond phase 1's dispatch by capacity.
- Exit: invocations per second scale with workers on the `scripts/scale.py` workload, and a
  rolling restart of workers loses no case.

## 6. Open questions

- **Q1. Decided: a WebSocket, not gRPC** (section 4.1). Revisit if the runtime grows other
  RPCs beside the worker connection, such as an admin API, which gRPC would serve from the
  same `.proto`.
- **Q2. Rename `Endpoint` to `Worker`.** An "endpoint" that listens on nothing is a
  misleading name. Renaming touches the public SDK, the docs and every example. The rename
  could land with phase 1 or after it.
- **Q3. Rollout planning in the planning process.** Importing the target version's code
  means the planning process needs that code and its dependencies. The alternative is a
  `Plan` message the runtime sends to a connected worker of the target version, which works
  only once such a worker is connected.
- **Q4. Retiring a code version.** A version stays in the deployed set until a deploy
  leaves it out. Deploy should refuse to drop a version that still has live cases, or say
  so.
- **Q5. Sticky warm state.** The warm snapshot (every key the case's last run read) is
  still sent with each invocation. A worker that keeps it per case, as Temporal's sticky
  cache does, would receive only changed keys. Routing a case to the same worker each
  time is natural now that the runtime picks the worker. But keeping the snapshot gives up
  the stateless worker, and it is not worth it until phase 0 shows snapshot size matters.
