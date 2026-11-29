# Runtime ↔ worker protocol, version 2

Status: **draft** (2026-11-28). This document proposes how user code connects to
the agent runtime once the runtime is a Materialize catalog object running in a
cluster and reading and writing persist directly. It replaces the transport of
[version 1](protocol.md) and keeps its payloads. Where a section here says
"as in v1", the v1 text is normative.

> **Superseded in part (2026-11-29).** The Materialize design doc
> `doc/developer/design/20261129_materialized_workflows.md` now owns how a
> worker connects, and differs from §2 and §4.1 below in four ways.
>
> - A worker first makes a handshake request to environmentd, which answers
>   with an address, a TLS server name and a ticket.
> - environmentd does the catalog checks in that handshake: privileges, the
>   code version, and the manifest digest. `Register` carries only the ticket,
>   a worker ID and the kinds of work.
> - balancerd terminates TLS and relays HTTP/2 to the replica. It does not
>   pass TLS through, as §2.1 says. It needs a worker listener that offers
>   ALPN `h2`.
> - There is no stable per-runtime hostname. The handshake names the active
>   replica, and a worker repeats it after a disconnect.
>
> The object is also called `WORKFLOW RUNTIME` there, not `AGENT`.

## 0. What changes and what does not

Version 1 has the runtime call stateless HTTP endpoints. Version 2 reverses the
direction: **workers dial in** to the runtime and hold a long-lived stream, the
way Temporal, LittleHorse, Zeebe and Inngest Connect workers do. Three things
change:

1. **Direction.** Workers open the connection, through balancerd, directly to
   the cluster replica that runs the runtime. No inbound networking into the
   customer's environment is needed.
2. **Flow control.** Workers grant credits per kind of work. Batches, batch
   sizes and in-flight batch limits go away.
3. **Invocation.** A body that touches a key it was not given asks for it and
   waits on the stream, instead of answering `needs` and re-running from the top.

These do not change: values and encoding (v1 §3), the invoke request and
response (v1 §5.1, §5.2), keys (v1 §6), identities and their verification (v1
§7), the observe and act payloads and the gate's outcome table (v1 §8), and what
the runtime records for each outcome (v1 §9).

A push transport for serverless targets carries the same messages (§12), so an
SDK implements one handler and two transports.

## 1. Roles

- **The runtime** is a catalog object (`CREATE AGENT`, §14) that runs in a
  cluster. It reads the engine's views and writes the engine's shards through
  persist. It owns every value, decides what is due, assigns work, verifies every
  answer and records it. It is the gRPC **server**.
- **A worker** is a process built with an SDK that hosts workflow bodies,
  observable bodies and action bodies for one code version of one agent. It holds
  no state between tasks that the protocol relies on, never connects to
  Materialize over SQL, and keeps action and model credentials to itself. It is
  the gRPC **client**.
- **balancerd** routes a worker's connection to the runtime by TLS SNI, as it
  routes HTTPS today. It does not inspect the stream.
- **environmentd** issues the short-lived ticket a worker presents when it
  registers (§2.2). It is not on the data path.

### Principles

Principles 1 to 4 of v1 hold unchanged: the body is a pure function of its
invocation, the runtime owns every value, the runtime owns time, and the SDK
owns identity. Version 2 adds:

5. **Workers dial out.** A worker needs outbound access to Materialize only,
   which it has for SQL already.
6. **Credits bound work.** The runtime never assigns a worker more of a kind of
   work than the worker granted (§5).
7. **Deployment is DDL.** Declarations live in the catalog. A worker proves it
   was built against them and cannot change them by connecting (§4.1).
8. **Losing a stream loses no decision.** Every task's fate after a lost stream
   is the fate v1 gives a lost HTTP response, except that an act's worker may
   still deliver its result within a grace period (§9.2).

## 2. Connecting

### 2.1 Address

Each runtime has one stable hostname, for example
`<runtime-id>.agents.<environment-host>`. balancerd resolves it by SNI to the
replica that currently leads the runtime (§2.4) and forwards the TCP connection
without terminating TLS, as on its HTTPS path. clusterd terminates TLS on a
listener dedicated to workers, with the environment's certificate.

### 2.2 Tickets

clusterd holds no catalog and cannot check privileges, so a worker gets a ticket
from environmentd first:

```
POST /api/agents/tickets          (environmentd HTTP API, authenticated as a role)
{"agent": "support.refunds", "code_version": "42"}

200
{"ticket": "<signed>", "address": "u123.agents.<environment-host>:6880",
 "expires_at": 1793905800000}
```

environmentd issues the ticket only when the role passes the checks of §13. The
ticket names the role, the agent, the code version, the runtime, an expiry and
the catalog's privilege epoch, and is signed with a key the controller hands to
the runtime with its description. A ticket lives 15 minutes. A worker renews it
on the open stream with `Reauth` before it expires (§4.3).

A ticket that is expired, signed by another key, or issued for another runtime
is refused at `Register` with `unauthenticated`.

### 2.3 Transport

- gRPC over HTTP/2, one bidirectional stream per worker process:

  ```proto
  service AgentRuntime {
    rpc Connect(stream WorkerMessage) returns (stream RuntimeMessage);
  }
  ```

- The envelope is protobuf. Every payload that v1 defines (invoke request and
  response, observe and act requests and responses) travels as **UTF-8 JSON
  bytes** inside a `bytes` field, encoded as v1 §3 says. This keeps exact decimal
  text, keeps RFC 8785 hashing over the same documents, and keeps
  `docs/conformance/vectors.json` and `docs/protocol.schema.json` as the
  contract for payloads.
- A message is at most 16 MiB in either direction. A larger invoke payload is a
  `SnapshotTooLarge` failure, as in v1 §9.
- HTTP/2 PING keeps the connection alive. The runtime closes a stream that has
  not answered a PING in 3 × `heartbeat_ms`.

### 2.4 Leader

On a cluster with several replicas the runtime runs on each, and the replica
holding the writer epoch of the runtime's shards leads. Only the leader assigns
work. Its writes are fenced by persist, so a deposed leader records nothing,
whatever answers it still receives. The orchestrator points the runtime's
hostname at the leader. A replica that is not the leader refuses `Register` with
`not_leader`, and the worker reconnects after backoff, by which time resolution
has caught up.

During a zero-downtime upgrade the new generation hydrates in read-only mode. A
runtime in read-only mode refuses `Register` with `read_only`. Until it is
promoted, the old generation keeps serving.

## 3. Messages

```proto
message WorkerMessage {
  oneof msg {
    Register register = 1;
    Reauth reauth = 2;
    Credit credit = 3;
    Need need = 4;
    TaskResult result = 5;
    Heartbeat heartbeat = 6;
    Drain drain = 7;
  }
}

message RuntimeMessage {
  oneof msg {
    Registered registered = 1;
    Refused refused = 2;
    Task task = 3;
    Values values = 4;
    Cancel cancel = 5;
    Closing closing = 6;
  }
}
```

The fields are given in the sections that use them. A peer that receives a
message it does not expect in the current state closes the stream with
`Closing{protocol_violation}`.

## 4. Sessions

### 4.1 Register

The first message on a stream:

```proto
message Register {
  uint32 protocol = 1;          // 2
  string sdk_name = 2;
  string sdk_version = 3;
  string worker_id = 4;         // stable for the life of the process
  string ticket = 5;
  string agent = 6;
  string code_version = 7;
  bytes manifest_digest = 8;    // H("manifest", manifest) over the v1 §4 manifest
  repeated Kind kinds = 9;      // INVOKE, OBSERVE, ACT
  repeated Credit credits = 10; // initial credits, §5
  Resume resume = 11;           // optional, §9.2
}
```

The runtime answers `Registered{session_id, heartbeat_ms, lease_ms}`, or
`Refused{reason, message}` and closes the stream. `reason` is one of:

| Reason | Meaning | Worker does |
|---|---|---|
| `unauthenticated` | Ticket missing, expired, forged or for another runtime | Get a new ticket |
| `permission_denied` | The ticket's privilege epoch is revoked (§13) | Stop, and report |
| `protocol_version` | `protocol` is not supported. `supported` lists what is | Stop, and report |
| `unknown_version` | `code_version` is not a version of the agent | Stop, and report |
| `manifest_mismatch` | `manifest_digest` differs from the deployed version's | Stop, and report |
| `not_leader` | This replica does not lead the runtime | Reconnect with backoff |
| `read_only` | The runtime is in read-only mode | Reconnect with backoff |

The manifest itself is not sent. It is the catalog's, created by DDL (§14), and
the digest is how the worker shows its code was built from it. This replaces the
v1 `GET /manifest` fetch, the `409 code_version` answer, and the rule that the
runtime refuses an endpoint until `mz-agents deploy` has run.

A worker that serves a kind but declares none of its names (for example `ACT`
with no actions in the manifest) is refused `manifest_mismatch`.

### 4.2 Drain

A worker that wants to stop taking work, for example on SIGTERM during a scale
down, sends `Drain{}`. It grants no more credits, finishes its in-flight tasks,
sends their results, and closes the stream. The runtime assigns it nothing after
`Drain`.

The runtime sends `Closing{draining}` when the worker's code version is retired
or the runtime is shutting down. The worker then behaves as if it had sent
`Drain`. `Closing` also carries `ticket_expired`, `permission_denied`,
`not_leader` and `protocol_violation`. On any of these but `draining`, the
runtime treats every task still in flight on the stream as lost (§11).

### 4.3 Reauth

`Reauth{ticket}` replaces the stream's ticket. The new ticket must name the same
role, agent, code version and runtime. A stream whose ticket expires is closed
with `Closing{ticket_expired}`.

## 5. Credits

```proto
message Credit { Kind kind = 1; uint32 n = 2; }
```

Credits are incremental. Each `Task` of a kind uses one credit of that kind, and
the runtime never sends a task without one. A worker grants credits as slots
free up, typically one per `TaskResult`. A worker cannot take credits back. It
sends `Drain` instead.

Credits are how a worker states its capacity. Nothing else in the protocol
limits concurrency on a stream. The runtime's own limits (the gate's lock per
business key, action budgets, the observable retry policy) still apply on top.

## 6. Tasks

### 6.1 Assignment

```proto
message Task {
  string task_id = 1;           // unique per assignment
  uint64 deadline_ms = 2;       // from when the task is sent
  oneof work {
    bytes invoke = 3;           // v1 §5.1 InvokeRequest, JSON
    bytes observe = 4;          // v1 §8.3 ObserveRequest, JSON
    bytes act = 5;              // v1 §8.2 ActRequest, JSON
  }
}
```

A task is held under a lease of `lease_ms` (from `Registered`) from when it is
sent. A `Heartbeat{task_id, progress}` from the worker renews the lease. A task
whose lease expires is lost (§11) whether or not the stream is still open. This
is how the runtime tells a model call that takes three minutes from one that
hangs, without one timeout for every kind of work.

`deadline_ms` is how long the worker may work on the task. A task not finished
by then is answered with the item error `deadline`.

### 6.2 Results

```proto
message TaskResult {
  string task_id = 1;
  oneof outcome {
    bytes response = 2;         // v1 §5.2, §8.3 or §8.2 response, JSON
    ItemError error = 3;
  }
}

message ItemError { string type = 1; string message = 2; }
```

`ItemError.type` is one of the v1 item errors (`bad_request`, `not_found`,
`internal`, `deadline`) or `cancelled`, the answer to a `Cancel`. A user code
failure is not an item error. It is a response with `status: "failed"` or
`status: "error"`, as in v1.

Every response is verified as in v1 §7 before it is used. A violation records
nothing, backs off the work, and is counted against the stream. A stream with
repeated violations is closed with `Closing{protocol_violation}`.

### 6.3 Cancel

`Cancel{task_id, reason}` asks the worker to stop a task. `reason` is `restart`
(§7.3), `unneeded` (an observation no live run awaits any longer) or `shutdown`.
The worker answers with `TaskResult` carrying `cancelled`, or with the response
if it finished first. The runtime never cancels an act: once an act is sent, its
outcome has to be learned.

## 7. Invoke

### 7.1 The conversation

The invoke payload is the v1 §5.1 request with the warm snapshot. When the body
touches keys the snapshot does not hold, the worker asks for them and the body
waits:

```
runtime                                         worker
   │ read_at := t; take a read hold at t           │
   │ fetch warm keys at t                          │
   │──── Task{invoke, snapshot} ─────────────────▶ │ body runs from the top
   │◀─── Need{task_id, [k1, k2]} ────────────────── │ body waits at its first missing key(s)
   │ fetch k1, k2 at t                             │
   │──── Values{task_id, values, absent} ────────▶ │ body continues
   │◀─── TaskResult{pending | done | failed} ────── │
   │ release the hold; verify; record the run      │
```

```proto
message Need   { string task_id = 1; repeated string keys = 2; }
message Values { string task_id = 1; bytes snapshot = 2; }  // v1 §5.1 snapshot shape, JSON
```

- `Need` lists keys in first-touch order, without duplicates and without keys
  already sent. As in v1 §5.3, the SDK reports as many as it can before the body
  has to stop, so `ctx.all(...)` costs one exchange.
- `Values` answers exactly the keys asked, each in `values` or `absent`, read
  at the task's `read_at`.
- The response's `reads` may name only keys the runtime sent in the task or in a
  `Values`. Any other key is a protocol violation. The runtime records the
  values it sent, so Principle 2 holds as in v1.
- The SDK must not let a body observe how long a `Need` took. A body is
  suspended at an `await` while it waits, and the only thing that changes on
  resumption is the values it asked for.

### 7.2 Recording

What the runtime records for `pending`, `done` and `failed` is v1 §5.2,
unchanged. A run is still a function of the snapshot at `read_at`, so the
execution model in `formal/MODEL.md` is unaffected by the conversation.

### 7.3 Limits

The runtime bounds how long an invocation pins `read_at`, as v1 §5.3 does with
rounds:

| Limit | Default | Meaning |
|---|---|---|
| `max_needs` | 8 | `Need` messages answered in one task |
| `max_hold` | 5 s | Time the read hold at `read_at` may be held |
| `max_keys` | as v1 | Keys learned across restarts of one invocation |

When `max_needs` or `max_hold` is reached the runtime sends `Cancel{restart}`,
and once the task is answered or its lease expires, assigns a new task at a
fresh `read_at`, warm with every key learned so far. The new task shares the
`invocation_id` and has a new `task_id`.

### 7.4 Without suspension

A worker may answer a task with a `needs` response (v1 §5.2) instead of sending
`Need`. The runtime fetches `missing` at the same `read_at` and assigns a new
task with `round` + 1 and the larger snapshot. Push transports (§12) work this
way, as does an SDK that cannot suspend a body. The limits of §7.3 count each
such round as one `Need`.

## 8. Observe

The observe payload, its response and its retry policy are v1 §8.3. One task
carries one observation. The runtime may cancel an observation with
`Cancel{unneeded}` when no live run awaits its fingerprint any longer. A
cancelled observation records nothing, and the call is made again if a run
comes to await it.

## 9. Act

### 9.1 Sending

The act payload and the outcome table are v1 §8.2. The runtime writes the
`attempting` outbox row before it sends the task, as in v1, and holds the
business key's lock until the outcome is written or the task is lost.

### 9.2 Resume

A worker keeps the results of acts it finished but could not deliver, in
memory, for `resume_grace_ms` (default 60 s). When it reconnects, its `Register`
carries them:

```proto
message Resume {
  string previous_session_id = 1;
  repeated TaskResult completed = 2;
}
```

The runtime does not treat an act task on a lost stream as a lost response until
`resume_grace_ms` has passed since the stream was lost. A resumed act result is
recorded as if it had arrived on time, if and only if:

- its `task_id` was assigned to `worker_id`, and
- the `attempting` row it was sent under is still the effect's newest, with no
  outcome row after it.

Otherwise it is discarded. When the effect is already `unknown`, the result is
attached to that `unknown` row as evidence for the operator, and the state does
not change (§14, C4).

Resume narrows the cases that end `unknown`, without making any new guarantee:
a worker process that dies takes its results with it, and those acts end as v1
says a lost response does.

Resumed invoke results are ignored, because an invocation is pure and its case
is still due. Resumed observe results are recorded as the Caller records a late
answer, when no result for the fingerprint has landed yet.

## 10. Routing

- An **invoke** task goes to a stream registered for the case's assigned agent
  and code version (`version:` key, v1 §4.3), with `INVOKE` among its kinds and a
  credit free. The `undo:` and `hold:` rules of v1 §4.3 apply as written.
- An **observe** or **act** task goes to a stream whose deployed manifest
  declares the name, with the kind among its kinds and a credit free. Names keep
  one declaration across versions (v1 §4.1).
- Among eligible streams, the runtime picks the one with the most free credits.
  Work with no eligible stream waits in its view (`due`, `open_calls`,
  `admissible`). It is not an error, and it is what the backlog view counts
  (§14, C3).
- Ordering per business key stays in the gate, which takes the key's lock before
  it picks a stream. The protocol guarantees no ordering across tasks.

## 11. Failures

| What happens | Runtime does |
|---|---|
| Stream lost, or task lease expired, with an invoke in flight | Records nothing and releases the read hold. The case stays due and goes to any eligible stream. |
| Same, with an observe in flight | Counts a failed attempt, as an HTTP failure in v1 §8.3, and reassigns it. |
| Same, with an act in flight | Waits `resume_grace_ms` for a resume (§9.2). Then applies the "lost response" row of v1 §8.2: retry with the same key within `ttl_ms` if idempotent, otherwise `unknown`. |
| `ItemError` `internal` or `deadline` | As in v1 §9. |
| `ItemError` `bad_request` or `not_found` | Records nothing, logs an error, and stops sending that name to streams of this code version until a new manifest digest registers. |
| Response fails verification | As in v1 §9, and counted against the stream (§6.2). |
| Leader change | The deposed leader's writes are fenced. It closes its streams with `not_leader`, and workers reconnect to the new leader, which takes every view's state as it finds it (v1 recovery, paper §5.7). |
| No eligible stream for some work | Nothing. The work waits and shows in the backlog. |

## 12. Push transport

For targets that cannot hold a stream, such as AWS Lambda or a scale-to-zero
Cloud Run service, the runtime is the client:

```sql
CREATE CONNECTION refunds_lambda TO AGENT WORKER (
  AWS LAMBDA 'arn:aws:lambda:...:function:refunds:42', AWS CONNECTION aws_conn
);
ALTER AGENT support.refunds VERSION '42' SERVED BY CONNECTION refunds_lambda;
```

- Each task is one request. The request body is the `Task` envelope as JSON,
  with the payload inline, and the response body is the `TaskResult` as JSON.
- There is no `Need`: a missing key is a `needs` response and a new round
  (§7.4). There are no credits: the connection's `MAX CONCURRENCY` bounds tasks
  in flight. There is no resume: a lost response is lost.
- Requests leave clusterd through the existing connection machinery, so AWS
  PrivateLink and SSH tunnels apply.
- Push is opt-in per code version. A version served by a connection takes no
  streams, and the reverse.

## 13. Security

- **Authentication.** A worker authenticates as a Materialize role when it gets
  its ticket, with the same mechanisms as pgwire and the HTTP API (app
  passwords, or workload identity where supported).
- **Authorization.** environmentd issues a ticket only when the role holds
  `USAGE` on the agent and `SELECT` on every relation the version's manifest
  reads. A worker receives rows of those relations in its snapshots, so
  registering must not be a way around `SELECT`. Revoking either privilege bumps
  the catalog's privilege epoch, the controller tells the runtime, and the
  runtime closes streams whose ticket carries an older epoch with
  `Closing{permission_denied}`. That rule is the reason a ticket carries the
  epoch at all.
- **Credentials.** Action and model credentials stay in the worker. Materialize
  never holds them, except a push connection's own (§12), which are secrets in
  the catalog.
- **Isolation.** No user code runs in clusterd. The worker listener is the only
  new surface in the replica, and it accepts only the messages of §3.

## 14. Catalog and SQL changes this protocol implies

| # | Change | Reason |
|---|---|---|
| C1 | `CREATE AGENT <name> IN CLUSTER <c>` and `ALTER AGENT ... ADD VERSION '<v>' (MANIFEST '<json>')` hold the declarations, and rollout moves to `ALTER AGENT ... SET ROLLOUT ...` | §4.1 |
| C2 | `USAGE` on an agent, and the privilege epoch, are what a ticket checks | §13 |
| C3 | `mz_internal.mz_agent_backlog (agent, code_version, kind, actionable, oldest_ms)`: work that is due, open or admissible now, excluding future timers, work in retry backoff, and work held by a pause, conflict or operator | §10, and autoscaling with KEDA's PostgreSQL scaler |
| C4 | An `unknown` outbox row can carry late evidence from a resumed result, which no rule reads | §9.2 |
| C5 | `mz_internal.mz_agent_workers (runtime, session_id, worker_id, role, code_version, kinds, credits, connected_at)` | Operations |
| C6 | A connection type `AGENT WORKER`, and `SERVED BY CONNECTION` on a version | §12 |

## 15. From v1 to v2

| v1 | v2 |
|---|---|
| The runtime is an HTTP client of endpoints | Workers are gRPC clients of the runtime, through balancerd |
| `GET /manifest` and `mz-agents deploy` | `CREATE AGENT ... VERSION` DDL; a worker presents a digest |
| `409 code_version` | `Refused{manifest_mismatch}` or `unknown_version` at registration |
| Shared bearer secret | Role authentication, a ticket, and privileges |
| Batches, `MAX_BATCH`, in-flight batch limits | Credits per kind |
| `deadline_ms` per batch, HTTP timeouts | `deadline_ms` and a lease per task, renewed by heartbeats |
| `needs` and a re-run from the top | `Need` and `Values` on the stream; `needs` kept for push and as a fallback |
| A timed-out `/act` is a lost response | Lease, then resume within a grace period, then a lost response |
| A 4xx parks work until the runtime restarts | Registration refuses the worker; work waits for an eligible stream |
| No way to stop an unneeded observation | `Cancel{unneeded}` |

## Open questions

- **Q1. balancerd's SNI path.** This draft assumes balancerd can route the
  worker hostname to a replica by SNI without terminating TLS, as it does for
  HTTPS to environmentd. It needs checking against balancerd's resolver, and the
  orchestrator needs a stable per-runtime address that follows the leader.
- **Q2. gRPC or WebSocket.** HTTP/2 through corporate proxies is less reliable
  than WebSocket, which is why Inngest Connect chose the latter. The messages of
  §3 frame over either. Should the SDK offer WebSocket as a fallback?
- **Q3. Prefetch.** Should `Need` let a worker ask for keys it expects to read
  before the body blocks? It cuts exchanges, at the cost of reads the body may
  never use.
- **Q4. Leader election.** Writer epochs fence a deposed leader's writes. Which
  component decides the leader, and how quickly does the hostname follow?
- **Q5. Read holds under load.** A slow worker now holds back compaction of the
  engine's shards for up to `max_hold`. Is 5 s right when the runtime holds
  persist read holds rather than a SQL read transaction?
