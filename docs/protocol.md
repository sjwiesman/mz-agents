# Runtime ↔ worker protocol, version 2

This document is the contract between the two halves of mz-workflows. The messages are
defined in `proto/mz_workflows/runtime/v2/runtime.proto`, and this document says what
they mean. The engine semantics come from the Notion doc "Durable Workflows as
SQL". Where this protocol needs something that SQL does not have yet, the change is
listed under [SQL changes this protocol implies](#sql-changes-this-protocol-implies).

## 1. Roles

- **The runtime** (`mz-workflows run`) is the only process that connects to Materialize.
  It subscribes to the engine's views, decides when to invoke a workflow's body
  for a case, assembles what the body may read, records what it emitted, asks
  workers for observable answers, and admits and executes effects. It **listens**:
  workers connect to it.
- **A worker** (`mz-workflows serve`, or `mz_workflows.serve(...)` inside a user's
  app) hosts workflow code, observable bodies and action bodies. It **dials** the
  runtime and keeps one connection open, so it needs no address the runtime can
  reach. It holds no state between items and never connects to Materialize.

One runtime serves many workers. Each worker serves exactly one **code version** of a
set of workflows, named in its manifest (§4). The workers of one code version are a
**pool**: any of them can take any item for that version. Two versions of the same
workflow are two pools, and the runtime routes each case to the version it is assigned
(§4.3). Scaling out is more workers, and the runtime does the scheduling.

### Principles

1. **An invocation is a pure function.** An `Invoke` maps (workflow code, invocation)
   to a `RoundResult`. The same invocation always produces the same result. Sending
   an invocation again is always safe.
2. **The runtime owns every value.** The worker reports *which* keys a body read,
   never *what* it saw. The runtime records the values from the snapshot it sent.
   This keeps the stored read values byte-identical to what `current` holds, which
   is what the `rollback` comparison needs.
3. **The runtime owns time.** Logical time (`read_at`), settle windows and
   carried-forward deadlines are computed or supplied by the runtime. The worker
   never reads a clock.
4. **The worker owns identity.** Call fingerprints and effect IDs are derived from
   content only the SDK can see in full (types, prompts, arguments). The runtime
   recomputes each one from the answer it receives and rejects a mismatch (§7).
5. **Nothing is sent that cannot be answered.** The runtime hands an item to a
   connection only against a credit the worker declared (§2.3), and reserves nothing
   in the engine for work that no connected worker can take.

## 2. Transport

### 2.1 The connection

A worker opens a WebSocket to the runtime:

```
GET /connect
Sec-WebSocket-Protocol: mz-workflows.v2
Authorization: Bearer <token>
```

- The subprotocol names the protocol version. A request that does not offer
  `mz-workflows.v2` is answered `400` and no connection is made.
- The token is a secret shared by the runtime and its workers (`$MZ_WORKFLOWS_TOKEN`
  on both sides). The runtime compares it before the upgrade and answers `401` to a
  request without it. A worker that holds the token is trusted with every snapshot
  and every action's arguments of its code version, and its answers are recorded.
- A runtime with no token listens on loopback only. A worker dials `ws://` only to a
  loopback host, and `wss://` everywhere else, unless told otherwise.
- Messages are binary, one protobuf message each: a `WorkerMessage` from the worker
  and a `RuntimeMessage` from the runtime. Neither side compresses.
- Each side names the largest message it accepts: the worker in
  `Hello.max_message_bytes`, the runtime in `Welcome.limits.max_message_bytes`. The
  default is 16 MiB. §9 says what happens to an item that does not fit.
- The runtime pings every connection (`Welcome.ping_interval_ms`), and a connection
  that stops answering is closed and its items are lost (§2.4).

### 2.2 Hello and Welcome

The first message on a connection is the worker's `Hello`:

| Field | Meaning |
|---|---|
| `worker` | A name for logs. |
| `sdk` | The SDK's name and version. |
| `manifest` | The manifest (§4), as JSON. |
| `capacity` | The most items of each kind (`invoke`, `observe`, `act`) the worker takes at once on this connection. Fixed until the connection closes. |
| `max_message_bytes` | The largest message the worker accepts. |

The runtime hashes the manifest (`manifest_hash`, §4.2) and looks the hash up in the
**deployed set**, the manifests `mz-workflows deploy` recorded. A worker whose manifest
is deployed gets a `Welcome`, with the code version it serves, the runtime's name for
the connection, the capacity the runtime will use (the lesser of the worker's and its
own limit, per kind) and the runtime's limits. Any other worker gets a close:

| Close code | Meaning | The worker |
|---|---|---|
| `4400` | The first message was not a `Hello` the runtime could read. | Connects again after a backoff. |
| `4404` | The manifest is not in the deployed set. The reason names the code version and the hash. | Connects again after a backoff: a deploy admits it. |
| `1012` | The runtime is restarting. | Connects again after the shortest backoff. |
| `1001` | The worker is going away (a hung body, §2.5). | |
| `1000` | The worker drained (§2.5). | Does not connect again. |

A worker connects again with a backoff that doubles while it keeps failing, so a
worker started before its deploy, or before the runtime, joins by itself.

### 2.3 Items, credits and leases

The runtime sends three kinds of **item**, each in a `RuntimeMessage` with a request
`id` that is unique on the connection, and the worker answers each with one terminal
`WorkerMessage` that echoes the `id`:

| Item | Request | Terminal message | Safe to send again |
|---|---|---|---|
| One invocation of a workflow's body for one case | `Invoke` | `RoundResult` | Yes (pure) |
| One observation | `Observe` | `ObserveResult` | Yes, by contract: observables must be safe to repeat |
| One attempt of an admitted effect | `Act` | `ActResult` | Only with the same idempotency key, subject to the action's idempotency class (§8.2) |

There are no batches: items are multiplexed on the connection and answered in any
order.

A connection has `capacity` **credits** of each kind. The runtime takes a credit (a
*lease*) before it does anything else for an item: before it opens the read
transaction of an invocation, and before it reserves an effect in the engine. The
credit returns with the item's terminal message. So with no worker of a code version
connected, its cases are not invoked, its observations spend no attempts, and its
effects are not reserved: they wait, and the engine still decides afresh when a
worker returns. An effect that stopped being wanted meanwhile is never sent.

A lease goes to the connection of the pool with the most free credit. An invocation
keeps its lease, and so its connection, until its answer, through every `Fetch` it
sends (§5.3).

The runtime uses fewer credits than the capacity in `Welcome` where it measures that
more would not help:

- **Invocations.** On each connection the runtime keeps in flight about as many
  invocations as the bodies' waits call for: over the last 200 answers within 2 s,
  `ceil(sum(wait_us) / sum(cpu_us))` plus a headroom (a runtime setting, 2 by default),
  from the `timing` of each `RoundResult` (§5.3). An invocation's wait also counts the
  time the runtime holds its credit off the worker, reading its snapshot and recording
  its run, so a body that waits on the engine more than on fetches runs at more than 2.
  A CPU-bound body runs at 2. The limit
  starts at the headroom and moves one step every 100 ms. Across all connections the
  runtime keeps at most its invoke cap in flight, since each invocation holds a read
  transaction. Each free credit goes to the oldest eligible request from a version
  with no invocation in flight. If every eligible version already holds a credit,
  the oldest eligible request wins. This also works when more versions wait than
  there are credits.
- **Observations and actions.** An observable or action whose item is answered
  `throttled` gets a limit across all connections: half of what it had in flight, at
  least 1. It is halved at most once every 2 s, grows by one every 2 s, and is lifted at
  the runtime's limit for the kind.

`deadline_ms` on an item is how long after it arrives the worker may keep working on
it. An invocation with an attempt still to start by then, the first or one after a
fetch, is answered with the item error `deadline` in place of that attempt. An observation still running by then is cancelled and answered
`deadline`. An action body cannot be stopped, so an act runs to its end. The runtime
sends 80% of its own item timeout. An item with no terminal message when the item
timeout passes is **overdue**: the runtime gives up on its answer (a lost answer,
§9), sends `Cancel` for an invocation or observation, and sends no more items of that
kind to the connection until the terminal message arrives, because the credit is
still in use there.

### 2.4 Lost connections

When a connection closes, every item in flight on it has no answer:

- An invocation is sent again, to another worker. Nothing was recorded.
- An observation is sent again. The loss counts as one of its attempts.
- An act that was handed to the connection may have run: §8.2 says what follows. An
  act whose lease's connection closed before the act was handed over was not sent,
  and goes out again as the same attempt.

An item that was in flight on a connection that closed without draining is a
**suspect**: it may be what killed the worker. A suspect is sent next only to a
connection with no act leased or in flight, and no act is leased there while it
runs, so a body that crashes its process cannot take an action's answer with it
twice. An item lost this way three times in a row is **poison**: the runtime stops
sending it and logs an error. A poisoned invocation is parked until the runtime
restarts, and a poisoned observation is recorded as an error.

### 2.5 Draining and hung bodies

A worker that is stopping sends `Draining`. The runtime sends it no new items, the
worker answers what it has, and closes with `1000`. Items lost with a draining
connection are not suspects.

A body still running long after its deadline cannot be stopped from outside. The
worker's watchdog then sends `Draining`, closes with `1001` and ends its process, for
a supervisor to restart it. Synchronous observations continue to count while
their threads run, even after a deadline answer or a reconnect.

## 3. Values and encoding

### 3.1 JSON values

A **value** is a JSON document exactly as Materialize's `jsonb` renders it. World
fields reach `current` through `to_jsonb`, so:

| Materialize type | JSON |
|---|---|
| `text`, `uuid` | string |
| `int2/4/8` | number (integer) |
| `numeric` | number. Decoders must parse it as an arbitrary-precision decimal (`Decimal` in Python), never as a float |
| `float4/8` | number |
| `bool` | `true` / `false` |
| `timestamp`, `timestamptz`, `date` | ISO 8601 string, as `to_jsonb` renders it |
| `jsonb` | itself |
| SQL `NULL` in a present field | JSON `null` |

Numbers keep their exact digits end to end. Every reader (the runtime reading
`jsonb`, the worker reading a request, the runtime reading a response) parses a
number with a fraction or an exponent as an arbitrary-precision decimal, and every
writer writes such a decimal back with its exact text, so no digit is lost. Effect
args built from a `numeric` therefore carry every digit Materialize holds.
(Materialize's `jsonb` drops trailing zeros, `12.50` reads back as
`12.5`, and compares numbers by value.)

The SDK converts values to the declared Python types (pydantic) for user code.
Before that, it rewrites Materialize's timestamp text (`2026-11-17 00:00:00+00`,
valid ISO 8601 but not RFC 3339) as RFC 3339 (`2026-11-17T00:00:00+00:00`).
That conversion never flows back: the worker does not return read values (§1).

### 3.2 Present, absent and null

A key can be **absent** (no row in `current`), or **present** with a value that
may be JSON `null`. These are different. A field holding SQL NULL is present with
value `null`, and an observable result that has not arrived is absent. On the wire, a
snapshot carries present keys in `values` and absent keys in `absent` (§5.1). A key
in neither list is **unknown** to the worker: reading it ends the attempt, and the
worker fetches it (§5.3).

### 3.3 Time

- Logical times are **`mz_timestamp`s as JSON integers**: milliseconds since the Unix
  epoch on Materialize's timeline. These are below 2^53, so they are exact in JSON.
- Durations are integer milliseconds and are named `*_ms`.
- `ctx.now` is `read_at` converted to an aware UTC `datetime`.

### 3.4 Canonical JSON, objects and hashing

Every number is an **exact decimal**. `3`, `3.0` and `3.00` are one value, an
integer of any size is exact, and a decimal keeps every digit. A float is the
decimal its shortest round-tripping text denotes, so `0.7` gives the same
identity whether a reader parsed it as a double or as a decimal (§3.1).

**Object encoding.** `encode(value)` is a byte string, injective on JSON values
compared this way (`protocol/objects.py`):

| Value | Encoding |
| --- | --- |
| null, true, false | `N`, `T`, `F` |
| integral number | `I`, sign (`+` or `-`), varint length, its digits |
| other number | `D`, sign, varint length, its digits with no leading or trailing zero, varint count of digits after the point |
| string | `S`, varint length, its UTF-8 bytes |
| array | `A`, varint count, each item |
| object | `O`, varint count, then each member as varint key length, key bytes, value, sorted by the key's UTF-8 bytes |
| object reference | `R`, the 32 bytes of the referenced object's ID |

Varints are unsigned LEB128. An object's ID is
`hex(sha256("mzobj" + [1] + encode(value)))`, 64 hex characters, where `1` is
the object version.

**Canonical JSON** is the text form of the same equality, used for business keys
and budget partitions (§7.3): members sorted by the UTF-8 bytes of their keys, no
insignificant whitespace, strings as JSON writes them, and each number with every
digit, laid out as ECMAScript lays out a double: plain while the decimal point is
within 21 places left or 6 places right of the digits, with an exponent
otherwise (`1e-7`, `1e+21`).

A value with no encoding is refused, and the run fails (§9):

- NaN and the infinities;
- an object key that is not a string;
- in the Python SDK, sets, whose iteration order differs between processes.

Absolute times given to the SDK (`ctx.sleep_until`) must carry a timezone, so a
deadline does not depend on the host.

`H(tag, doc)` = the first 32 hex characters of
`sha256("mzid" + encode([tag, 2, doc]))`. Here `tag` names the kind of identity,
so two kinds of identity can never collide, and `2` is the identity version.

## 4. The manifest

A manifest declares what one code version serves. It is the JSON below, and it travels
two ways: `mz-workflows deploy` records it in the engine and generates the engine's
SQL from the deployed set, and every worker sends it in `Hello` (§2.2).
`mz-workflows manifest module:APP` writes it to a file, for a deploy from CI.

```json
{
  "protocol": 2,
  "sdk": {"name": "mz-workflows-python", "version": "0.1.0"},
  "code_version": "2026-11-05.1",
  "build": "5f0c…",
  "workflows": [
    {
      "name": "order_exception",
      "cases": {"relation": "support.open_tickets", "key": "case_id",
                "columns": ["order_id", "customer_id", "channel", "body", "opened_at"]},
      "grace_ms": 0,
      "uses": {"actions": ["payments.refund", "email.send"], "observables": ["carrier.track"],
               "children": ["fraud_review"]}
    }
  ],
  "views": [
    {"relation": "support.orders",        "key": "order_id", "columns": ["total_cents", "tracking_no"]},
    {"relation": "payments.payment_state", "key": "order_id", "columns": ["refunded_cents", "open_chargeback"]},
    {"relation": "support.refund_policy", "key": null,       "columns": ["auto_limit_cents"]},
    {"relation": "support.open_tickets",  "key": "case_id",
     "columns": ["order_id", "customer_id", "channel", "body", "opened_at"]}
  ],
  "actions": [
    {
      "name": "payments.refund",
      "key": ["order_id"],
      "args_schema": {"type": "object", "...": "JSON Schema from the pydantic model"},
      "settle_ms": 8000,
      "idempotency": {"kind": "idempotent", "ttl_ms": 86400000},
      "retry": {"max_attempts": 5, "backoff_ms": 2000},
      "on_conflict": "hold",
      "undo": "payments.reverse",
      "update": null
    }
  ],
  "observables": [
    {"name": "carrier.track", "version": "2",
     "args_schema": {}, "result_schema": {},
     "retry": {"max_attempts": 3, "backoff_ms": 1000}}
  ]
}
```

### 4.1 Rules

- **`code_version` and `build`.** `code_version` names the version, as an operator
  rolls it out. `build` identifies the code itself, bodies included, which the
  declarations leave out: by default a digest of the package's sources, or
  `$MZ_WORKFLOWS_BUILD`. Both are part of the manifest's hash, so a worker whose
  bodies changed is not admitted until its manifest is deployed.
- **One body.** A workflow is one body, and a case is one cell: every
  invocation names a workflow and a case, nothing finer. A `done` run is
  `finished` when the body returned `ctx.end(value)` (§5.2). A check or undo
  workflow's cases never finish: they re-run for as long as they exist.
- **Check workflows.** For every action with a `hold_while` check, the manifest
  carries a virtual workflow named `hold:<action>`, with `check: {kind, action}`
  and no case relation. Its cases are effects (docs/sql-deltas.md D7), its input
  is `{effect_id, args}`, and its output is a bool. It may only read; any other
  ctx call fails the run.
- **Undo workflows.** For every action with an `undo`, the manifest carries a
  virtual workflow named `undo:<action>`, with `undo: {action}` and no case
  relation. Its cases are the action's confirmed orphans, keyed by effect ID
  (docs/sql-deltas.md D11), its input is `{effect_id, args, result}`, and its
  body declares the undo action with `compensates` set to `effect_id`. When
  several deployed versions serve it, the runtime uses the oldest.
- **Steps and iterations are scopes.** A step (`ctx.step`) and each iteration
  of a `ctx.each` or `ctx.loop` loop run inline, in the case's own run, as a *scope* of the
  case (§5.5). They are not workflows and have no cases.

- `cases` is `null` for a workflow whose cases only come from parents (`ctx.child`)
  or from application code (`client.start`).
- **Stays.** A case of a workflow with `cases` is one stay of its row: it
  starts when the row enters the relation and ends when the row leaves. The
  first stay's case ID is the row key, and later stays are `<key>~<n>`
  (`stay_case_id`, `split_stay`), so a row that comes back is a new case with
  none of the earlier stay's seals, approvals or timers. `grace_ms` (default 0,
  allowed only with `cases`) is how long a row may be gone before its stay
  ends: a row back within it resumes the same case.
- `views` has one entry per relation the app reads, with the union of the
  columns any of its views reads. Every workflow's case relation is among them.
  A relation has one key.
- `columns` is the full projection the app may read. Reading any other field
  is an SDK error raised in user code, not a protocol error.
- An action's `on_conflict` settles two versions of one (action, key) with
  different args. `hold` (the default) admits neither until an operator chooses.
  `first` admits the version whose `ready_at` is earliest, and the others are
  superseded.
- An action's `undo`, when set, names the action that reverses its confirmed
  effects. It must be an action of the same manifest. `ctx.undo()` declares it
  with `compensates` set (§7.3), from the `undoable:` key (§6.2). Only an
  action with `undo` may be maintained.
- An action's `update`, when set, names the action that changes a confirmed,
  maintained effect of this one to new args in place. It needs `undo`, and must
  be an action of the same manifest. When a case maintains the same business
  key with other args, the runtime sends `update` with the new args. Without
  it, the runtime undoes the old args and does the new ones.
- Actions and observables are global by name. What the engine reads of an action
  (its budgets, `on_conflict`, `settle_ms`, `undo`, `update` and `detail`) must be
  the same in every deployed manifest that declares it, and `deploy` refuses a set
  that disagrees. What only a worker reads (`args_schema`, `retry`, `idempotency`)
  may differ between versions: an effect is executed by the version recorded with
  it (§4.3).

### 4.2 The deployed set

The engine holds the manifests that were deployed (`deployed_manifests`) and which of
them are deployed now (`deployed_sets`, the newest row). Both are written by inserts
only, and maintenance removes what is no longer current. A manifest is identified by
`manifest_hash`: `H("manifest", manifest)` over its canonical JSON (§3.4), `build`
included.

- `mz-workflows deploy TARGET...` adds manifests to the deployed set. A manifest takes
  the place of the one deployed for its code version. With `--replace` the set becomes
  exactly the manifests given.
- `mz-workflows retire CODE_VERSION` removes a version. It is refused while a rollout
  names the version, an open case is assigned to it, or an effect in flight or an open
  call recorded it. `--force` removes it anyway and undoes nothing: its cases park
  until a rollout moves them.
- A runtime reads the deployed set when it starts, and builds its routing and its
  maintenance from it. It admits exactly the workers whose manifest hash is in the set
  (§2.2). Restart the runtime after a deploy or a retire.
- New relations or columns, and new workflows or actions, need a deploy before any
  worker that declares them is admitted. Removed columns stay in the deployed `world`
  until no deployed version reads them.

### 4.3 Code versions

Each case is assigned a code version by the `version:<wf>/<case>` key (the
`assigned_version` view), read from the newest `rollout` row of its workflow.
Every run reads the key, whatever number of versions serve the workflow, and
records it, so a rollout that assigns the case another version rolls the run
back and the case re-runs on that version. The runtime invokes a worker of
the pool that serves the assigned version. Every item carries `code_version`. A
worker serving a different version answers with the item error `code_version`,
which guards against misrouting.

| Case | Version |
|---|---|
| A case of a workflow with a rollout row | `canary` for `canary_percent` of cases by `crc32(case_id) % 100`, else `live`. With `drain`, a case that has run keeps the version of its newest run |
| An `undo:<action>` or `hold:<action>` case | The `live` version of the workflow whose case declared the effect, the first by name when several did |

Steps and iterations run in their case, on its version. Canary and drain apply
to the cases of user workflows only. An `undo:` or `hold:` case
whose assigned version does not serve it, or that has no assignment, runs on the
oldest deployed version that serves it, since it acts on effects any version may
have declared. Any other case with no assignment runs on the one version serving
its workflow, and waits while several do.

On start, a runtime that serves a workflow at exactly one code version writes a
rollout row moving it to that version when the newest row names another. So a
single version replaced by a new `code_version` (`deploy --replace`) re-runs every
open case on it. Deploy the new version beside the old one and use `rollout plan`
and `rollout apply` (`Client.rollout`) to preview the move first.

**Effects and observations keep the version that declared them.** `eligible`
carries the code version of the run that declares each effect, and the runtime
records the version of the worker it leased on the effect's first `attempting` row.
Every later attempt, across restarts, goes to a worker of that version. An open
call carries the version of the run that asked for it. While that version has no
worker connected, the effect or call waits.

## 5. `Invoke` and `RoundResult`

An `Invoke` runs a workflow's body for one case to an answer: the body returns,
raises or waits. The worker answers with a `RoundResult`. When the body touches a key
it was not given, the worker fetches the key from the runtime and runs the body again
from the top (§5.3).

The JSON below shows the content of the two messages field by field. On the wire they
are protobuf: snapshot values, `args`, `output` and the other JSON values travel as
JSON text in `bytes` fields, written and read with exact numbers (§3.1), and the
runtime passes a snapshot value on exactly as `current` holds it, without parsing it.

### 5.1 Request

```json
{
  "invocation_id": "0b6f1c2e-6a8e-4c39-9a52-9f7a3c1d2e40",
  "code_version": "2026-11-05.1",
  "workflow": "order_exception",
  "case_id": "case-3",
  "reason": "read result:5d0c2f9e8a7b6c5d4e3f2a1b0c9d8e7f",
  "read_at": 1793905200000,
  "snapshot": {
    "values": {
      "row:support.open_tickets/case-3/order_id": "o-3",
      "row:payments.payment_state/o-3/refunded_cents": 0,
      "row:payments.payment_state/o-3/open_chargeback": false,
      "row:support.refund_policy/default/auto_limit_cents": 20000,
      "result:5d0c2f9e8a7b6c5d4e3f2a1b0c9d8e7f": {"result": {"kind": "refund", "amount_cents": 30000}, "error": null}
    },
    "absent": ["race:order_exception/case-3/refund"]
  },
  "timers": {}
}
```

| Field | Meaning |
|---|---|
| `invocation_id` | Unique per `Invoke`. For logs and tracing only. |
| `reason` | Why the body is running, from `due.reason`. Exposed to user code as `ctx.reason`. |
| `read_at` | The logical time of every value in `snapshot`. Becomes `ctx.now`. |
| `snapshot` | What this case can see at `read_at`: values from `current`. |
| `timers` | Deadlines this case already fixed in an earlier run, keyed by their timer, deadline or race key. Lets a named `sleep` or approval `timeout` keep its first deadline across re-runs (§6.3). |
| `deadline_ms` | How long after the `Invoke` arrives the worker may still start an attempt of the body (§2.3). 0 for none. |
| `held` | Peeks the case's latest run made that still hold, as `{key, scope, value, absent}`: that run was pending, and no premise of it made in `scope`, or a scope inside it, changed since, other than a key it waited on, the seal of a scope it ended, or a read in a scope sealed since. A peek of `key` made in exactly `scope` returns `value` (absent when `absent`) in place of the snapshot's, and the runtime records it with that value. Default empty (DD41). |

**Warm start.** The runtime fills `snapshot` with every key the latest run of this
case read, plus the body's input keys (§6.2). The worker fetches any other key the
body reads (§5.3). Each value comes from a read at the same `read_at`.

### 5.2 Response

```json
{
  "status": "pending",
  "reads": [
    {"key": "row:support.open_tickets/case-3/order_id"},
    {"key": "row:payments.payment_state/o-3/refunded_cents"},
    {"key": "row:payments.payment_state/o-3/open_chargeback"},
    {"key": "row:support.refund_policy/default/auto_limit_cents"},
    {"key": "result:5d0c2f9e8a7b6c5d4e3f2a1b0c9d8e7f"},
    {"key": "race:order_exception/case-3/refund",
     "fire_at": 1793919600000, "ref": "result:9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d"}
  ],
  "calls": [],
  "approvals": [
    {"fingerprint": "9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d", "name": "refund", "queue": "refunds",
     "show": {"kind": "refund", "amount_cents": 30000, "rationale": "damaged on arrival"},
     "material": {"kind": "refund", "amount_cents": 30000}}
  ],
  "effects": [],
  "children": [],
  "output": null,
  "finished": false,
  "error": null,
  "logs": [{"level": "info", "msg": "awaiting approval", "fields": {"amount_cents": 30000}}],
  "suspended_on": ["race:order_exception/case-3/refund"]
}
```

`status` is one of:

| Status | Meaning | Runtime records |
|---|---|---|
| `pending` | The body reached an `await` whose key is absent (a result, timer, outcome or child result), or a wait whose row does not satisfy it yet. `suspended_on` names those keys, and `sleeps_until` marks a wait on future timers alone. | A `runs` row with `status = 'pending'`, its `suspended_on` and `sleeps_until`, plus its intents, the `declared` rows of what it declares, and its requests. |
| `done` | The body returned. `output` holds the return value, the case's current outcome, or with `finished` the value of `ctx.end`. | A `runs` row with `status = 'done'`. |
| `failed` | User code raised. `error` is set. | A `runs` row with `status = 'failed'`. Only its reads count, so it re-runs when an input changes (Notion `live_intents`). |

`finished: true` may accompany `done` only, and means the body returned
`ctx.end(value)`. A `done` run without it returned a plain value: the case
stays live, `output` is its current outcome, and the body re-runs when
something it read changes. `finished` asks the runtime to seal the case. The
runtime seals it with the run's `output` once a recheck, after the run is
recorded, finds the run still valid: the latest run of its case, with every
read still current. A run whose read changed before the seal does not end the
case, and the body re-runs. A sealed case no longer runs and its reads stop
counting. Every effect the finishing run declares with `mode: "maintain"`
becomes committed, and those it does not declare are undone as usual. A case
seal is permanent: the case keeps its result and its committed effects even
when its case row or start is removed. A step or iteration that ended in a run
is listed in `scopes_done` and sealed the same way under its scope (§5.5).

A case also ends when its row leaves the case relation (after `grace_ms`) or
when a `stop` fact (`Client.stop`) names it. Either way its maintained effects
that are not committed are undone, its commits not yet sent are withdrawn, and
its children end the same way. A `stop` fact leaves a sealed case unchanged.

| Field | Contents |
|---|---|
| `reads` | Every key the body read, deduplicated, in first-read order. `fire_at` is set on `after:` and `race:` reads. `ref` is set on `race:` reads (the raced key). `scope` is set on a key read only inside a step or iteration: the innermost scope that contains every read of it (§5.5). `premise` is false for a peek (`Rows.peek`): a `row:` key only, never in `suspended_on`, and never beside a read of the same key (a key read and peeked is one read, a premise). A peek is reported once per scope it was made in, with that scope. The runtime records a peek in `intents` with kind `peek` and the value seen, which no rule reads: its change runs nothing again and keeps no run from being accepted. There are no values (Principle 2). |
| `calls` | Observations whose result is still absent: `{fingerprint, kind, request}` with `kind` `"observe"` (§7.1), and `scope` for one a step or iteration makes. An answered call is already in the ledger and is not re-emitted. Every awaited call appears in `reads` as `result:<fingerprint>`. |
| `approvals` | Requests to people (§7.2), with `scope` for one a step or iteration asks. They become `requests` rows of kind `person`, `{case, scope, name, queue, show, material}`. One leaves the reviewers' queue once it is answered, once no live run awaits it, or while its run is rolled back or its producer is re-deciding. |
| `effects` | Every effect the body declared this run, admitted or not: `{effect_id, action, key, args, issue, spend, compensates, scope, mode, commit_after_ms, commit_at_ms}` (§7.3). `spend` holds one `{budget, part, value}` per budget of the action: the budget's name, the partition (the canonical JSON array of its `per` argument fields), and the value spent, for a value budget. `scope` is set as on reads. The emission replaces the previous run's, so an admitted, maintained effect a re-run stops declaring becomes an orphan, unless a step or iteration the case still reaches declared it (§5.5). A committed effect that was sent is never an orphan. The runtime computes `ready_at` (§8.1). |
| `children` | `{workflow, case_id, input, retain_ms, scope}` (§7.4). `retain_ms` is set for a child declared with `retain=`. |
| `scopes_done` | (`pending` and `done`) `{scope, output, input}` for each step or iteration that ended in this run: what it returned, and the input its seal is checked against (§5.5). |
| `output` | The return value as JSON (`model_dump(mode="json")`), or `null`. With `finished`, the value passed to `ctx.end`. |
| `finished` | (`done` only) True when the body returned `ctx.end(value)`. |
| `error` | `{type, message, traceback}` for `failed`: `RoundResult.failure` on the wire. `RoundResult.error` is an item error instead: the invocation was refused or lost, and no other field is set (§9). |
| `timing` | What the worker measured for the item: time queued, CPU time, time waiting for fetched values, and time from start to answer (§5.3). For logs and scheduling, never recorded with the run. |
| `logs` | `ctx.log` entries. They are those of the attempt that answered, so an attempt that ended on a missing key logs nothing and each emission logs once. |
| `suspended_on` | (`pending` only, at least one) The keys whose values made the body wait, each also in `reads`: the awaited `result:`, `outcome:`, `result:case:`, `event_page:`, `input:` or `after:` key, the `race:` key of a wait with a timeout, every awaited key of a `ctx.all`, and the `row:` keys of a `ctx.rows(view)[key]` or `rows.until`. A `row:` key of `rows.until` may be present: the body waits for the row to change. Operators read it as what the case waits on (`CaseHandle.describe`). |
| `sleeps_until` | (`pending` only) Set exactly when the run is a timed wait: every key of `suspended_on` is an `after:` key whose read's `fire_at` is above the request's `read_at`. Its value is the least of those `fire_at`. The runtime recomputes it and refuses a response whose value differs, in either direction, and records it in `runs.sleeps_until`. The engine accepts such a run as the case's decision until that deadline: what it declared stands, and what earlier runs declared that it did not reach is withdrawn. Every other pending run holds what earlier runs declared. |

### 5.3 Fetching keys

```
runtime                                         worker
   │ lease an invoke credit (§2.3)                  │
   │ BEGIN read txn; read_at := mz_now()            │
   │ fetch warm keys at read_at                     │
   │──── Invoke(snapshot) ────────────────────────▶│ run body from the top
   │◀─── Fetch(keys=[k1,k2]) ───────────────────────│ touched k1 (unknown)
   │ fetch k1,k2 at read_at                         │
   │──── Values(read_at, present, absent) ────────▶│ run body from the top
   │◀─── RoundResult(pending | done | failed) ──────│
   │ COMMIT read txn                                │
   │ write txn: runs + intents + requests           │
   │ release the credit                             │
```

A body that touches a key the snapshot does not know ends its attempt. The worker
sends `Fetch` with the `id` of the `Invoke` and the keys it lacks, the runtime reads
them in the invocation's read transaction and answers with `Values`, and the worker
adds them to the snapshot and runs the body again from the top. An invocation has
one `Invoke` and one `RoundResult` however many keys it fetches. The body is pure,
so an attempt that ended on a missing key left nothing behind.

| `Fetch` field | Meaning |
|---|---|
| `keys` | Keys the snapshot lacks, in first-touch order. At least one must be a key the runtime did not send for this invocation. |

| `Values` field | Meaning |
|---|---|
| `read_at` | The `read_at` of the `Invoke`. A worker refuses a `Values` at another time as `bad_request`. |
| `present` | `{key, value}` for each fetched key that has a value. |
| `absent` | The fetched keys with no row in `current`. |
| `more` | True when another `Values` for the same `Fetch` follows, because the values did not fit one message. The worker runs the body again after the last. |

- The runtime holds one read transaction for an invocation, so every value, warm or
  fetched, is read at the same `read_at`, and one lease, so every message of the
  invocation travels on the same connection.
- **The runtime records what it sent.** The values of a run's reads are those the
  runtime put in the `Invoke` and in its `Values`, never anything from the worker.
- **Choosing the pool.** The runtime leases before it reads, from the pool of the
  version the case was last assigned. The assigned version is then read inside the
  transaction. When it differs, the runtime gives the lease back and starts again
  with the right pool.
- **Restart.** A read transaction pins a timestamp, so the runtime bounds it: after
  8 fetches (`Limits.max_fetches`), or when a `Fetch` arrives with the transaction
  open longer than 5 s (`Limits.max_hold_ms`), the runtime answers the `Fetch` with
  `Cancel{RESTART}` in place of `Values`. The worker drops the invocation and answers
  it with the item error `deadline`, which returns nothing but the credit. The
  runtime then sends a new `Invoke`, with a new request `id` and `invocation_id`, at a
  fresh `read_at`, with every key learned so far in its snapshot. This is the only
  case where one invocation of a case takes more than one `Invoke`.
- **A late commit is safe.** If an input changes between `read_at` and the write
  transaction, the recorded read no longer matches `current`. The run lands already
  rolled back and the case is due again at once. The protocol does not need to close
  this window.
- **Many keys per fetch.** In one attempt the SDK collects as many unknown keys as
  it can before it has to stop. `ctx.all(...)` evaluates all its arguments, so
  independent reads and calls cost one `Fetch` together. A sync row read that misses
  ends the attempt at once.
- **A snapshot too large for one message.** The runtime sends the keys the body is
  known to need (its input and the keys a restarted invocation learned) and as many
  of the other warm keys as fit. The worker fetches the rest when the body reads
  them. When the needed keys alone do not fit, or one fetched value is larger than a
  message, the invocation is refused as `too_large` (§9).
- **Giving an invocation up.** When the runtime stops waiting for an invocation (its
  read failed, a `Fetch` broke a rule above, or the item is overdue), it sends
  `Cancel`. The worker still sends the terminal `RoundResult`, an item error, and the
  credit returns with it.
- **Timing.** `RoundResult.timing` reports `queued_us` (ready and not running),
  `cpu_us` (over every attempt, plus a share of the worker's message handling, so
  that summed over a connection's answers it is the CPU its invocations cost), `wait_us` (from each `Fetch` sent to its last
  `Values` received) and `run_us` (first attempt started to answer). The runtime sets
  the connection's invoke limit from `queued_us`, `cpu_us` and `wait_us` (§2.3).

### 5.4 Determinism rules the SDK enforces or documents

A body must be a function of its snapshot, `read_at`, `timers` and code.
The SDK:

- implements suspension and a read of an unknown key as `BaseException` subclasses, so
  `except Exception` in user code cannot swallow them;
- gives `ctx.now` instead of a wall clock, and documents that a body must do no I/O
  outside `ctx`;
- raises a `failed` with type `NondeterminismError` when one attempt reads the same
  key and gets two different values (impossible with an honest runtime; it is a
  guard against bugs in either side). *Not implemented.*
- records `ctx.log` once per emission (§5.2).

A body also sees its own effects. It runs again after an effect it declared
settles (for example when it awaits the outcome), and from then on its
snapshot shows the world as the effect left it, once the source's own rows
reflect it. A decision must therefore rest
on facts its own effects leave unchanged, or still hold once they have
happened. A refund decided by "at most what remains refundable" fails this:
after the refund lands, less remains, and the re-run reverses a refund that
already went out. A check like that belongs to the target system, which sees
each idempotency key once.

### 5.5 Steps and iterations

A step, an iteration of `ctx.each` or `ctx.loop`, and a `ctx.first` run in the
case's own run, as a scope of the case. A scope is named by segments joined by `/`, a segment for each step or
iteration it is nested in, so a component of a segment is escaped (§6.1):

| Segment | For |
|---|---|
| `step:<fn>:<label>` | `ctx.step(fn, *args, key=)`. `label` is `key`'s row-ID text (§6), else `step_args_hash(args)` (§7.4) |
| `each:<name>:<index>` | iteration `index` of `ctx.each(name, ...)`. Loops are never nested in a scope |
| `loop:<name>:<index>` | iteration `index` of `ctx.loop(name, ...)` |
| `step:<fn>~<g>:<label>`, `each:<name>~<g>:<index>` | the same, reached again after an automatic undo voided its seal `g` times |
| `loop:<name>~<g>:<index>` | iteration `index` of a `ctx.loop` reached again after an automatic undo voided one of its iterations, `g` times |
| `first:<name>`, `first:<name>~<g>` | `ctx.first(*waits, name=)`, and the same reached again after an automatic undo voided its seal `g` times |

- **Reads and declarations.** What the body reads, calls, asks and declares
  inside a scope carries the scope (§5.2). Calls and approvals made in a scope
  hash it into their identity (§7.1, §7.2), so two scopes never share an answer.
  Timers and races made in a scope are named `<scope>/<name>` (§6.3).
- **Seal.** A scope that ends is listed in `scopes_done`. The runtime seals it
  under its scope, with its `output` and `input`, once a strictly later recheck
  finds the run, or a newer one that ended the scope with the same `output` and
  `input`, the latest run of a settled case that is not finished, and every
  read made in the scope, or in a scope under it, still current. An iteration is
  sealed only once the iteration before it is. The seal is the
  `sealed:<wf>/<case>/<scope>` key (§6.2). Reads made in a sealed scope stop
  counting: they no longer roll the run back.
- **Reaching.** A body that reaches a scope reads its `sealed:` key first. A
  sealed scope answers from its seal and is not run: a step returns `output`,
  and a loop starts after its newest sealed iteration with that iteration's
  `output` as the state. A keyed step whose sealed `input` (`{"args": [...]}`)
  differs fails with `StepInputChangedError`. An iteration of `ctx.each` has
  `input` `{"chain", "prev", "seed"}`: `chain` is `each_chain` over its items
  (§7.4), `prev` the scope of the iteration before it and `seed` the loop's
  `each_seed`. Over a plain sequence, the loop reads the seals of its items from
  the last down to the first that is sealed, and fails with
  `StepInputChangedError` when that seal's `chain` differs. Over `ctx.events`,
  it reads the loop's `checkpoint:` key instead, then the stream's
  `event_count:` key and the `event_page:` keys that hold the events after the
  `n` iterations sealed, and fails with `StepInputChangedError` when the
  checkpoint's `seed` differs. Once the checkpoint is `voided`, it reads every
  page and the seals as over a plain sequence.
- **First of several.** `ctx.first` resolves its waits in its scope, in
  argument order, and ends the scope with the first that resolves: `output`
  `{"index", "value"}` and `input` null. Once sealed, a run answers from the
  seal without looking at the waits, and their reads, made in the scope, stop
  counting, so a wait that resolves later changes nothing.
- **Checkpoints.** An iteration of `ctx.loop` has `output` `{"state", "stop"}`
  and `input` `{"seed", "prev"}`. The loop reads its `checkpoint:` key (§6.2),
  the newest sealed iteration, and starts after it, or skips the loop when its
  `stop` is true. A `voided` checkpoint moves the loop to its next generation.
  The checkpoint read carries the scope of the iteration after the newest
  sealed one, or the body's once the loop stopped, so a seal that moves the
  checkpoint never rolls back the run that read it.
- **Ownership.** A case reaches a sealed scope when one of its owning runs (its
  newest run, and while that is not done, every run since its newest done run)
  read the scope's `sealed:` key, when the scope is an iteration of a loop whose
  `checkpoint:` key an owning run read and none of whose iterations is
  voided, when the run that sealed a reached scope read
  the key of a scope under it, or when the scope is the `prev` of a reached
  iteration. The case declares what a scope it reaches declared in the run that
  sealed it, held when only held runs reach it. A scope no owning run reaches
  is unreached: its effects are orphans (docs/sql-deltas.md D11).
- **Fresh runs after an undo.** A sealed scope that declared, in the run that
  sealed it or in a scope under it, an effect an automatic undo compensated is
  `voided`. A body that reaches it again runs the scope under its next
  generation `g`. In a scope of generation `g`, the sum of the generations it is
  nested in, an effect declared without `reissue` or `compensates` whose outcome
  at issue `i < g` is `compensated` is declared at issue `i + 1`.

## 6. Keys

Everything a body can read is a key in `current`. Keys are text: `prefix:` followed
by `/`-separated components.

**The grammar is normative and lives in [`docs/keys.abnf`](keys.abnf)** (ABNF,
RFC 5234 and 7405). The test suite translates it to a matcher, and checks every
vector key and every key the SDK emits against it. Components are never empty;
fingerprints are 32 lowercase hex characters.

### 6.1 Escaping

Each component is percent-encoded for exactly `%` → `%25`, `/` → `%2F` and
`|` → `%7C`. Nothing else is encoded. The SQL arms that build keys apply the same
rule:

```sql
replace(replace(replace(x, '%', '%25'), '/', '%2F'), '|', '%7C')
```

The generated `world_rows` and `world` views wrap every ID component in this
expression (SQL change S5), and `world` unescapes the row IDs of the `row:` keys
live runs read with the inverse replacements.

### 6.2 Key grammar

| Key | Value when present | Absent when | Read by |
|---|---|---|---|
| `row:<relation>/<id>/<field>` | The field's value (§3.1) | No such row | `ctx.rows`; the body input of a case from a relation |
| `input:<wf>/<case>` | The `input` a parent or `client.start` gave, JSON null when none was given | No such case at `read_at` | The body input of child and started cases |
| `result:<fp>` | `{"result": ..., "error": ...}` | No answer yet | `ctx.observe`, `ctx.approval` |
| `result:case:<wf>/<case>` | `{"status": "done" \| "failed", "output": <json or null>, "error": <text or null>, "input": <json or null>}`. `done`: the output and input the child case was sealed with. `failed`: the error of the child's latest failed run and the case's current input | Child neither sealed nor failed, or its retained result expired (§7.4) | `ctx.child` |
| `sealed:<wf>/<case>/<scope>` | `{"status": "done" \| "voided", "output": <json>, "input": <json>}`: the output and input of the scope's seal (§5.5). `voided` once an automatic undo voided it | Scope not sealed | `ctx.step`, `ctx.each`, `ctx.first` |
| `checkpoint:<wf>/<case>/<loop>` | `{"status": "done" \| "voided", "index": <int>, "output": <json>, "input": <json>}`: the seal of the newest sealed iteration of `<loop>`, an iteration's scope without its index (`loop:<name>`, `each:<name>`, generation suffix included). `voided` once an automatic undo voided any iteration of the loop | No iteration sealed | `ctx.loop`, `ctx.each` over `ctx.events` |
| `after:<wf>/<case>/<name>` | `{"fired_at": <ms>}` | Before `fire_at` | `ctx.sleep`, `rows.until(timeout=)` |
| `race:<wf>/<case>/<name>` | The raced key's value if it appeared before `fire_at`, else `{"timed_out": true}` | Neither yet | `ctx.approval(timeout=)`, `await ctx.maintain(timeout=)`, `await ctx.commit(timeout=)`, `await ctx.child(timeout=)`, `await ctx.observe(timeout=)`, `await ctx.signal(timeout=)` |
| `outcome:<effect_id>` | `{"state": "confirmed" \| "failed" \| "unknown" \| "superseded" \| "compensated", "result": <json or null>, "error": <text or null>}`. `result` is the action body's return value when confirmed or compensated. `superseded` is not reported while the effect holding the key is being compensated | No final state yet | `await ctx.maintain`, `await ctx.commit`, `EffectHandle.outcome`, `ctx.outcome`, and `ctx.commit` to find a confirmed maintained effect it converts (§7.3). A declaration does not read it to pick its issue: it reads `released:` |
| `released:<effect_id>` | `{"by": "undo" \| "update" \| "decision"}`: the engine compensated the effect by an undo case or an update, or it is `unknown` and an operator chose `reissue` | The engine released nothing | `ctx.maintain` and `ctx.commit` in the body, to name the next issue (§7.3) |
| `decision:<effect_id>` | `{"choice": "done" \| "reissue" \| "abandon", "result": <json or null>, "decided_by": <text>, "note": <text or null>}`: an operator's decision on an `unknown` effect | No decision | `ctx.maintain`, `ctx.commit` and their awaits, `ctx.outcome`, `EffectHandle.outcome` |
| `obligation:<obligation>` | `[{"issue": <int>, "effect_id": <fp>, "args": <json>, "effect_issue": <int>}, ...]`: the effects `commitments` records for a commit obligation, oldest issue first (§7.3) | None recorded | `ctx.commit`, `ctx.outcome(once_per=)` |
| `event_count:<wf>/<case>/<name>` | The number of published events of the stream, an integer. The runtime publishes an event after `Client.send` stores it, at the end of its stream | No event published | `ctx.events` |
| `event_page:<wf>/<case>/<name>/<p>` | The payloads of the published events at positions `32p` up to `32p + 32`, counted from 0, oldest first. A page changes only by growing at its end, until it holds 32. It appears with its first event, so a race on page 0 is decided by the first event published | None of those events published | `ctx.events`, `ctx.signal` (page 0) |
| `version:<wf>/<case>` | The assigned code version (§4.3) | No rollout row assigns the case | runtime only |
| `standing:<wf>/<case>` | `{"output": <json>, "effects": [...]}`: the output of the case's newest done run, and the effects that run declared outside steps and iterations, compensating effects left out, ordered by action, key and effect ID. Each effect is the object the run declared (`action`, `key`, `args`, `issue`, `spend`, `compensates`, which is null, `mode`, `commit_after_ms`, `commit_at_ms`) with `effect_id` and `state`. `state` is `confirmed`, `failed`, `unknown` or `compensated`, and null until the effect has one of those: a state on the way there is not reported, because a run that read it would be rolled back by its own effect's admission. Once `state` is set, `args` are the args the effect was sent with | The case is not live, or has no done run | `ctx.standing`, `ctx.retracting`, `ctx.keep` |
| `undoable:<wf>/<case>` | `{"open": [...], "undoable": [...]}`. `open`: `{"effect_id", "state", "scopes"}` for each effect the case owns that compensates nothing and has no final state, with the scopes it was declared in, and `state` one of `unsent` (no outbox row, or a reservation the gate may still release), `in_flight` (an `attempting` row) or `unknown`. `undoable`: `{"effect_id", "action", "args", "result"}`, newest confirmed first: the confirmed effects whose action declares `undo`, owned by the case, those of the steps and iterations it still reaches included. Compensating and committed effects are in neither | Both lists empty | `ctx.undo` |

**Body input.** The SDK derives the body's input reads from its manifest, so the
request carries no separate input field:

- A workflow with a `cases` relation reads `row:<cases.relation>/<case>/<col>` for
  every declared case column, and receives them as one typed row.
- A child or started case reads `input:<wf>/<case>`, and receives None when it
  holds JSON null.

Every live case has its input keys, so absent input keys mean the case is not
visible at the run's `read_at`. The body then does not run: the run is `pending`
with the input reads alone, so the keys appearing re-runs it.

**Reading a row.** `ctx.rows(view, fields=(f1, f2)).get(id)` reads one key per field.
If every field is absent, it returns `None`. Otherwise it returns the view's row
model holding exactly those fields.

### 6.3 Timers and deadlines

`ctx.sleep(duration, name=n)` reads `after:<wf>/<case>/<n>`:

- If the key is in `request.timers`, the SDK uses that `fire_at`. Otherwise
  `fire_at = read_at + duration_ms`. The first run that records the read fixes the
  deadline as a timer seal, and the runtime passes it in `timers` on every later
  run of the case, including runs after one that never reached the sleep. So a
  re-run cannot push its own deadline back.
- `ctx.sleep_until(t)` uses `t` and ignores `timers`. A run that records a
  different `t` replaces the timer seal, so the deadline moves with the data.

`ctx.rows(view).until(id, predicate, timeout=, name=n)` reads the row, and only when
the predicate does not hold, `after:<wf>/<case>/until:<n>`. `n` defaults to
`<relation>:<id>`.

`ctx.approval(..., timeout=)`, `await ctx.maintain(..., timeout=)`, `await
ctx.commit(..., timeout=)`, `await ctx.child(..., timeout=)`, `await ctx.observe(..., timeout=)` and `await
ctx.signal(..., timeout=)` work the same way. They read **only**
`race:<wf>/<case>/<name>`, with `ref` set to the awaited key, and take
`fire_at` from `timers` or from `read_at + timeout`. They do not read the awaited
key itself, so a late answer cannot re-run a body that already timed out. The
names are the approval's name, `confirm:<effect_id>`, `child:<wf>/<case>` (each
component escaped), `call:<fingerprint>` and `signal:<event name>`.

A timer or race name made inside a step or iteration is `<scope>/<name>` (§5.5),
so scopes never share a deadline. `await ctx.step(..., timeout=)` reads
`after:<wf>/<case>/<scope>/timeout` only once the step waits, and raises
`ChildTimeoutError` once it has fired.

## 7. Identities

**Test vectors:** [`docs/conformance/vectors.json`](conformance/vectors.json) gives
inputs and expected outputs for canonical JSON (§3.4), `H`, call and approval
fingerprints in and out of a scope, `ctx.each` chains, effect keys and IDs, key
building, invalid keys, and row-ID text.
An implementation in any language conforms when it reproduces every vector.

The SDK computes every identity below, and the runtime recomputes each from the
request in the response. A mismatch is a protocol error: the invocation is
rejected, nothing is recorded, and the runtime alerts.

### 7.1 Observations

```
request     = {"kind": "observe", "observable": <name>, "version": <str>, "args": <json>,
               "expire_after_ms": <int|null>}
fingerprint = H("call", {"workflow": wf, "case": case_id, "request": request})
              -- in a step or iteration:
fingerprint = H("call", {"workflow": wf, "case": case_id, "scope": scope, "request": request})
```

- Calls are scoped to a case, as in the Notion design, so cleanup can retire them
  with the case, and to the step or iteration that makes them (§5.5): two runs of
  one case making the same request in the same scope share one answer.
- A model is called from an observable body, so a model call is an observation: the observable's
  `version` names the model and prompt it asks, and the arguments carry the prompt.
- `expire_after_ms` is outside the fingerprint and stored on the call. It is shown
  here for completeness: it only determines `results.expires_at`.
- The runtime stores `{case: case_id, scope, ...request}` as `requests.request`
  (the Notion SQL reads `request ->> 'case'`), `scope` only when the call has one.

### 7.2 Approvals

```
material    = the `material` fields of `show` (default: all of `show`)
fingerprint = H("approval", {"workflow": wf, "case": case_id, "name": name,
                             "material": material})
              -- with "scope": scope as well in a step or iteration
```

`show` and `queue` are stored on the run and are not part of the identity. A
re-run that only rewords `show` keeps the same fingerprint, so an answer already
given still counts. A re-run that changes a material field gets a new fingerprint
and re-opens the request. A later call with the same name does not void
earlier answers.

The answer value at `result:<fp>` is
`{"result": {"outcome": "approved"|"rejected"|"edited", "note": str|null,
"approver": str, "edited": <json>|null}, "error": null}`.

### 7.3 Effects

```
key       = canonical([args[f] for f in action.key])        -- the business key, as text
key       = canonical([args[f] for f in action.key] + [compensates])   -- a compensating effect's key
effect_id = H("effect", {"action": action, "key": key, "args": identity, "issue": issue})
                                                       -- a maintained or compensating effect
identity  = args without the fields in action.detail  -- the effect carries them; they are no part of its ID
obligation = H("obligation", {"action": action, "key": key, "scope": scope})
                                                       -- a commit's obligation (obligation_id)
scope     = {"workflow": wf, "row": row_key}           -- once_per "row" (row_key: the case ID of a started case)
          | {"workflow": wf, "case": case_id}          -- once_per "case"
          | null                                       -- once_per "key"
effect_id = H("commit", {"obligation": obligation, "issue": issue})
                                                       -- a committed effect (commit_effect_id)
idempotency_key = effect_id
```

- `mode` is `"maintain"` (the default) or `"commit"`. A maintained effect
  (`ctx.maintain`) holds while the case declares it: once an accepted run stops
  declaring it, it is withdrawn before it is sent and undone after. A committed
  effect (`ctx.commit`) is sent once for its obligation, and is a fact
  once sent. Compensating effects are committed.
- `commit_after_ms` and `commit_at_ms` go with `mode: "maintain"` only, and
  exclude each other. The runtime commits the effect `commit_after_ms` after it
  confirmed, or at `commit_at_ms`, epoch milliseconds. Until then it is
  maintained.
- A maintained effect's ID is **not** scoped to a case. Two cases that emit
  equal arguments under one key emit the same effect (one refund, two
  emitters). Unequal arguments under one key are two versions, and the gate
  sees a conflict, unless one case maintains both in turn and the action has
  `update` (§4.1).
- A committed effect names its `obligation`, and its ID is the obligation's
  for its issue: it does not depend on `args`. The engine records it for the
  obligation when it commits it, at admission or at a conversion, and serves
  `obligation:<id>` as the list of `{"issue", "effect_id", "args",
  "effect_issue"}` recorded for it, oldest issue first (`args` as it was sent,
  `effect_issue` the issue its ID was computed with). A commit reads that key
  without waiting: when an effect is recorded for its issue, it declares that
  effect, with those args, `effect_issue` as its `issue`, and the args it asked
  for as `asked` when they differ. Nothing is sent for them, and the engine
  lists the declaration in its `notices` view. So a later run, a new stay of
  the row (§4.1) under `once_per="row"`, or another case of a `"key"`
  obligation, sends nothing again. The gate admits no commit while another
  effect recorded for its obligation is `admitted`, `attempting`,
  `confirmed`, or `unknown` and not its reissue an operator chose.
- **Conversion.** When a run commits args the case maintains under the same
  key, in this run or confirmed by an earlier one, the SDK keeps the maintained
  effect's ID and issue and declares it with `mode: "commit"` and the commit's
  `obligation`. The effect is committed without being sent again, and recorded
  for the obligation as its issue 0.
- `issue` is 0, unless the body re-issues a failed or compensated effect
  (`ctx.maintain(..., reissue=e)`, or `ctx.commit(..., reissue=e)` for a
  failed one), which declares issue `e.issue + 1` with `reissue_of` naming the
  effect of `e`, or an operator chose to reissue an `unknown` effect, which a
  declaration of it follows by declaring its next issue with `reissue_of`
  naming it. `reissue_of` names an earlier issue of the same action and key,
  possibly with other args; the runtime refuses it on issue 0. In the
  body, a maintained effect whose outcome at issue `i` is `compensated` by an
  automatic undo is declared at issue `i + 1`, so declaring it again does it
  again. One the case compensated with `ctx.undo()` keeps its issue, and
  awaiting it raises `EffectUndoneError`.
- `compensates`, when set, is the effect ID this effect undoes. It is the last
  element of the key, so it is part of the identity: each target gets its own
  undo, with its own key and ID, even when the undo's args are equal. When the
  compensating effect confirms, the runtime writes a
  `compensated` outbox row for the target in the same transaction. The target's
  key is then free, its outcome is `compensated` (carrying its original result),
  and its ID never runs again.
- `args` is validated against the action's `args_schema` and serialized as
  JSON before hashing, with every field equal to its declared default left
  out, at any depth. Adding a field with a default to an args model therefore
  keeps the ID of every effect that does not set it. The action's key fields are
  kept even at their default, since the key is read from them. The runtime
  hashes `args` as sent, so the omission is the SDK's.

### 7.4 Children

`{workflow, case_id, input}`. `input` is canonical JSON. Two parents that start the
same (workflow, case_id) must pass equal `input`. If they don't, the `cases` view
keeps one input deterministically. A parent whose input differs from the one in
`result:case:` raises `ChildInputMismatchError`, so a sealed child never hands its
result to a parent that asked about other input.

A step is not a child: it is a scope of its case (§5.5). Its label is `key=`'s
row-ID text, else `step_args_hash(args) = H("step", args)[:16]` over the JSON list
of its args, with fields at their default left out as for effect args. Its seal's
input is `{"args": [...]}` in the same form. An iteration's chain is

```
each_seed  = H("each_seed", [input, init])     -- the body's input and the loop's init, as JSON
chain(i)   = H("each", [chain(i - 1), item_i])  -- chain(-1) = each_seed
```

An iteration of `ctx.loop` has no item and no chain. Its seal's `seed` is the
loop's `each_seed`.

A child declared with `retain=` carries `retain_ms`. When every recorded
declaration of a child carries it, the child's case seal gets `expires_at`, the
seal's time plus the longest `retain_ms`. From then on its `result:case:` key is
absent, so a parent run that read it is rolled back and waits again, and the
next maintenance pass archives the child whatever names it. The next parent that
declares the child then runs it as a new case, asking its calls and approvals
afresh. Its effects keep their identity, so one already confirmed is not
repeated.

A child exists while some live case declares it. A pending or failed parent run
that stops declaring it holds it: the child keeps running but nothing of it is granted
(no admission, no approval in the queue, no seal) until the parent declares it
again or a done run of the parent withdraws it. A sealed parent owns its
unsealed children until they end.

## 8. Observables and actions

### 8.1 What the runtime does with effects

A worker never sees `ready_at`. The runtime sets it when it records the run:

- If the previous latest run of the same case emitted the same `effect_id`,
  the runtime keeps its `ready_at`, so the settle window runs from **continuous
  emission**, not from the latest re-run.
- Otherwise `ready_at = read_at + action.settle_ms`.

Admission, budgets, pauses and conflicts are runtime and SQL concerns and do not
appear in the protocol.

### 8.2 `Act` and `ActResult`

Sent once per attempt of an admitted effect, on a lease of a worker of the effect's
code version (§4.3). The runtime takes the lease first, then reserves and rechecks
the effect, and writes an `attempting` outbox row **before** each `Act`. A lease
whose connection closed in between releases the reservation: nothing was sent, and
the effect is offered again. The content of the message:

```json
{"action": "payments.refund", "effect_id": "c41d…", "idempotency_key": "c41d…",
 "args": {"order_id": "o-3", "amount_cents": 30000}, "attempt": 1, "workflow": "order_exception"}
```

`ActResult` carries exactly one outcome. The body's answer is `result` or `failure`:

```json
{"status": "ok", "result": {"provider_ref": "re_123"}}
{"status": "error", "class": "retryable", "error": {"type": "Timeout", "message": "..."}}
{"status": "error", "class": "permanent", "error": {"type": "CardDeclined", "message": "..."}}
{"status": "error", "class": "unknown", "error": {"type": "ConnectionReset", "message": "..."}}
```

The other two outcomes say the body did not run: `error`, an item error (§9), and
`throttled`, which asks the runtime to send the same attempt again after
`retry_after_ms`, and limits the action's acts in flight (§2.3).

On `ok` the runtime records `result` with the `confirmed` outbox row, and
`outcome:<effect_id>` carries it to the body that awaits the effect.

An update, an admitted effect that replaces a confirmed effect of the same
business key with other args, is sent to the action's `update` action, with the new effect's
declared `args`, its own `effect_id` as the idempotency key, and `replaces`: the
replaced effect's action, ID, and the `result` it confirmed with. Every attempt
of the update carries the same `replaces`. The worker builds the update
action's args from both (`update_args` in the Python SDK), and answers
`permanent` without running the body when it cannot, or when `action` is not the
update of `replaces.action`. The update's `result` becomes the effect's result,
which a later update or undo of it is built from.

```json
{"action": "slack.edit", "effect_id": "9a0e…", "idempotency_key": "9a0e…",
 "args": {"key": "incident/42", "text": "…"}, "attempt": 1, "workflow": "incident_impact",
 "replaces": {"action": "slack.post", "effect_id": "c41d…", "result": {"channel": "C1", "ts": "171.2"}}}
```

Action bodies classify their failures by raising `RetryableError`,
`PermanentError` or `OutcomeUnknownError`, or an exception type the action lists
in `permanent=` (answered `permanent`) or `retryable=` (answered `retryable`).
Any other exception is answered `unknown`, for every idempotency class: the body
may have written before it raised.

| Outcome | Idempotent | Not idempotent |
|---|---|---|
| `ok` | `confirmed` | same |
| `retryable` | retry with the same key until `max_attempts`, then `failed` | same |
| `permanent` | `failed` | `failed` |
| `unknown` | retry with the same key, within `ttl_ms` of the effect's first `attempting` row; after that, `unknown` | `unknown` (goes to an operator) |
| A lost answer: the connection closed with the act in flight, the item is overdue, or the worker answered `internal` or `deadline` | retry with the same key within `ttl_ms`, on another lease, not counted against `max_attempts`; after that, `unknown` | `unknown` |
| Not sent: the lease's connection closed before the act was handed to it, or `throttled` | the same attempt goes out again, with no new `attempting` row | same |

A runtime that restarts, or whose periodic sweep finds an effect stuck, treats
an `attempting` row with no outcome as `unknown` and applies the same table.
`attempt` and the `ttl_ms` window count every `attempting` row the effect has, so
a restart extends neither. Once any attempt may have run, the final state is
`unknown`, never `failed`.

- **Waiting for a worker.** While an idempotent effect that may have run waits for a
  worker of its version, its window keeps running: when it closes with no worker,
  the effect ends `unknown`. An effect that has not been sent waits with no limit.
- **A runtime that starts** resumes `attempting` effects in the background. It does
  not wait for them, so effects of other versions are admitted meanwhile. An
  `admitted` reservation a stopped runtime left is released, and the gate offers the
  effect again.
- **A late answer.** An `ok` that arrives after its attempt was given up as overdue
  confirms the effect, if it is still `attempting`.
- **A result too large to send.** The body ran, so the worker answers `ok` with a
  `null` result and a `warning`. For an oversized failure the worker keeps the
  failure class and drops diagnostic details. If even the compact answer exceeds
  the limit, the connection closes and the runtime handles a lost answer.

### 8.3 `Observe` and `ObserveResult`

The content of an `Observe`:

```json
{"observable": "carrier.track", "version": "2", "args": ["TRK-1"],
 "fingerprint": "77ab…", "attempt": 1, "workflow": "order_exception"}
```

and the body's answer in `ObserveResult` is `{"status": "ok", "result": <json>}` or
`{"status": "error", "class": "retryable"|"permanent", "error": {...}}`. An
observation goes to a worker of the version of the run that asked for it (§4.3).
The runtime retries `retryable` errors and lost answers up to
`retry.max_attempts`, then records the error in `results.error`. The body sees a
`ObservableError` raised from `await ctx.observe(...)`. An error result expires after the
runtime's `error_retry` (default 5 minutes): while a run still awaits it, the call
is made again, and a new answer re-runs the body. A `version` that doesn't match the
worker's declaration is the item error `not_found`. A lost answer (the connection
closed, the item is overdue, or the worker answered `internal` or `deadline`)
counts as a failed attempt. Waiting for a worker does not: an observation with no
worker of its version connected spends no attempts. `throttled` asks for the same
attempt again after `retry_after_ms`, and limits the observable's observations in
flight (§2.3).

## 9. Failures

An item that did not run to its body's answer is answered with an **item error** in
its result message: `bad_request`, `not_found`, `code_version` or `too_large` (the
worker refuses the item, and the body did not run), or `internal` or `deadline` (the
worker failed the item, and the runtime has no answer from the body).

| What happens | Runtime does |
|---|---|
| User code raises in a body | Records `failed` with its reads. The case re-runs when one of them changes. |
| No worker of the code version is connected, or none has a free credit | Nothing is read, reserved or sent. The work waits, and is taken up when credit frees. |
| The connection closes with an invocation in flight, the invocation is overdue, or it is answered `internal` or `deadline` | Records nothing and invokes the case again, as a suspect when its connection closed without draining (§2.4). |
| An item refused `bad_request`, `not_found` or `code_version` | Records nothing, logs an error, and parks that work until the runtime restarts. |
| An item lost three times in a row with its connection | Poison (§2.4): a poisoned invocation is parked, and a poisoned observation is recorded as an error. |
| Malformed answer, or an identity mismatch (§7) | Records nothing, alerts, and backs off that case. |
| Fetch limit reached, or the read transaction held too long | Cancels the invocation and sends it again at a new `read_at` (§5.3). |
| A message larger than the receiver accepts | An invocation whose needed keys do not fit is refused `too_large` and parked. An observation whose request or answer does not fit is recorded as a permanent error. An act whose request does not fit is never sent and fails as `permanent`; one whose result does not fit is confirmed with a `null` result (§8.2). |
| The runtime restarts | Workers connect again. Invocations and observations are sent again, and effects left `attempting` follow §8.2. |

## 10. Worked trace: the broken blender

One body classifies the ticket, decides a remedy, may ask a person, may refund,
and mails a reply. Fingerprints are shortened. `t0` is the moment the ticket
appears.

1. **Ticket arrives.** `due` shows `case-3`/`run` with reason `new case`. The
   runtime warms the snapshot with the case-row keys (§6.2) at `read_at = t0`.
2. **The body runs** and reads `row:support.orders/o-3/total_cents`, which is not in
   the snapshot. The worker sends `Fetch` for the order's keys, and the runtime answers
   with their values at `t0`.
3. **The body runs again** with those keys added. It reaches
   `ctx.observe(classify, classify_prompt(ticket))`, and `result:7c1e` is unknown, so the
   worker fetches it. `Values` lists it as `absent`, and the third attempt answers
   `pending`, with `calls = [{7c1e, observable, …}]` and a read of `result:7c1e`. The
   runtime records run v1.
4. **The call is answered inline.** Run v1 waits on nothing but `7c1e`, a call it
   asked for the first time, so the invoker sends the `Observe` itself and inserts
   the answer into `results`. `result:7c1e` now has a value, so run v1 is rolled back,
   and the invoker runs the case again at once with reason `read result:7c1e`. Had the
   invocation stopped first, `open_calls` would have listed `7c1e`, and the runtime's
   call loop would have answered it the same way.
5. **The body re-runs from the top.** The classify call is a ledger hit. It reads
   payments and policy (two fetches) and calls the `decide` observable for a remedy,
   whose result is absent: `pending` with the decide call.
6. **The remedy lands**: a $300 refund, over the $200 limit. The body reaches
   `ctx.approval("refund", timeout=4h)`. Response: `pending`, with
   `approvals = [{fp: 9a8b, …}]` and a `race:…/refund` read with
   `fire_at = t + 4h`. The approval appears in the `approvals` view.
7. **Chargeback.** `payment_state.open_chargeback` turns true, so the case is due
   with reason `read row:payments.payment_state/o-3/open_chargeback`. The request
   carries the earlier deadline in `timers`. `guard` turns the remedy into
   `reply_only`, the body no longer reaches `ctx.approval`, and the request leaves
   the queue. Its decide call was a ledger hit. The body calls the observable that writes
   the email text: `pending` with that call.
8. **The text lands.** The body calls
   `ctx.commit(send_email, {case_id: "case-3", purpose: "resolution", …})` and
   `await`s it. Response: `pending` with
   `effects = [{effect_id: e51, action: "email.send", key: "[\"case-3\",\"resolution\"]", mode: "commit", …}]`,
   where `e51` is `commit_effect_id` of the commit's obligation (the action,
   key, workflow and row) at issue 0, reads of `obligation:<id>` (absent) and
   `outcome:e51`. The runtime sets `ready_at = read_at + 2 s`.
9. **The gate.** After the settle window, `e51` is in `eligible`. The runtime
   leases an act credit, admits it and writes `attempting`, then the `Act` is answered
   `ok` and it writes
   `confirmed` with the body's result. `outcome:e51 = {"state": "confirmed", "result": {"message_id": "msg-77"}, "error": null}`
   rolls the run back, and the body re-runs.
10. **The body returns** `ctx.end(remedy)`. Response: `done`, `finished: true`,
    with the remedy as `output`. The runtime rechecks the run and seals the
    case, which has then ended.

Fixtures for this trace live in `tests/protocol/blender/`, built by
`tests/protocol/fixtures.py`. Each shows the content of one item as JSON under
`request` and `response`, and the protobuf messages that carry it, in hex, under
`wire`. An invocation that fetched lists each `Fetch` and the `Values` that answered
it under `fetches`, and their messages under `wire.fetches`. Fixtures 9 to 13 add an
observation, an `unknown` act
outcome, a refund effect, an invocation refused for its code version and a permanent
observation failure.
The message definitions are `proto/mz_workflows/runtime/v2/runtime.proto`, and the
generated Python code is `src/mz_workflows/protocol/v2/` (`scripts/gen_proto.sh`).
The models of the JSON content are `src/mz_workflows/protocol/`, and their JSON
Schema is `docs/protocol.schema.json` (`uv run python -m mz_workflows.protocol`).

## SQL changes this protocol implies

These go into `docs/sql-deltas.md`.

| # | Change | Reason |
|---|---|---|
| S2 | `row:case/<wf>\|<case>/input` becomes `input:<wf>/<case>` | Uniform key grammar |
| S3 | `row:event_log/…/events` becomes `event_count:<wf>/<case>/<name>` and `event_page:<wf>/<case>/<name>/<p>` | Uniform key grammar, and a new event changes two keys of bounded size |
| S4 | `valid_responses` loses the "later call with the same name" rule. Approval identity carries the material fields instead. | §7.2 |
| S5 | Every generated ID component goes through the escaping expression | §6.1 |
| S6 | Timer, deadline and race keys are `<wf>/<case>/<name>`, one per case | §6.3 |
| S7 | The runtime computes `intents.ready_at` with carry-forward. The SQL doesn't change, but `versions.min(ready_at)` now measures continuous emission. | §8.1 |
| S8 | A child result comes from the case seal, the output of the run that returned `ctx.end` | §5.2 |

## Open questions

- **Q1. Snapshot vs. long-held read transaction.** Resolved in Phase 1
  (`docs/sql-deltas.md` F3–F5). A held read transaction pins `read_at` and blocks
  neither writes nor `SUBSCRIBE`. `AS OF` is not a fallback without
  `RETAIN HISTORY`. All reads must stay in the engine schema's time domain.
- **Q2. Typed reads.** Should the manifest carry column types (introspected at
  deploy) so the SDK can decode values without the user declaring pydantic row
  types?
- **Q4. Conflicting child inputs.** Pick one deterministically and alert (the
  current proposal), or fail the later parent?
