# Requirements and setup

This page lists what a deployment needs and how to prepare it: Materialize, the source data your workflows read, clusters, connection settings, runtime configuration, and the connection between workers and the runtime. It is for the person who stands up an environment. For a laptop setup, [getting started](../getting-started.md) is shorter.

## What you need

- **Materialize** v26.47.0 or later, self-managed, cloud or the emulator. `mz-workflows dev` and the examples use `materialize/materialized:v26.47.0`.
- **Python 3.13** and the `mz-workflows` package on the hosts that run the runtime, the workers and the CLI.
- **Network access** from the runtime to Materialize (the SQL port, 6875 by default), from every worker to the port the runtime listens on, and from workers to the external systems their actions and observables call. Workers dial the runtime, so they need no inbound port and no address the runtime can reach. See [connecting workers](#connecting-workers-to-the-runtime).
- **Replication access** to each source system your workflows read, granted by the team that owns it.
- **Model credentials** on the workers if your workflows call models from observables, for example `ANTHROPIC_API_KEY` for the Anthropic Python SDK.

### Materialize features the engine uses

You do not configure these, but your Materialize must support them:

- `WITH MUTUALLY RECURSIVE` views, for the views that decide which cases exist.
- `SUBSCRIBE ... WITH (PROGRESS)`, for the runtime's loops.
- `mz_now()` in temporal filters, for timers, settle windows, budgets and expiring answers.
- Strict serializable isolation, described next.

## Strict serializable isolation

Every decision the engine makes rests on one property: a read issued after a write sees that write and everything committed before it. Materialize calls this isolation level *strict serializable*.

Neither the runtime nor `Client` sets the isolation level today: they rely on Materialize's default. See [Not yet in the engine](architecture.md#not-yet-in-the-engine). If you write to engine tables from another SQL client, set it yourself:

```sql
SET transaction_isolation = 'strict serializable';
```

Under strict serializable, a read of a view waits until every source the view depends on has caught up to the read's time. One stalled source therefore delays every recheck that reads it. Watch source lag (see [observability](observability.md#what-to-alert-on)).

## Source data and CDC

Workflows read relations by name. In the support example:

```python
tickets = view("support.open_tickets", key="case_id", row=Ticket)
orders = view("support.orders", key="order_id", row=Order)
payments = view("payments.payment_state", key="order_id", row=Payment)
wf = Workflow("order_exception", cases=tickets, grace=timedelta(0))
```

Each name is a relation in Materialize: a table, a view, or a source table that replicates a table of another system's database. `key` is the column that identifies a row. A workflow with `cases=` gets one case per stay of a row in that relation. The case starts when the row enters and ends when it leaves, after the workflow's `grace`, unless the body ends it first with `ctx.end`. The case ID is the row's key for its first stay, and `KEY~n` when the row comes back later.

In production, these relations usually come from your operational databases by CDC: a PostgreSQL, MySQL or SQL Server source in Materialize, or a Kafka topic with change events. Materialize keeps them current as the source changes, and a change to a row a run read makes that case run again. No poller, trigger or consumer is needed. Follow Materialize's documentation for creating the source, then:

1. **Create every relation the manifests name before you deploy the engine.** The engine's generated views read them, so a deploy fails if one is missing. Run `mz-workflows sql --part views TARGET` to see which relations it reads.
2. **Shape them with views if you need to.** A relation can be a view over source tables, for example `support.open_tickets` as the tickets whose status is open. The view's key column must be unique.
3. **Keep the key stable.** A row whose key changes is a different row. When a row of a case relation disappears, a case that ended with `ctx.end` keeps its result and what it committed. A live case ends: its unsent effects are withdrawn and the effects it maintains and did not commit become [orphans](../concepts/undo.md), which are undone. Committed effects stay. Choose a relation whose rows leave exactly when the reason for the work goes away. See [choosing maintain or commit](../programming/maintain-or-commit.md).

Ask the team that owns each source for replication access early. It is often the longest step.

## Clusters

Materialize runs views and indexes on *clusters*, which are pools of compute. A practical layout:

- **A source cluster** that ingests your CDC sources.
- **An engine cluster** that maintains the engine's views and indexes, and serves the runtime's and clients' reads.

The engine's indexes are created on the cluster of the connection that deploys it, and the runtime's reads must run on the same cluster to use them. The simplest way is to make that cluster the default of the role the engine uses:

```sql
CREATE CLUSTER agents (SIZE = '...');
ALTER ROLE agents_runtime SET cluster = agents;
```

You can also pick the cluster in the connection URL:

```
postgresql://agents_runtime@mz.example.com:6875/materialize?options=--cluster%3Dagents
```

The engine's views are maintained all the time, whether or not cases are active, so the engine cluster runs continuously. Its memory grows with the number of live cases and the keys they read, not with the size of your source relations. Size the cluster by watching it, not by a formula.

## Configuration

### Environment variables

| Variable | Used by | Meaning |
|---|---|---|
| `MZ_URL` | every CLI command that connects | Materialize connection URL, the default for `--url`. |
| `MZ_WORKFLOWS_TOKEN` | `run`, `serve`, `dev` | The bearer token shared by the runtime and its workers. Set the same value on both. See [connecting workers](#connecting-workers-to-the-runtime). |
| `MZ_WORKFLOWS_BUILD` | `serve`, `deploy`, `manifest`, `dev`, `rollout`, wherever your code is imported | What identifies this build of your code in its manifest, for example a git SHA or an image digest. Unset, the build is a digest of the package's source files. See [what a deploy records](deploying.md#installing-the-engine). |
| `ANTHROPIC_API_KEY` | `serve`, `dev`, for observables that call Claude | Credentials the Anthropic Python SDK reads. Your observable bodies decide which variables they need. |

### Runtime settings

`mz-workflows run` exposes the common settings as flags (see [the CLI](cli.md#mz-workflows-run)). For the rest, start the runtime from Python with a `RuntimeConfig`:

```python
import asyncio
from datetime import timedelta

import os
import ssl
from mz_workflows.runtime.runtime import Runtime, RuntimeConfig

tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.load_cert_chain("runtime.crt", "runtime.key")

config = RuntimeConfig(
    url="postgresql://agents_runtime@mz.example.com:6875/materialize",
    listen=("0.0.0.0", 8766),
    token=os.environ["MZ_WORKFLOWS_TOKEN"],
    tls=tls,
    retention=timedelta(days=30),
)
asyncio.run(Runtime(config).run())
```

| Field | Default | Meaning |
|---|---|---|
| `url` | required | Materialize connection URL. |
| `listen` | `None` | The `(host, port)` workers connect to. Port 0 picks a free one. `None` accepts no network connection. `mz-workflows run` passes `--listen`, `127.0.0.1:8766` by default. |
| `token` | `None` | The bearer token a worker must present. Required unless the host is loopback. `mz-workflows run` reads it from `MZ_WORKFLOWS_TOKEN`. |
| `tls` | `None` | An `ssl.SSLContext` to serve `wss://` with. `mz-workflows run` builds it from `--tls-cert` and `--tls-key`. |
| `schema` | `agents` | The engine schema. |
| `invoke_concurrency` | 16 | Cases invoked at once, and the most invocations in flight across all workers. Each holds a database connection for its read transaction, so the connection pool has this many plus 16. Each code version with cases waiting is kept at least one. |
| `invoke_headroom` | 2 | Invocations kept in flight on each worker beyond what its bodies' waits call for. On each worker the runtime keeps about `wait / CPU` of the recent invocations plus this, so a CPU-bound workflow runs 2 at a time per worker and one that waits on fetches more. Raise it for throughput at the cost of latency. |
| `call_concurrency` | 128 | Observations in flight at once, and the most on one worker. A call holds no connection while its observable runs. |
| `effect_concurrency` | 32 | Effects admitted or sent at once, the most on one worker, and effects recovered at once at start and by the sweep. An effect holds no connection while its action runs. |
| `seal_concurrency` | 16 | Seals in flight at once. |
| `max_fetches`, `max_hold`, `max_keys` | 8, 5.0 s, 10,000 | Bounds on one invocation's read transaction: fetches answered, time held open, and distinct keys fetched. An invocation that runs out of fetches or time is cancelled and sent again at a fresh `read_at` with what it learned. |
| `eager_calls`, `eager_time` | 4, 30 s | How many first-time observations one invocation answers inline, and for how long. `eager_calls=0` leaves every call to the Caller loop. |
| `error_retry` | 5 minutes | How long an observable error stands before the call opens again. |
| `sweep` | 60 s | How often the sweep looks for `attempting` effects this process is not sending. |
| `maintenance_every` | 5 minutes | How often maintenance runs. `None` turns it off. |
| `retention` | 7 days | How long an ended case stays in the hot tables before it may be archived. Keep it longer than every budget window and every wait a reader of a case's result may have. |
| `item_timeout`, `item_deadline` | 60 s, 48 s | How long the runtime waits for a worker's answer to one item before it counts the answer as lost, and how long it tells the worker it may work on the item. |
| `max_message_bytes` | 16 MiB | The largest message the runtime sends or accepts. |

### Endpoint and worker settings

An endpoint is an `Endpoint` object in your code:

```python
ENDPOINT = Endpoint(
    [wf, fraud_review],
    actions=[refund, reship, send_email],
    observables=[track],
    views=[tickets, orders, payments, policy, signals],
    code_version="refunds-3",
)
```

`code_version` names this version of the code. Change it whenever the workflow code changes in a way that should re-run cases. A *worker* is a process that serves the endpoint to the runtime, started with `mz-workflows serve module:ENDPOINT --runtime URL`.

`mz-workflows serve` starts one worker per core by default (see [scaling](deploying.md#scaling)). A worker declares how many items of each kind it takes at once, and the runtime never sends it more. `mz-workflows serve` uses the defaults. To change them, start a worker from Python; `serve` runs one worker in the calling process, and you run one such process per core:

```python
from mz_workflows import Capacity, serve

serve(ENDPOINT, runtime="wss://runtime.example.com:8766", capacity=Capacity(invoke=64, observe=48, act=16))
```

`serve` also sets the process's thread switch interval, 0.25 ms unless you pass `switch_interval` (None keeps Python's own). It applies to every thread in the process.

| `Capacity` field | Default | Meaning |
|---|---|---|
| `invoke` | 64 | Invocations the worker takes at once. It runs their bodies one after another. |
| `observe` | 48 | Observations in flight at once. |
| `act` | 16 | Actions in flight at once. |

The runtime uses the lesser of a worker's capacity and its own `invoke_concurrency`, `call_concurrency` and `effect_concurrency`, per kind. The defaults of `observe` and `act` fit the 64 threads that sync observable and action bodies share.

The runtime waits 60 s for the answer to one item (`RuntimeConfig.item_timeout`). An answer that has not come by then counts as lost. For an action that means the effect may have run: an idempotent one is sent again while its idempotency window is open, so choose a window longer than the item timeout.

## Connecting workers to the runtime

The runtime listens on a WebSocket, and every worker dials it and keeps one connection open. All invocations, observations and actions of that worker travel on the connection. Nothing connects to a worker.

```
runtime host:  mz-workflows run --listen 0.0.0.0:8766 --tls-cert runtime.crt --tls-key runtime.key
worker hosts:  mz-workflows serve app:ENDPOINT --runtime wss://runtime.example.com:8766
```

### The token

The runtime and its workers share one bearer token. Set `MZ_WORKFLOWS_TOKEN` to the same value in the environment of the runtime and of every worker, or pass `--token` to `serve`. The runtime checks it before it accepts a connection and answers `401` without it.

A worker that holds the token is sent every snapshot and every action's arguments of the code version it serves, and the runtime records its answers as the results of bodies, observables and actions. Whoever holds the token can therefore read the data your workflows read and decide what they do. Treat it like a database credential: keep it in your secret store, give it only to worker processes, and replace it on the runtime and the workers together when it leaks.

### TLS

The connection carries the token, snapshots and action arguments, so it is encrypted wherever it leaves the machine:

- A runtime with no token listens on loopback only. `--listen` with a host that is not loopback and no `MZ_WORKFLOWS_TOKEN` is refused at start.
- A worker dials `ws://` only to a loopback host (`localhost`, `127.0.0.1`, `::1`). Every other runtime URL must be `wss://`.
- `--tls-cert FILE --tls-key FILE` on `mz-workflows run` serve `wss://` with that certificate chain and key. You can also listen on loopback or a private interface and put a TLS-terminating proxy that passes WebSockets in front. Workers then dial the proxy's `wss://` URL.
- `--insecure` on `serve` allows `ws://` to any host and skips verification of a `wss://` certificate. Use it only on a network you trust end to end.

On one machine, the defaults need none of this: `mz-workflows run` listens on `127.0.0.1:8766`, and `mz-workflows serve app:ENDPOINT --runtime ws://127.0.0.1:8766` connects to it.

## One runtime at a time

Run exactly one runtime against an engine schema. A restarted runtime must start only after the one before it has stopped. This is an assumption the engine's guarantees rest on, not a convention: two runtimes could each send the same effect, or seal runs out of order.

The engine has no lease, lock or fencing token to enforce it. Your supervisor must:

- Run one replica of the runtime per engine schema.
- Stop the old process and confirm it is gone before starting a new one, for example a Kubernetes `Deployment` with `replicas: 1` and `strategy: Recreate`, or a systemd unit.
- Never start a second runtime for "faster recovery".

Workers have no such limit. Run as many workers of a code version as you like: they all connect to the one runtime, which shares the work among them.

### What a restart does

A restart runs the loops, and nothing else. There is no failover, no standby and no separate recovery procedure. While the runtime is down, nothing is run, sent or sealed. Timers keep firing and settle windows keep elapsing in Materialize, so a restarted runtime meets the work that queued behind it. [Restarts and recovery](recovery.md) walks through what happens to work that was in flight.

## Checklist

1. Materialize v26.47.0 or later, with an engine cluster and a source cluster.
2. A role for the engine whose default cluster is the engine cluster.
3. Every relation the manifests read exists and is current.
4. `MZ_URL` set on the runtime host, and `MZ_WORKFLOWS_TOKEN` set on the runtime and worker hosts.
5. The engine deployed from the manifests of your endpoints.
6. One runtime, supervised so that at most one runs, listening where the workers can reach it over `wss://`.
7. Workers running under a supervisor that restarts them.
8. Alerts from [observability](observability.md#what-to-alert-on).
