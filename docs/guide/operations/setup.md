# Requirements and setup

This page lists what a deployment needs and how to prepare it: Materialize, the source data your workflows read, clusters, connection settings and runtime configuration. It is for the person who stands up an environment. For a laptop setup, [getting started](../getting-started.md) is shorter.

## What you need

- **Materialize** v26.47.0 or later, self-managed, cloud or the emulator. `mz-workflows dev` and the examples use `materialize/materialized:v26.47.0`.
- **Python 3.13** and the `mz-workflows` package on the hosts that run the runtime, the endpoints and the CLI.
- **Network access** from the runtime to Materialize (the SQL port, 6875 by default), from the runtime to every endpoint, and from endpoints to the external systems their actions and observables call.
- **Replication access** to each source system your workflows read, granted by the team that owns it.
- **Model credentials** on the endpoints if your workflows call models from observables, for example `ANTHROPIC_API_KEY` for the Anthropic Python SDK.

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

1. **Create every relation the manifests name before you deploy the engine.** The engine's generated views read them, so a deploy fails if one is missing. Run `mz-workflows sql --part views MANIFEST` to see which relations it reads.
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
| `MZ_WORKFLOWS_SECRET` | `serve`, `run`, `dev`, `rollout`, manifest fetches | Shared bearer secret between the runtime and endpoints. Set the same value on both. |
| `ANTHROPIC_API_KEY` | `serve`, `dev`, for observables that call Claude | Credentials the Anthropic Python SDK reads. Your observable bodies decide which variables they need. |

### Runtime settings

`mz-workflows run` exposes the common settings as flags (see [the CLI](cli.md#mz-workflows-run)). For the rest, start the runtime from Python with a `RuntimeConfig`:

```python
import asyncio
from datetime import timedelta

from mz_workflows.runtime.endpoints import EndpointClient
from mz_workflows.runtime.runtime import Runtime, RuntimeConfig

config = RuntimeConfig(
    url="postgresql://agents_runtime@mz.example.com:6875/materialize",
    endpoints=[EndpointClient("http://refunds-v3:8765", secret="...")],
    retention=timedelta(days=30),
)
asyncio.run(Runtime(config).run())
```

| Field | Default | Meaning |
|---|---|---|
| `url` | required | Materialize connection URL. |
| `endpoints` | required | One `EndpointClient` per endpoint. The runtime loads each manifest at start. See [batching](#batching). |
| `schema` | `agents` | The engine schema. |
| `deploy` | `False` | Deploy the engine from the endpoints' manifests before starting the loops. |
| `invoke_concurrency` | 16 | Cases invoked at once. Each holds a database connection for its read transaction, so the connection pool has this many plus 16. |
| `call_concurrency` | 128 | Observations in flight at once. A call holds no connection while its observable runs. |
| `effect_concurrency` | 32 | Effects admitted or sent at once, and effects recovered at once at start and by the sweep. An effect holds no connection while its action runs. |
| `seal_concurrency` | 16 | Seals in flight at once. |
| `max_rounds`, `max_hold`, `max_keys` | 8, 5.0 s, 10,000 | Bounds on one invocation's read transaction: rounds of `needs`, time held open, and distinct keys learned. An invocation that runs out of rounds or time starts again at a fresh `read_at` with what it learned. |
| `eager_calls`, `eager_time` | 4, 30 s | How many first-time observations one invocation answers inline, and for how long. `eager_calls=0` leaves every call to the Caller loop. |
| `error_retry` | 5 minutes | How long an observable error stands before the call opens again. |
| `sweep` | 60 s | How often the sweep looks for `attempting` effects this process is not sending. |
| `maintenance_every` | 5 minutes | How often maintenance runs. `None` turns it off. |
| `retention` | 7 days | How long an ended case stays in the hot tables before it may be archived. Keep it longer than every budget window and every wait a reader of a case's result may have. |

### Batching

The runtime sends invocations and observations to an endpoint in batches. Whenever fewer than `max_in_flight` batches of a route are in flight, it sends whatever is waiting, oldest first, without waiting for a batch to fill. Under light load each request goes out alone; under load, requests that queue behind the ones in flight share the next batch. `EndpointClient` takes the knobs:

| Argument | Default | Meaning |
|---|---|---|
| `timeout` | 60 s | The HTTP timeout of one request or batch. |
| `invoke_batch` | 16 | Invocations per batch. The endpoint runs them one after another. |
| `observe_batch` | 64 | Observations per batch. The endpoint runs them concurrently. |
| `max_in_flight` | 4 | Batches of one route in flight at once. |
| `deadline_ratio` | 0.8 | The share of `timeout` the endpoint may spend on a batch. Items it has not answered by then come back as `deadline` and are retried. |

`invoke_batch=1, observe_batch=1` sends every request alone.

### Endpoint settings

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

`code_version` names this build. Change it whenever the workflow code changes in a way that should re-run cases. Serve it with `mz-workflows serve module:ENDPOINT`. Requests time out on the runtime side after 60 s. That timeout matters for actions with an idempotency window: the engine stops re-sending an uncertain effect one request timeout before the window ends.

## One runtime at a time

Run exactly one runtime against an engine schema. A restarted runtime must start only after the one before it has stopped. This is an assumption the engine's guarantees rest on, not a convention: two runtimes could each send the same effect, or seal runs out of order.

The engine has no lease, lock or fencing token to enforce it. Your supervisor must:

- Run one replica of the runtime per engine schema.
- Stop the old process and confirm it is gone before starting a new one, for example a Kubernetes `Deployment` with `replicas: 1` and `strategy: Recreate`, or a systemd unit.
- Never start a second runtime for "faster recovery".

Endpoints have no such limit. Run as many replicas of an endpoint as you like behind a load balancer.

### What a restart does

A restart runs the loops, and nothing else. There is no failover, no standby and no separate recovery procedure. While the runtime is down, nothing is run, sent or sealed. Timers keep firing and settle windows keep elapsing in Materialize, so a restarted runtime meets the work that queued behind it. [Restarts and recovery](recovery.md) walks through what happens to work that was in flight.

## Checklist

1. Materialize v26.47.0 or later, with an engine cluster and a source cluster.
2. A role for the engine whose default cluster is the engine cluster.
3. Every relation the manifests read exists and is current.
4. `MZ_URL` and `MZ_WORKFLOWS_SECRET` set on the runtime and endpoint hosts.
5. Endpoints serving, with `/healthz` behind your health checks.
6. One runtime, supervised so that at most one runs.
7. Alerts from [observability](observability.md#what-to-alert-on).
