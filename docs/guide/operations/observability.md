# Observability

This page shows how to see what the engine is doing: the operator views you can query with any SQL client, the traces the runtime emits, the logs, and what to alert on. It is for operators and for whoever builds dashboards.

## The engine's reasoning is queryable

Every decision the engine makes is a SQL view, exact as of one moment. What is due and why, what waits at the gate and why, what conflicts, what is an orphan, which undos are stuck, what each case returned: each is a `SELECT`. Nothing is sampled or aggregated away, and nothing lives only in the runtime's memory.

Connect with `psql`, a BI tool or `Client`, and set the search path or qualify names with the engine schema:

```sql
SET search_path = agents;
```

A query against a view is computed from the same data the runtime sees. A query that reads the whole of a large view builds a temporary computation in Materialize, so for dashboards that poll, prefer the narrow queries below, or `SUBSCRIBE` to a view to receive its changes as they happen.

## The operator views

### Cases

**`case_results`**: each case's result.

```sql
SELECT workflow, case_id, status, output, error FROM case_results WHERE workflow = 'order_exception';
```

`status` is `done`, with the body's `output`, or `failed`, with the `error` of the latest run. A `failed` case is not final: it runs again when something it read changes.

**`due`**: cases that must run now, with the first changed key as `reason`. Rows here should come and go quickly. A row that stays means the runtime is not running that case.

```sql
SELECT workflow, case_id, reason FROM due;
```

**`approvals`**: requests waiting for a reviewer, with `queue`, `name`, what to `show`, and the `fingerprint` to answer with `Client.respond`.

**`open_calls`**: tool calls a live run waits for that have no answer yet, a model behind a tool included. A call that stays here is failing in its tool.

For one case, `mz-agents why <workflow> <case>` reads all of these at once and explains the result (see [the CLI](cli.md#mz-agents-why)).

### Effects

**`effect_state`**: one row per effect with its state.

| State | Meaning |
|---|---|
| `idle` | Declared, not sent, or refused cleanly with attempts left. |
| `attempting` | A request is being sent or may have been sent. |
| `confirmed` | The target confirmed the write. |
| `failed` | The target refused, and no request wrote. Final. |
| `unknown` | Nobody can tell whether it wrote. Final, and needs an operator. |
| `compensated` | Its undo confirmed. |

```sql
SELECT action, state, count(*) FROM effect_state GROUP BY action, state ORDER BY action, state;
```

**`held`**: every wanted business key that no effect holds yet, with the first reason it waits (`settling`, `paused`, `conflict`, `over budget`, and so on). The reasons are listed in [the runbook](runbooks.md#effects-waiting-at-the-gate).

**`conflicts`**: business keys with competing versions and no operator choice. Each needs a person.

**`stuck_effects`**: effects `attempting` for longer than expected, which the sweep will pick up, and every `unknown` effect with its `decision` and `decided_by`, or nulls before a decision. Its columns are `effect_id`, `workflow`, `case_id`, `action`, `key`, `args`, `issue`, `state`, `error`, `at`, `decision` and `decided_by`. `Client.unknown_effects()` reads its `unknown` rows, one [`UnknownEffect`](../reference/client.md#unknowneffect) each.

**`orphans`**: committed effects that no case owns anymore. Each one with an undo is being undone. One without an undo goes to its workflow's revisit handler. Orphans are normal after a cancel or a change of mind, and should drain.

**`stuck_compensations`**: orphans whose undo ended `failed` or `unknown`. Each needs a person.

**`undo_waits`**: undos that wait for the cases that asked for them to be decided.

### Tables worth reading directly

- `runs` for the history of a case: `SELECT version, status, reason, code_version, error FROM runs WHERE workflow = 'order_exception' AND case_id = 'case-9' ORDER BY version`.
- `outbox` for the transitions of one effect, oldest first.
- `decisions` for the audit of operator decisions.
- `logs` for what bodies wrote with `ctx.log`, by `workflow` and `case_id`.

## Tracing

Install the `otel` extra, which brings `opentelemetry-api`, and configure an OpenTelemetry tracer provider and exporter in the process that runs the runtime:

```
pip install 'mz-agents[otel]' opentelemetry-sdk opentelemetry-exporter-otlp
```

```python
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
trace.set_tracer_provider(provider)

asyncio.run(Runtime(config).run())
```

The runtime then emits one span for each of these units of work:

| Span | Around |
|---|---|
| `invoke` | One invocation of a due case, through the runs it records. |
| `attempt` | One attempt step of the gate for an effect, with whether it wrote `attempting` or `unknown`. |
| `act` | One `POST /act` call, with its attempt number and outcome. |
| `accept` | One acceptance by the Settler, with its scope. |

Attributes are prefixed `mz_agents.`, for example `mz_agents.workflow`, `mz_agents.case_id`, `mz_agents.effect_id`. Without a configured provider, spans cost nothing and go nowhere.

Spans are not linked to the endpoint's own traces, because the endpoint protocol carries no trace context. Correlate by `case_id` and `effect_id` instead.

## Logs

The runtime logs with Python's `logging` under `mz_agents.runtime`, at the level `--log-level` sets. It logs start, each handler failure with its backoff, sweep and maintenance failures, and rollout changes at start. Ship them like any service log. A handler failure is retried, so a single error line is not an incident. The same error repeating for one case or effect is.

## What to alert on

Thresholds depend on your settle windows, your approvals and your tolerance, so this list names the signals, not the numbers.

**Page someone:**

- **The runtime is down.** While it is down, nothing runs, nothing is sent, nothing is accepted. Monitor the process, and `/healthz` of every endpoint.
- **New `unknown` effects without a decision.** `SELECT count(*) FROM agents.stuck_effects WHERE state = 'unknown' AND decision IS NULL`. Each one has a case waiting for a person. A burst for one action usually means [a bad action deploy](runbooks.md#a-bad-action-deploy-made-many-effects-unknown).
- **Stuck compensations.** `SELECT count(*) FROM agents.stuck_compensations`. A reversal did not happen.

**Ticket or dashboard:**

- **Conflicts.** `SELECT count(*) FROM agents.conflicts`. Cases wait until someone chooses.
- **Effects `attempting` past their expected time.** `SELECT count(*) FROM agents.stuck_effects WHERE state = 'attempting'`. They are re-sent or marked `unknown` by the sweep. A steady count means the target or the endpoint is slow.
- **Cases that stay in `due`.** A case in `due` that is still there on the next check is not being run. Check the runtime and the endpoint of its code version.
- **Calls that stay in `open_calls`.** A tool, or the model behind it, is failing.
- **Keys `held` for longer than their settle window**, by reason. `paused` is deliberate. `over budget` and `held by hold_while` are your policies working, but a long tail is worth a look. `held by a re-deciding owner` that stays points to a case stuck in a wait.
- **Approvals waiting too long.** `approvals` grouped by `queue`.
- **Failed cases.** `SELECT count(*) FROM agents.case_results WHERE status = 'failed'`, by workflow. Each re-runs when its data changes, but a rising count is a code or data problem.
- **Orphans that do not drain.** `orphans` rows older than the undo action's settle window.
- **Source lag.** Every recheck waits for every source a view reads, so one stalled source stalls the engine. Alert on Materialize's freshness of your CDC sources.

**Capacity:** watch the engine cluster's memory in Materialize. It grows with unfinished cases and the keys they read.
