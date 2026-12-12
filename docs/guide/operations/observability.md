# Observability

This page shows how to see what the engine is doing: the operator views you can query with any SQL client, the traces the runtime emits, the logs, and what to alert on. It is for operators and for whoever builds dashboards.

## The engine's reasoning is queryable

Every decision the engine makes is a SQL view, exact as of one moment. What is due and why, what waits at the gate and why, what conflicts, what is maintained and what is committed, which undos are stuck, what each case returned: each is a `SELECT`. Nothing is sampled or aggregated away, and nothing lives only in the runtime's memory.

Connect with `psql`, a BI tool or `Client`, and set the search path or qualify names with the engine schema:

```sql
SET search_path = agents;
```

A query against a view is computed from the same data the runtime sees. A query that reads the whole of a large view builds a temporary computation in Materialize, so for dashboards that poll, prefer the narrow queries below, or `SUBSCRIBE` to a view to receive its changes as they happen.

## Maintained, lapsed and committed

Dashboards describe an effect that confirmed in one of three words:

| Word | Means | Where it shows |
|---|---|---|
| **maintained** | In force because a live case declares it with `ctx.maintain`. It can still be undone. | `effect_state` is `confirmed`, the effect is not in `committed`, and it is not in `orphans`. |
| **lapsed** | Undone because its reason went away: a run stopped declaring it, its row left, or its case was stopped. | `effect_state` is `compensated`. While its undo is on the way it is in `orphans`. An effect undone by `ctx.undo()`, or replaced through `update=`, is `compensated` too. |
| **committed** | Permanent. No run, departure or stop undoes it. Only an operator can reverse it. | `committed`. |

```sql
SELECT s.action,
       CASE WHEN m.effect_id IS NOT NULL THEN 'committed'
            WHEN s.state = 'compensated' THEN 'lapsed'
            ELSE 'maintained' END AS kind,
       count(*)
FROM effect_state s
LEFT JOIN committed m USING (effect_id)
WHERE s.compensates IS NULL AND s.state IN ('confirmed', 'compensated')
GROUP BY 1, 2 ORDER BY 1, 2;
```

## The operator views

### Cases

A case is one stay of a row of a cases view, or one case started from code. Its case ID is the row key for the first stay and `KEY~n` for the n-th return of the row after it left.

**`case_outputs`**: each case's current outcome, with `workflow`, `case_id`, `output` and `ended`. For a live case, `output` is what its newest done run that still holds returned. For a case that ended with `ctx.end`, it is the value it ended with, and `ended` is true. `Client.outcome` reads it.

```sql
SELECT case_id, output, ended FROM case_outputs WHERE workflow = 'order_exception';
```

**`case_results`**: how each case ended.

```sql
SELECT workflow, case_id, status, output, error FROM case_results WHERE workflow = 'order_exception';
```

`status` is `done`, with the `output` the case ended with (`ctx.end(value)`), or `failed`, with the `error` of the latest run. A `failed` case is not final: it runs again when something it read changes. A live case that has not ended has no row here. `Client.result` reads it.

**`stays`** (a table): the stay events of the rows of cases views, with `workflow`, `row_key`, `n` (the stay number, from 0), `event` and `at`. `event` is `arrive` when the row enters the view, `leave` when it leaves, and `back` when it returns within the workflow's `grace`. A stay whose row has been gone for longer than `grace` has ended, and its maintained effects are undone.

```sql
SELECT n, event, at FROM stays WHERE workflow = 'loyalty' AND row_key = 'cust-42' ORDER BY n, at;
```

**`latest_stays`**: each row's newest stay, with its `n` and `case_id`. The client means this case when you pass a row key.

**`stay_changes`**: the stay events the runtime writes next. Rows here should come and go quickly. A row that stays means the runtime is not running.

**`due`**: cases that must run now, with the first changed key as `reason`. Rows here should come and go quickly. A row that stays means the runtime is not running that case.

```sql
SELECT workflow, case_id, reason FROM due;
```

**`approvals`**: requests waiting for a reviewer, with `queue`, `name`, what to `show`, and the `fingerprint` to answer with `Client.respond`.

**`open_calls`**: observations a live run waits for that have no answer yet, a model behind an observable included. A call that stays here is failing in its observable.

For one case, `mz-workflows why <workflow> <case>` reads all of these at once and explains the result (see [the CLI](cli.md#mz-workflows-why)).

### Effects

**`effect_state`**: one row per effect that passed the gate, with its state.

| State | Meaning |
|---|---|
| `admitted` | The gate reserved its business key, and the runtime is about to send it. |
| `released` | The reservation was withdrawn and the key freed. It never ran. |
| `attempting` | A request is being sent or may have been sent. |
| `confirmed` | The target confirmed the write. |
| `failed` | The target refused, and no request wrote. Final. |
| `unknown` | Nobody can tell whether it wrote. Final, and needs an operator. |
| `compensated` | Its undo confirmed. |

```sql
SELECT action, state, count(*) FROM effect_state GROUP BY action, state ORDER BY action, state;
```

**`held`**: every wanted business key that no effect holds yet, with the first reason it waits (`settling`, `paused`, `conflict`, `over budget`, and so on), and every key a case declares a new version of while its own waiting run holds the confirmed one (`replaces a version its own waiting case holds`). The reasons are listed in [the runbook](runbooks.md#effects-waiting-at-the-gate).

**`held_by_wait`**: the confirmed effects a case owns only through runs before its latest, while its latest run is pending, with `waits_on`, the keys the run waits on. None of them is undone or updated until the run completes. A run that waits only on timers not yet due is accepted as the decision and holds nothing, so it is never listed here. `Client.held_by_wait()` reads it, and `mz-workflows why` shows it for one case, with why the run is no timed wait. A long list points to bodies that await an approval or an observation where reading `answered` or `confirmed` would let the run finish.

**`peeked`**: the rows each live case's latest run peeked (`Rows.peek`), with the value it saw, the value now and `changed`. A peek is used and not followed, so a changed one is a decision that lags until something else runs the case. `Client.peeked(workflow=None, changed=None)` reads it, and `mz-workflows why` lists a case's peeks under "depends on, does not react to", marking each that changed.

```sql
SELECT workflow, case_id, key, seen, now FROM peeked WHERE changed ORDER BY workflow, case_id;
```

**`undo_waits`**: the effects whose undo waits because a case that declared them (or a parent that declared such a case) is not decided: its latest run is pending on an answer, failed, or rolled back. `held` gives their undo `asker re-deciding`. It empties as the case decides again; a run that declares the effect again owns it, and it is never undone.

```sql
SELECT workflow, case_id, action, key, waits_on FROM held_by_wait ORDER BY workflow, case_id;
```

**`budget_usage`**: one row per budget partition that has spend in its window or effects over it: `action`, `budget`, `part` (the partition, the JSON array of the budget's `per` field values, `[]` for an unpartitioned budget), `on_exceed`, `rate_used` against `rate_count`, `value_used` against `value_limit`, and `over`, how many effects it holds back or is refusing.

```sql
SELECT action, budget, part, rate_used, rate_count, value_used, value_limit, over
FROM budget_usage ORDER BY over DESC, action, budget, part;
```

**`conflicts`**: business keys with competing versions and no operator choice. Each needs a person.

**`stuck_effects`**: effects `admitted` or `attempting` for more than five minutes, which the sweep picks up (they are also in `resumable_effects`, the sweep's own view), and every `unknown` effect, which only an operator's decision moves. Its columns are `effect_id`, `workflow`, `case_id` (a case that declared it), `action`, `key`, `args`, `compensates`, `state`, `owner`, `issue`, `error`, `decision`, `decided_by` and `at`. `WHERE state = 'unknown' AND decision IS NULL` is the operators' queue: see [Unknown effects](unknown-effects.md).

**`committed`**: the effects that are facts, by `effect_id`. An effect is committed once it is sent and a live run declared it with `ctx.commit`, or once a maintained effect's `commit_after=` or `commit_at=` time has passed. The maintained effects of a case that ended with `ctx.end` stay too, and are never orphans.

**`orphans`**: maintained effects past the gate that no live case declares, awaiting their undo. Each leaves once its undo confirms. Orphans are normal after a change of mind, a departure or a stop, and should drain. A committed effect is never an orphan.

**`updates`**: maintained effects being updated in place. `effect_id` is the effect with the new args, `replaces` the one it replaces, and `update` the action that changes it. Once the update confirms, the replaced effect is compensated.

**`notices`**: commits a live run declares again with other args than the ones sent, with `workflow`, `case_id`, `action`, `key`, `effect_id`, `sent` and `declared`. Nothing is sent for them: a commit is once for its obligation. A notice usually means an episode the author meant to commit again, which `once_per="case"` with a cases view whose rows leave gives, or a business key that does not name what is new. The test harness fails on any notice.

```sql
SELECT workflow, case_id, action, key, sent, declared FROM notices;
```

**`stuck_compensations`**: undos that ended `failed` or `unknown`. The effect each one undoes stays confirmed. Each needs a person.

### Tables worth reading directly

- `runs` for the history of a case: `SELECT version, status, reason, code_version, error FROM runs WHERE workflow = 'order_exception' AND case_id = 'case-9' ORDER BY version`.
- `outbox` for the transitions of one effect, oldest first.
- `logs` for what bodies wrote with `ctx.log`, by `workflow` and `case_id`.

## Tracing

Install the `otel` extra, which brings `opentelemetry-api`, and configure an OpenTelemetry tracer provider and exporter in the process that runs the runtime:

```
pip install 'mz-workflows[otel]' opentelemetry-sdk opentelemetry-exporter-otlp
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
| `invoke` | One invocation of a due case, through the runs it records, with how many `Invoke`s it sent. |
| `fetch` | One lookup of snapshot keys in Materialize, with how many keys it asked for. |
| `serve` | One `Invoke` sent to a worker and answered, with its snapshot size, the number of fetches it answered (`fetches`), the time they took (`fetch_ms`) and its status. |
| `record` | The write transaction that records one run. |
| `admit` | One admission of an effect by the gate. |
| `act` | One `Act` sent to a worker, with its attempt number and outcome. |
| `seal` | One seal of a case, step or iteration, with its scope. |

Attributes are prefixed `mz_workflows.`, for example `mz_workflows.workflow`, `mz_workflows.case_id`, `mz_workflows.effect_id`. Without a configured provider, spans cost nothing and go nowhere.

A worker process with a tracer provider emits a `body` span for each attempt of a workflow's body it runs, with its `attempt` number and `status`, which is `miss` for an attempt that ended on a key the snapshot lacked. The time of a `serve` span less its `fetch_ms` and its `body` spans is what the transport cost.

Spans are not linked to the worker's own traces, because the worker protocol carries no trace context. Correlate by `case_id` and `effect_id` instead.

## Logs

The runtime logs with Python's `logging` under `mz_workflows.runtime`, at the level `--log-level` sets. It logs start, each worker that connects, is refused or disconnects, each code version that loses its last worker (`has no worker: its work waits`) or gets one back, each handler failure with its backoff, sweep and maintenance failures, and rollout changes at start. A worker logs under `mz_workflows.sdk`: its connection, each refusal with the runtime's reason, and each reconnect. Ship them like any service log. A handler failure is retried, so a single error line is not an incident. The same error repeating for one case or effect is.

## What to alert on

Thresholds depend on your settle windows, your approvals and your tolerance, so this list names the signals, not the numbers.

**Page someone:**

- **The runtime is down.** While it is down, nothing runs, nothing is sent, nothing is sealed. Monitor the process. Workers have no health route: monitor their processes too, and the runtime's `has no worker` log line, which says a code version's work is waiting.
- **`unknown` effects.** `SELECT count(*) FROM agents.effect_state WHERE state = 'unknown'`. Each one has a case waiting for a person. A burst for one action usually means [a bad action deploy](runbooks.md#a-bad-action-deploy-made-many-effects-unknown).
- **Stuck compensations.** `SELECT count(*) FROM agents.stuck_compensations`. A reversal did not happen.

**Ticket or dashboard:**

- **Conflicts.** `SELECT count(*) FROM agents.conflicts`. Cases wait until someone chooses.
- **Effects `attempting` past their expected time.** `SELECT count(*) FROM agents.stuck_effects WHERE state = 'attempting'`. They are re-sent or marked `unknown` by the sweep. A steady count means the target or the workers are slow, or that the effects' code version [has no worker](runbooks.md#work-is-waiting-for-a-worker).
- **Cases that stay in `due`.** A case in `due` that is still there on the next check is not being run. Check the runtime and the workers of its code version.
- **Calls that stay in `open_calls`.** An observable, or the model behind it, is failing.
- **Keys `held` for longer than their settle window**, by reason. `paused` is deliberate. `over budget` and `held by hold_while` are your policies working, but a long tail is worth a look. `held by a re-deciding owner` that stays points to a case stuck in a wait.
- **Approvals waiting too long.** `approvals` grouped by `queue`.
- **Failed cases.** `SELECT count(*) FROM agents.case_results WHERE status = 'failed'`, by workflow. Each re-runs when its data changes, but a rising count is a code or data problem.
- **Orphans that do not drain.** `orphans` rows older than the undo action's settle window.
- **Notices.** `SELECT count(*) FROM agents.notices`. A commit declared again with other args sends nothing. Check whether the cases view should let rows leave.
- **Lapses by action.** A burst of lapsed effects for one action, often right after a deploy, usually means a cases view emptied by mistake or an effect that empties its own view.
- **Source lag.** Every recheck waits for every source a view reads, so one stalled source stalls the engine. Alert on Materialize's freshness of your CDC sources.

**Capacity:** watch the engine cluster's memory in Materialize. It grows with live cases and the keys they read. A case that never ends, such as one per subscription, reads for as long as its row stays.
