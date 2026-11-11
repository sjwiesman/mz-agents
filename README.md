# mz-agents

Durable, reactive workflows and agents on Materialize. A workflow is one Python
body that re-runs from the top when something it read changes. Steps are fixed
once they return, effects pass a gate once under their business key and return
their result, and returning ends the case. The engine is a set of SQL views over
insert-only tables, so every decision it makes (what is due, what is stale,
what may commit, what must be undone) is a query you can run.

```python
@wf.run
async def ticket(ctx: Ctx, t: Ticket) -> str:
    ctx.keep_open(timedelta(days=120))                 # stay reactive to chargebacks
    if ctx.get(payments, t.order_id).open_chargeback:
        return "chargeback"                            # a refund already made is reversed by its undo
    remedy = await ctx.step(choose, t)                 # model and approval, fixed once chosen
    await ctx.act(refund, Refund(order_id=t.order_id, amount_cents=remedy.amount_cents))
    return "refunded"
```

`docs/papers/mz-agents.md` describes the kernel, the guarantees and the costs.
`comparisons/` holds eight scenarios written in Temporal, Restate, DBOS and
mz-agents, scored in `comparisons/COMPARISON.md`.

## What it is for

mz-agents is built to be the best system for decisions that track other
systems' data, and for effects that must not repeat. It is not trying to be the
best durable execution system in general: views deciding on stock Materialize
set a latency floor and a standing cluster that a general-purpose engine does
not pay.

- **Decisions that must stay consistent with data other teams write.** A read
  is a subscription. A chargeback written to Postgres reaches a waiting case
  through CDC, with no poller, signal or consumer to write. Temporal, Restate
  and DBOS each need a poller or a CDC-to-signal pipeline for this.
- **Effects that must not repeat.** An effect's identity is its action,
  business key and arguments, not the case that declared it. Equal effects from
  different cases commit once, a non-idempotent target is attempted at most
  once with doubt sent to an operator, and an effect no case declares any longer
  is undone by the undo its action declares.
- **Changing code under waiting cases, with a preview.** `rollout plan`
  dry-runs new code against every waiting case and writes nothing, and
  `rollout apply` refuses a rollout that would undo committed work.
- **Cheap waiting.** A waiting case is a few rows and a temporal filter, with
  no process, poll or timer wheel.

## Where it loses, and to whom

| Concern | Who does better | Why |
|---|---|---|
| Availability | Temporal, Restate, DBOS | They run replicated or several workers or executors that take over each other's work. mz-agents runs one runtime per engine schema, with no failover (below). |
| Footprint | DBOS, Restate | DBOS is a library on Postgres and Restate is one binary. mz-agents needs a Materialize cluster plus CDC per source. |
| Request-path latency and chat | Restate | Every awaited answer is at least one pass through the dataflow, about half a second on the emulator. |
| Long sequential loops | DBOS, Restate | 200 pages of a paginated API take 95 to 100 s, where a replaying framework takes seconds. |
| Maturity, ecosystem, languages, UI, scale-out | Temporal | mz-agents has a Python SDK, a CLI and SQL views. |
| History and time-skipping tests | Temporal, Golem | The engine deletes superseded runs, and time cannot be faked on stock Materialize. Tests run on a compressed clock. |

## Five minutes with `mz-agents dev`

You need Docker, [uv](https://docs.astral.sh/uv/), Python 3.13 and `psql` (any
SQL client works). From a clone of this repository:

```
docker run -d --name mz-agents-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync
export MZ_URL=postgresql://materialize@localhost:16875/materialize
uv run python -m examples.setup refunds
uv run mz-agents dev examples.refunds.app:ENDPOINT --model 'default@fake-1=examples.refunds.fake:backend'
```

`examples.setup` creates the tables the support example reads: tickets,
orders, payment state and a refund policy with a $200 auto-approve limit.
`mz-agents dev` deploys the engine into schema `agents`, serves the example's
endpoint on a free port, and runs the runtime against it in one process. The
model is a deterministic fake that reads its prompts. It prints one line when
it is ready.

In a second terminal, with the same `MZ_URL`, open a ticket asking for a $40
refund:

```
psql "$MZ_URL" -c "INSERT INTO support.orders VALUES ('o-9', 9000, NULL)" \
               -c "INSERT INTO payments.payment_state VALUES ('o-9', 0, false)" \
               -c "INSERT INTO support.open_tickets VALUES ('case-9', 'o-9', 'cust-1', 'email', 'Cracked lid, refund \$40')"
```

A few seconds later the case has refunded and emailed the customer:

```
psql "$MZ_URL" -c "SELECT workflow, case_id, status, output ->> 'kind' AS remedy FROM agents.case_results"
psql "$MZ_URL" -c "SELECT action, key, state FROM agents.effect_state"
uv run mz-agents why order_exception case-9
```

Ask for more than the limit on a larger order, and `why` shows the case waiting
on a person in the `choose` step:

```
psql "$MZ_URL" -c "INSERT INTO support.orders VALUES ('o-10', 60000, NULL)" \
               -c "INSERT INTO payments.payment_state VALUES ('o-10', 0, false)" \
               -c "INSERT INTO support.open_tickets VALUES ('case-10', 'o-10', 'cust-2', 'email', 'Cracked lid, refund \$400')"
uv run mz-agents why order_exception case-10
```

Approve it from Python (`uv run python`), and the case refunds and ends:

```python
import os
from mz_agents.client import Client

with Client(os.environ["MZ_URL"]) as client:
    [request] = client.approvals("refunds")
    client.respond(request, "approved", approver="you")
```

`examples/README.md` shows the other examples, the test tools (`run_step`,
`check_stable` and `Simulation`) and how to run the endpoint and the runtime
as separate processes. Stop with Ctrl-C. `mz-agents reset --yes` drops the
engine schema and all its state.

## Operations

- **Audit export.** `mz-agents export --since 2026-11-01 --out audit.jsonl`
  writes the runs, intents, outbox rows and seals stamped since a time, from
  the engine's tables and from the archive, as JSON lines
  `{table, archived_at, row}`.
- **Retention.** Maintenance runs every `RuntimeConfig.maintenance_every`
  (default 5 minutes). A case sealed more than `RuntimeConfig.retention` ago
  (default 7 days) whose effects are settled moves to the `archive_` tables,
  which no view reads, and its calls, approvals, answers, logs and events are
  deleted. Keep `retention` longer than every budget window and every wait a
  reader of a case's result may have. `mz-agents maintain --retention-days N`
  runs one pass with another period.
- **Inline calls.** When a run waits only on model and tool calls it asked for
  the first time, its invocation answers them and runs the case again at once,
  up to `RuntimeConfig.eager_calls` calls (default 4) and `eager_time` (default
  30 s) per invocation. `eager_calls=0` leaves every call to the `open_calls`
  loop.
- **Tracing.** `uv sync --extra otel` installs `opentelemetry-api`. The runtime
  then emits `invoke`, `admit`, `act` and `seal` spans, with attributes
  prefixed `mz_agents.`, through the tracer provider your process configures.
  Without a configured provider nothing is exported.

## Limitations

- **No failover or high availability.** Run one runtime per engine schema. A
  restart recovers in-flight work: reserved admissions and seals are rechecked,
  attempts in flight are retried inside their idempotency window or marked
  unknown, and every deadline and decision is in the database. Recovery assumes
  the runtimes before it have stopped. Several runtimes against one schema keep
  effects and seals correct, because reservations carry an owner token and are
  rechecked, but they can invoke one case twice and call one model twice.
- **Long loops are slow.** S6, 200 pages through `ctx.loop`, takes about 95 to
  100 s on the emulator. Each page costs a run, a result and a fresh read.
- **Deploys pay hydration.** The engine has 55 views, and recreating them over
  1,000 waiting cases takes about 3 s to hydrate.
- **An undo in flight cannot be stopped.** Once an undo is admitted it runs to
  the end, even if a case declares its target again in the meantime.
- **A single endpoint redeploy bypasses the rollout guard.** A runtime that
  serves a workflow at one code version moves every open case to it on start,
  with no plan and no refusal. Serve the new version beside the old one and use
  `rollout plan` and `rollout apply` to preview and guard it.
- **`ctx.until` is level-triggered.** It reports the row's state when a run
  reads it, so a condition that held only between two runs is not seen.
- **Traces are not linked to endpoint traces.** Spans appear only when the
  runtime's process configures a tracer provider, and the protocol carries no
  trace context to the endpoint.
- **Archiving is partial.** Calls, approvals, logs and events are deleted
  after the retention period, not archived. Each confirmed effect keeps one
  retired outbox row for as long as the engine runs, so its key stays claimed.
