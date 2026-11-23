# mz-agents

Durable, reactive workflows and agents on Materialize. A workflow is one async Python function. Every run executes it from the top against one snapshot of the data it reads, and the engine runs it again when any of that data changes. Answers from models, tools and people are recorded, so a repeated run asks nobody twice. External writes go out once through a gate, under their business key. The engine is a set of SQL views over insert-only tables, so every decision it makes is a query you can run.

A materialized agent runs one **case** for each row of a view, for as long as the row is there. The body is a plain function of the data: the engine runs it again from the top whenever something it read changes, and whatever it returns is the case's current outcome. The body asks for actions in two ways. **maintain** means *this should be so for as long as I say it*: when a later run stops saying it, the engine undoes it, and when a run says it again, the engine does it again. **commit** means *do this one time*: once sent, it is a fact. A case ends in one of two ways. If the row leaves the view, what was maintained is undone. If the body says **end**, what was maintained is committed. Either way, what was committed stays. If the row comes back later, that is a new case, starting fresh.

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.get(payments, ticket.order_id).open_chargeback:
        return ctx.end(Remedy(kind="reply_only", rationale="a chargeback is in progress"))
    remedy = await ctx.step(choose, ticket)  # a model and a person, fixed once chosen
    if remedy.kind == "refund":
        await ctx.maintain(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    await ctx.sleep(timedelta(days=120), name="chargeback_window")
    return ctx.end(remedy)  # the refund is committed
```

If a chargeback opens while a person is deciding, the approval request leaves their queue. If it opens after the refund was paid, the ending run does not maintain the refund, so the engine reverses it through the undo its action declares. After 120 days the case ends and the refund is permanent. No handler, poller or signal says so.

## What it is for

Back-office processes that track data other systems write, make a few model calls, wait hours or days for people and data, and perform effects that must not repeat. [When it fits](docs/guide/index.md#when-it-fits) has the detail.

## Where it loses

| Concern | Who does better | Why |
|---|---|---|
| Availability | Temporal, Restate, DBOS | mz-agents runs one runtime per engine, with no failover. |
| Footprint | DBOS, Restate | mz-agents needs a Materialize cluster that runs all the time, plus replication from each source system. |
| Chat and fast agent loops | Restate | Every awaited answer is at least one pass through the database and one run of the body. |
| Long sequential loops | DBOS, Restate | Each iteration costs a run and a fresh read. |
| Maturity, languages, UI, scale-out | Temporal | mz-agents has a Python SDK, a CLI and SQL views. |
| History and time-skipping tests | Temporal | Superseded runs are deleted, and tests run on a compressed clock, not a faked one. |

## Try it

You need Docker, [uv](https://docs.astral.sh/uv/), Python 3.13 and `psql`. From a clone of this repository:

```
docker run -d --name mz-agents-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync
export MZ_URL=postgresql://materialize@localhost:16875/materialize
uv run python -m examples.setup refunds
uv run mz-agents dev examples.refunds.app:ENDPOINT
```

`examples.setup` creates the tables the support example reads. `mz-agents dev` deploys the engine, serves the example, and runs the runtime in one process. The example asks its model through tools whose bodies are deterministic stand-ins, so it needs no credentials. In a second terminal, open a ticket asking for a $40 refund:

```
psql "$MZ_URL" -c "INSERT INTO support.orders VALUES ('o-9', 9000, NULL)" \
               -c "INSERT INTO payments.payment_state VALUES ('o-9', 0, false)" \
               -c "INSERT INTO support.open_tickets VALUES ('case-9', 'o-9', 'cust-1', 'email', 'Cracked lid, refund \$40')"
psql "$MZ_URL" -c "SELECT workflow, case_id, status, output ->> 'kind' AS remedy FROM agents.case_results"
uv run mz-agents why order_exception case-9
```

Stop with Ctrl-C. `uv run mz-agents reset --yes` drops the engine and its state.

## Documentation

- [The user guide](docs/guide/index.md): what mz-agents is, when to use it, and a map of everything else.
- [Getting started](docs/guide/getting-started.md): a first workflow, a first case and a first test in one sitting.
- [Tutorial](docs/guide/tutorial.md): build the refund workflow above, stage by stage.
- [Choosing maintain or commit](docs/guide/programming/maintain-or-commit.md): which of the two an action wants, and what the cases view should mean.
- [Concepts](docs/guide/concepts/index.md), [Programming](docs/guide/programming/index.md), [Reference](docs/guide/reference/index.md), [Operations](docs/guide/operations/index.md) and [Patterns](docs/guide/patterns/index.md).
- [The design paper](docs/papers/mz-agents.md): the execution model, the system design, the guarantees and the costs.
- [`examples/`](examples/README.md): three runnable examples. [`comparisons/`](comparisons/README.md): the same scenarios in Temporal, Restate, DBOS and mz-agents.
