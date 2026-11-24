# mz-agents

Materialized agents on Materialize. A materialized agent is an ordinary async Python function that reads live, consistent data and declares the actions its decision calls for. When the data it read changes, it decides again, and the runtime brings its actions in line with the new decision.

## The problem

The first wave of enterprise agents answered questions. They chatted over the warehouse, turned questions into SQL, and handed the answer to a person. Operational agents do real work on the systems that run the business: they hold orders, issue refunds, book shipments and grant access. They work in a loop. They read context, act, and read again.

That changes what can go wrong. When an answer goes stale, a person has already read it and moved on. When an operational agent's context moves, its actions stay in the world. An order held because of a recall must be released when the recall is lifted. A refund must be reversed when a chargeback opens. Access granted to a paying customer must be revoked when the subscription lapses.

Making an agent operate continuously means building machinery around it. Something has to detect which changes matter to which agent, wake it, give it fresh and consistent context, decide whether to ask the model again, work out which of its earlier actions no longer hold, and reverse them safely. Teams usually write that machinery once per agent, as event handlers, pollers, timers and cleanup jobs.

## The idea

Materialized agents remove that machinery. Instead of describing when to take an action and every event that should change it, you describe which actions should be in effect given the current data. The runtime keeps them so.

This is the idea behind materialized views, applied to actions. A materialized view keeps a query's results current as its inputs change. A materialized agent keeps its actions aligned with its decision as its context changes.

The decision is ordinary Python. It can call a model, ask a person, or be a few lines of business logic with no model at all. The programming model is the same.

```python
recalled_orders = view("quality.recalled_orders", key="order_id", row=Recalled)  # one row per recalled order
recall = Workflow("recall_hold", cases=recalled_orders)                         # one case per row


@action("warehouse.hold", key=("order_id",), undo=release, settle=timedelta(seconds=30))
async def hold(args: Hold, idempotency_key: str) -> None:
    await warehouse.hold(args.order_id, idempotency_key=idempotency_key)


@recall.run
async def hold_order(ctx: Ctx, r: Recalled) -> str:
    ctx.maintain(hold, Hold(order_id=ctx.key))              # in effect while the order is recalled
    ctx.commit(send_mail, Email(ref=ctx.key, purpose="recall", customer_id=r.customer_id,   # sent once
                                subject="Your order is on hold", body="A product in your order was recalled."))
    if ctx.read(destructions, ctx.key) is not None:
        return ctx.end("destroyed")                         # the hold is final
    return "held"
```

| What happens | What the agent does |
|---|---|
| An order is added to the recall list | A case starts. The warehouse holds the order and the customer is emailed. |
| The recall is lifted, and the row is deleted | The case ends. The hold is released through its action's `undo=`. The email stays sent. |
| The warehouse is told to destroy the order | The body ends the case. The hold becomes permanent, and deleting the row later releases nothing. |

Nothing in the code says "when the order leaves the list, release it". That follows from the view the agent runs over and the action it maintains. The [`changing-membership`](docs/guide/patterns/changing-membership.md) pattern has the full code and every transition.

## Maintain or commit

An agent's actions are not all alike. A hold should be released when its reason goes away. An email cannot be unsent. For each action, the body answers one question:

> *If the reason for this goes away, should it be taken back?*

- If yes, **`ctx.maintain`** it. It stays in effect for as long as the decision keeps asking for it. When a later run stops asking, the runtime reverses it through the action's declared `undo=`. When a run asks for it with other arguments, the runtime updates it, through the action's `update=` if it declares one. When a run asks for it again after it was undone, the runtime does it again.
- If no, **`ctx.commit`** it. It is sent once and later decisions leave it alone.

Many actions are reversible for a while and then final. `ctx.end(value)` ends the case and commits everything the ending run maintains, and `commit_after=` and `commit_at=` commit one maintained action at a time. A case also ends when its row leaves the cases view: what it maintained is undone, and what it committed stays. A `Workflow(grace=)` lets a row leave briefly without ending its case.

The agent keeps its own actions in line with its decision. It does not undo changes other systems or people make, and it never takes back what it committed. [Choosing maintain or commit](docs/guide/programming/maintain-or-commit.md) works through the common cases.

## What the runtime does

- **Runs the decision again when its inputs change.** Every run executes the body from the top against one consistent snapshot. The runtime records what each run read, field by field, and runs it again when any of that changes. A change to anything else does not wake the agent.
- **Asks the model only when the model's inputs changed.** Tool answers, such as a model's, are recorded per case by their arguments, so a run that repeats a call gets the recorded answer. A step (`ctx.step`) fixes a decision once it returns, such as a plan a model proposed and a person approved. An agent can watch every order in flight without paying for inference continuously.
- **Records the execution history it needs.** Model and tool answers, approvals, fixed steps, loop iterations and the state of every action. A crash or a restart resumes from that record without asking anybody twice.
- **Sends each action once.** Actions go through a gate, once per business key, after a settle window that absorbs data that flips and flips back. An action whose target cannot deduplicate is attempted at most once, and doubt goes to an operator.

## Compared with durable workflows

Durable execution engines such as Temporal, Restate and DBOS make a function survive crashes, restarts and deploys by recording what happened and replaying it. With a durable workflow you describe a process: do this, wait for that, handle this event, compensate if necessary. With a materialized agent you describe a decision: given this context, these are the actions I want in effect. Both record execution history.

> *Temporal remembers what happened. A materialized agent recomputes what should be.*

Both can produce the same outcomes. A workflow can keep a hold in line with a recall list, given a signal for each change that matters, a re-check before each action, a compensation for each action that might need undoing, and a bridge that turns database changes into signals. A materialized agent gets the same behavior from a view and a maintained action. The two are complementary: a durable workflow fits when the process is the thing being built, and a materialized agent fits when the work is a decision about data kept elsewhere. A materialized agent can commit an action that starts a durable workflow. [Compared with durable workflows](docs/guide/concepts/compared.md) has more, and [`comparisons/`](comparisons/README.md) has the same scenarios written in Temporal, Restate, DBOS and mz-agents.

## Why Materialize

An agent that recomputes what should be is only practical when its context is current, consistent and cheap to watch. Materialize provides that:

- **Consistent.** Each source transaction is observed atomically, and every read in a run uses one logical timestamp, so a decision never mixes facts from different moments. This does not make changes in independent services one transaction: the agent decides against whatever has happened in each as of that moment.
- **Change propagation.** Materialize pushes changes as they happen, so an agent wakes when something it read changes, with no polling and no triggers on source tables.
- **Live.** The views stay current as the source systems change, so a maintained action follows its decision as closely as the sources allow.
- **Modeled.** The cases view that decides which agents exist, and the context they read, are SQL views over the same business objects the rest of the company already queries.

The engine itself is a set of SQL views over insert-only tables. Every decision it makes, such as which cases are due, which actions may be sent and which must be undone, is a query you can run.

## What it is for

Back-office agents and processes that track data other systems write, make a few model calls, wait hours or days for people and data, and perform actions that must not repeat. [When it fits](docs/guide/index.md#when-it-fits) has the detail.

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

## Examples

[`examples/`](examples/README.md) holds runnable agents. Each is an endpoint and a demo that plays scenarios against a scratch database and asserts what happens. They include `refunds`, a support agent whose refund approval is withdrawn by a chargeback, `rebooking`, a decision kept up to date as a sailing slips and space runs out, and `assistant`, a chat agent that runs one fixed loop iteration per message.

## Documentation

- [The user guide](docs/guide/index.md): what a materialized agent is, when to use one, and a map of everything else.
- [Getting started](docs/guide/getting-started.md): a first workflow, a first case and a first test in one sitting.
- [Tutorial](docs/guide/tutorial.md): build a refund agent, stage by stage.
- [Choosing maintain or commit](docs/guide/programming/maintain-or-commit.md): which of the two an action wants, and what the cases view should mean.
- [Compared with durable workflows](docs/guide/concepts/compared.md): how a materialized agent differs from a durable workflow and from an agent framework, and how they combine.
- [Concepts](docs/guide/concepts/index.md), [Programming](docs/guide/programming/index.md), [Reference](docs/guide/reference/index.md), [Operations](docs/guide/operations/index.md) and [Patterns](docs/guide/patterns/index.md).
- [The design paper](docs/papers/mz-agents.md): the execution model, the system design, the guarantees and the costs.
- [`comparisons/`](comparisons/README.md): the same scenarios in Temporal, Restate, DBOS and mz-agents.
