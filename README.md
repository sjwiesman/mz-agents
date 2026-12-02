# mz-agents

Agents whose actions stay in line with live data, built on [Materialize](https://materialize.com).

Agents that act on the business, by holding orders, issuing refunds, booking shipments or granting access, leave their actions in the world after the data behind them changes. A refund should be reversed when a chargeback opens. An order held for a recall should be released when the recall is lifted. Usually you write that machinery yourself: detect which changes matter, wake the agent, give it fresh context, work out which earlier actions no longer hold, and undo them safely.

With mz-agents you don't. A materialized agent is an ordinary async Python function that reads live, consistent data from Materialize and declares the actions its decision calls for. When the data it read changes, it decides again, and mz-agents brings the actions in line: it places new ones, updates changed ones, and undoes the ones whose reason went away.

It is the idea behind materialized views, applied to actions. A materialized view keeps a query's results current as its inputs change. A materialized agent keeps its actions current as its context changes.

## What it looks like

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.rows(payments)[ticket.order_id].open_chargeback:
        return ctx.end(Remedy(kind="reply_only", rationale="a chargeback is in progress"))
    remedy = await ctx.step(choose, ticket)               # a model and a person, fixed once chosen
    if remedy.kind == "refund":
        paid = Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents)
        await ctx.maintain(refund, paid)
    await ctx.sleep(timedelta(days=120), name="chargeback_window")
    if remedy.kind == "refund":
        ctx.commit(refund, paid)                          # the refund stays
    return ctx.end(remedy)
```

Nothing in this code says "when a chargeback opens, reverse the refund". The function reads the chargeback flag; if it changes, the function runs again, no longer maintains the refund, and the refund is undone. After 120 days the refund is committed and becomes permanent.

- **`maintain`** means *this should be so for as long as I say it*. When a later run stops saying it, it is undone.
- **`commit`** means *do this once*. Once sent, it stays.

Each run of the function sees one consistent snapshot of the data. Answers from models and people are recorded, so a repeated run asks nobody twice, and the model is asked again only when what it is asked changes. Every effect is sent once, under its business key.

## Bring your own decision

The decision can call a model, ask a person, or be a few lines of business logic.

- **`mz_agents.agent`** offers your views, tools and actions to a model as its tools, with Claude or OpenAI models.
- **LangChain, LangGraph and the OpenAI Agents SDK** agents can run as the decision: function tools, handoffs and per-call approvals are supported.
- **MCP servers**: their tools become inputs to the decision, and their side-effecting tools are called from actions you write.

## When it fits

- A decision that must be revised when its facts change, such as a refund that must be reversed when a chargeback opens.
- Waiting on a data condition, such as sending a survey once a shipment is delivered, with no poller to write.
- Work whose membership changes, such as holding every order while it is on a recall list.
- Effects that must not repeat.
- Many cases that wait for hours or days.

It is not a fit for fast chat loops, tight loops over many API pages, or designs that must act on every brief flip of a flag. [The user guide](docs/guide/index.md#when-it-fits) says more.

## Examples

The best way in is [`examples/`](examples/README.md). Each example is an agent and a demo that plays scenarios against a scratch database, narrating and checking what happens.

| Example | What it does |
|---|---|
| [`refunds`](examples/refunds/app.py) | A support agent whose refund approval is withdrawn when a chargeback opens |
| [`late_orders`](examples/late_orders/app.py) | A model investigates a carrier delay, then reserves stock and books a replacement shipment, undone if the parcel recovers |
| [`agent_invoices`](examples/agent_invoices/app.py) | A model offered views and actions as tools holds payment on an under-delivered invoice, and a rejected email comes back revised |
| [`agent_hr`](examples/agent_hr/app.py) | A security policy written as a recursive view decides, live, what an HR assistant's model may read and change |
| [`langchain_invoices`](examples/langchain_invoices/app.py) | A LangChain agent holds payment on an under-delivered invoice, and releases it when the goods arrive |
| [`payables`](examples/payables/app.py) | An OpenAI Agents SDK clerk pays, holds or escalates invoices as receipts and bank details change |
| [`mcp_helpdesk`](examples/mcp_helpdesk/app.py) | A late order gets a helpdesk ticket through an MCP server's tools |
| [`incident_triage`](examples/incident_triage/app.py) | A model names an incident's cause and owner, and the page follows the on-call |
| [`ar_sync`](examples/ar_sync/app.py) | AR payments mirrored into an accounting system until their period closes |
| [`entitlements`](examples/entitlements/app.py) | Access that follows a subscription, and warehouse holds that follow a recall |

[`examples/README.md`](examples/README.md) lists all of them, with what each one shows.

## Try it

You need Docker, [uv](https://docs.astral.sh/uv/) and Python 3.13. From a clone of this repository:

```
docker run -d --name mz-agents-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync
uv run python -m examples.refunds.demo
```

The examples' models are deterministic stand-ins, so no credentials are needed. They show how decisions and actions evolve as data changes, not how reliable a real model's decisions are.

## Learn more

- [Getting started](docs/guide/getting-started.md): install, run a first workflow, and write a first test.
- [Tutorial](docs/guide/tutorial.md): build the refund agent step by step.
- [The user guide](docs/guide/index.md): concepts, programming, reference and operations.
- [`comparisons/`](comparisons/README.md): the same scenarios in Temporal, Restate, DBOS and mz-agents.
