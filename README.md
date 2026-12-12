# mz-workflows

Workflows and agents whose actions stay in line with live data, built on [Materialize](https://materialize.com).

> [!IMPORTANT]
> mz-workflows is a research preview project. It has known performance bottlenecks that we have chosen not to address at this time.

Code that acts on the business, by holding orders, issuing refunds, booking shipments or granting access, leaves its actions in the world after the data behind them changes. A refund should be reversed when a chargeback opens. An order held for a recall should be released when the recall is lifted. Usually you write that machinery yourself: detect which changes matter, wake the process, give it fresh context, work out which earlier actions no longer hold, and undo them safely. mz-workflows does it for you, in two layers.

- A **materialized workflow** is an ordinary async Python function that reads live data and declares the actions its decision calls for. When the data changes, it decides again, and its actions are brought in line.
- A **materialized agent** is a materialized workflow whose decision is made by a model, using `run_agent`. Your views and actions become the model's tools, and its tool calls become the workflow's reads and actions.

It is the idea behind materialized views, applied to actions: a materialized workflow keeps its actions current as its inputs change.

## Materialized workflows

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.rows(payments)[ticket.order_id].open_chargeback:
        return ctx.end(Remedy(kind="reply_only", rationale="a chargeback is in progress"))
    remedy = await ctx.step(choose, ticket)  # a model and a person, fixed once chosen
    if remedy.kind == "refund":
        paid = Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents)
        await ctx.maintain(refund, paid)
    await ctx.sleep(timedelta(days=120), name="chargeback_window")
    if remedy.kind == "refund":
        ctx.commit(refund, paid)  # the refund stays
    return ctx.end(remedy)
```

The workflow runs once for each row of a view (here, each ticket). Nothing in the code says "when a chargeback opens, reverse the refund". The function reads the chargeback flag; if it changes, the function runs again, no longer maintains the refund, and the refund is undone. After 120 days the refund is committed and becomes permanent.

- **`maintain`** means *this should be so for as long as I say it*. When a later run stops saying it, it is undone.
- **`commit`** means *do this once*. Once sent, it stays.

Every read in a run happens at one timestamp, so a decision sees a transactionally consistent snapshot across all the views it reads. Answers from models, outside services and people are recorded, so a repeated run asks nobody twice. Every effect is sent once, under its business key. The decision can be a few lines of business logic, ask a person, or call a model.

## Materialized agents

When you want a model to choose what to read and what to do, hand it the workflow's views and actions as tools with `run_agent`:

```python
from mz_workflows.agents import Commit, Maintain, Read, model, run_agent
from mz_workflows.agents.anthropic import anthropic

clerk = model("llm.clerk", anthropic("claude-opus-5-5"), version="1")


@wf.run
async def review(ctx: Ctx, inv: Invoice) -> Verdict:
    result = await run_agent(
        ctx,
        clerk,
        f"Review invoice={ctx.key}",
        instructions=SYSTEM,
        output=Verdict,
        tools=[
            Read(purchase_orders, key=inv.po_id, fields=("qty", "unit_price_cents")),
            Read(receipts, key=inv.po_id, fields=("received_qty",), missing={"received_qty": 0}),
            Maintain(hold, bind={"invoice_id": ctx.key}),
            Commit(email, bind={"invoice_id": ctx.key, "vendor_id": inv.vendor_id}, approval="ap"),
        ],
    )
    return result.output
```

The agent is still a workflow, with the same guarantees:

- A `Read` the model made is followed. When the receipts arrive, the body runs again and the model is asked again from the turn that saw them; a turn whose inputs did not change is not asked again.
- `Maintain` and `Commit` are the workflow's `ctx.maintain` and `ctx.commit`. A hold the model stops asking for is released. `bind=` fixes fields the case decides, such as the business key, so the model cannot act on another invoice.
- Nothing is sent while the model is still deciding: its requests are declared when the loop ends. A loop that does not finish asks for nothing new, and what the case last decided stands.

`run_agent` supports Claude and OpenAI models. It is built on the workflow primitives, so you can drop down and write the same loop by hand. Agents written with LangChain, LangGraph or the OpenAI Agents SDK can also run as a workflow's decision, and an MCP server's tools can be offered as inputs and called from actions you write.

## When it fits

- A decision that must be revised when its facts change, such as a refund that must be reversed when a chargeback opens.
- Waiting on a data condition, such as sending a survey once a shipment is delivered, with no poller to write.
- Work whose membership changes, such as holding every order while it is on a recall list.
- Effects that must not repeat.
- Many cases that wait for hours or days.

It is not a fit for fast chat loops, tight loops over many API pages, or designs that must act on every brief flip of a flag. [The user guide](docs/guide/index.md#when-it-fits) says more.

## Examples

The best way in is [`examples/`](examples/README.md). Each example is a workflow or an agent and a demo that plays scenarios against a scratch database, narrating and checking what happens.

| Example | What it does |
|---|---|
| [`refunds`](examples/workflows/refunds/app.py) | A support agent whose refund approval is withdrawn when a chargeback opens |
| [`late_orders`](examples/workflows/late_orders/app.py) | A model investigates a carrier delay, then reserves stock and books a replacement shipment, undone if the parcel recovers |
| [`agents/invoices`](examples/agents/invoices/app.py) | A model offered views and actions as tools holds payment on an under-delivered invoice, and a rejected email comes back revised |
| [`agents/hr`](examples/agents/hr/app.py) | A security policy written as a recursive view decides, live, what an HR assistant's model may read and change |
| [`langchain_invoices`](examples/workflows/langchain_invoices/app.py) | A LangChain agent holds payment on an under-delivered invoice, and releases it when the goods arrive |
| [`payables`](examples/workflows/payables/app.py) | An OpenAI Agents SDK clerk pays, holds or escalates invoices as receipts and bank details change |
| [`mcp_helpdesk`](examples/workflows/mcp_helpdesk/app.py) | A late order gets a helpdesk ticket through an MCP server's tools |
| [`incident_triage`](examples/workflows/incident_triage/app.py) | A model names an incident's cause and owner, and the page follows the on-call |
| [`ar_sync`](examples/workflows/ar_sync/app.py) | AR payments mirrored into an accounting system until their period closes |
| [`entitlements`](examples/workflows/entitlements/app.py) | Access that follows a subscription, and warehouse holds that follow a recall |

[`examples/README.md`](examples/README.md) lists all of them, with what each one shows.

## Try it

You need Docker, [uv](https://docs.astral.sh/uv/) and Python 3.13. From a clone of this repository:

```
docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync
uv run python -m examples.workflows.refunds.demo
```

The workflow examples' models are deterministic stand-ins, so no credentials are needed. They show how decisions and actions evolve as data changes, not how reliable a real model's decisions are. The agent examples ask a real model, named by `MZ_WORKFLOWS_MODEL`, and check what must hold whatever it decides.

## Learn more

- [Getting started](docs/guide/getting-started.md): install, run a first workflow, and write a first test.
- [Tutorial](docs/guide/tutorial.md): build the refund workflow step by step.
- [Giving a model tools](docs/guide/programming/agents.md): materialized agents with `run_agent`.
- [The user guide](docs/guide/index.md): concepts, programming, reference and operations.
- [`comparisons/`](comparisons/README.md): the same scenarios in Temporal, Restate, DBOS and mz-workflows.
