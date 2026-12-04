# mz-workflows

Materialized workflows on Materialize, and materialized agents built on them.

> [!IMPORTANT] mz-workflows is a reaserch preview project. It has known performance bottlenecks that we have chosen not to address at this time. 

`mz_workflows` is the base library: a workflow is an ordinary async Python function that reads live, consistent data from Materialize and declares the actions its decision calls for. When the data it read changes, it decides again, and the runtime brings its actions in line with the new decision: it places them, updates them, and undoes the ones whose reason went away. It does so within limits the execution model states, such as a decision that waits holding what earlier decisions placed, and an action whose outcome is unknown waiting for an operator: [what the model does not guarantee](formal/MODEL.md#11-what-the-model-does-not-guarantee) lists them.

It is the idea behind materialized views, applied to actions. A materialized view keeps a query's results current as its inputs change. A materialized workflow keeps its actions current as its context changes. The decision can call a model, ask a person, or be a few lines of business logic.

`mz_workflows.agents` is the agent library on top: a materialized agent is a workflow whose decision a model makes. It is built only on the workflow primitives, so anything it does can be written by hand in a body. It offers your views, tools and actions to a model as its tools. A subset of LangChain, LangGraph and the OpenAI Agents SDK runs in a body too: function tools, handoffs and per-call approvals, with no persistent checkpointer, sessions, hosted tools or streaming. Those frameworks have durable execution and approvals of their own; what mz-workflows adds is running the decision again when its data changes and bringing its actions in line. An MCP server's tools become observables, and its side-effecting tools are called from actions you write.

## Examples

The best way in is [`examples/`](examples/README.md). Each example is an agent and a demo that plays scenarios against a scratch database, narrating and asserting what happens.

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

## Run one

You need Docker, [uv](https://docs.astral.sh/uv/) and Python 3.13. From a clone of this repository:

```
docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync
uv run python -m examples.workflows.refunds.demo
```

The workflow examples' models are deterministic stand-ins, so they need no credentials, and show the lifecycle of decisions and actions, not how reliable a real model's decisions are. The agent examples ask a real model, named by `MZ_WORKFLOWS_MODEL`, and check what must hold whatever it decides.

## Learn more

- [The user guide](docs/guide/index.md): what a materialized agent is, when to use one, and how to write one.
- [`comparisons/`](comparisons/README.md): the same scenarios in Temporal, Restate, DBOS and mz-workflows.
