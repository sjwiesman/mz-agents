# Compared with durable workflows

This page explains how a materialized agent differs from a durable workflow and from an agent framework, when each fits, and how they combine. It is for developers choosing a tool, and for readers who know Temporal, Restate or DBOS and want to map what they know onto mz-workflows.

## A process or a decision

Durable execution engines such as Temporal, Restate and DBOS make a function survive crashes, restarts and deploys. They record what the function did, step by step, and replay that record to bring it back to where it was.

With a durable workflow, you describe a **process**: do this, wait for that, handle this event, retry that call, compensate if necessary. The engine makes the process reliable.

With a materialized agent, you describe a **decision**: given this context, these are the actions I want in effect. The engine runs the decision again when its context changes, brings the actions in line with the new decision, and sends them reliably.

> *Temporal remembers what happened. A materialized agent recomputes what should be.*

Both record execution history. mz-workflows records every model and observable answer, every approval, every fixed step and loop iteration, and the state of every action, so a crash or a restart asks nobody twice. The difference is how you express a reaction to changing data. In a durable workflow you name each event that matters and write how the process responds to it. In a materialized agent you write the decision and its actions, and the engine works out the reaction from what the decision read.

## The same behavior, written both ways

Take an order that must be held while it is on a recall list, and released when the recall is lifted.

A durable workflow can do this. It needs:

- a bridge that turns changes to the recall table into events, such as change data capture into a queue and a consumer;
- a way to route each event to the right workflow instance, start one for a new row, and signal the existing one when the row goes away;
- a handler for that signal, and a re-check of the data before each action, because the data may have changed between the event and the action;
- a compensation that releases the hold, and the bookkeeping that knows whether the hold was ever placed.

A materialized agent needs a cases view over the recall table and one maintained action:

```python
recall = Workflow("recall_hold", cases=recalled_orders, grace=timedelta(0))

@recall.run
async def hold_order(ctx: Ctx, r: Recalled) -> str:
    ctx.maintain(hold, Hold(order_id=ctx.key))
    return "held"
```

A row in the view starts a case. The case maintains the hold. When the row leaves, the case ends and the engine undoes what it maintained, through the `undo=` the `hold` action declares. [Fan out over a changing set](../patterns/changing-membership.md) has the full code. [`comparisons/REACTIVITY.md`](../../../comparisons/REACTIVITY.md) writes the same reactive scenarios in Temporal, DBOS, Restate, Inngest and mz-workflows, and counts what each needs.

This is a claim about how much lifecycle and event-handling code you write, not about what a durable workflow can do. Both can produce the same outcomes.

## When each fits

A durable workflow fits when the process is the thing being built: a multi-step transfer of money, a provisioning sequence, a pipeline whose order of steps is the point. Its history is the record of what was done, and it stays as it was.

A materialized agent fits when the work is a decision about data kept elsewhere, and the decision must stay right as that data changes: holds, entitlements, refunds that a chargeback can reverse, bookings that follow a slipping schedule. [When it fits](../index.md#when-it-fits) and [When it does not fit](../index.md#when-it-does-not-fit) list the trade-offs, including the ones where a durable workflow engine does better: availability, footprint, fast loops and maturity.

## Using them together

The two compose. A materialized agent can commit an action whose body starts a durable workflow, and the workflow's progress can flow back into Materialize as data the next decision reads. The agent decides whether the process should run. The workflow carries it out.

## Compared with agent frameworks

An agent framework organizes the conversation with a model: prompts, tool calls, memory and the loop that chooses the next tool. It runs when something calls it, and its decision is as current as the moment it ran.

mz-workflows decides when the decision runs, and keeps the actions it took in line with it. The model calls inside the decision are observables (`ctx.observe`), and an observable body is ordinary Python, so it can call any model SDK or framework. A step (`ctx.step`) fixes a decision once it returns, and a loop (`ctx.loop`, `ctx.each`) records each iteration, so an agent that calls a model several times resumes where it stopped. A tool's answer is recorded per case by its arguments, so the decision asks the model again only when what it asks changes. [An agent loop with tools](../patterns/agent-loop.md) shows the shape, and when not to use it. An agent written with LangChain, LangGraph or the OpenAI Agents SDK runs in a body through `mz_workflows.agents.langchain` or `mz_workflows.agents.openai_agents`, which record each model turn as an observation. They support a subset of each framework: function tools, handoffs and per-call approvals. A persistent checkpointer, sessions, hosted tools and streaming are refused or unsupported, because they keep state outside the case that a re-run could not replay. Those frameworks have durable execution and human approvals of their own: what a body adds is that the decision runs again when its data changes, and its effects follow. [`examples/workflows/langchain_invoices`](../../../examples/workflows/langchain_invoices/app.py) and [`examples/workflows/payables`](../../../examples/workflows/payables/app.py) show them.

## What a materialized agent does not do

- **It does not undo what others change.** The engine keeps the agent's own actions in line with its decision. If a person or another system changes the same record, the agent sees that only if it reads it.
- **It does not take back what it committed.** Once a committed action is sent, it is a fact. Only an operator can reverse it.
- **It does not make independent services one transaction.** Every read in a run sees one consistent snapshot, and each source transaction arrives whole. Changes in two separate services are still separate events, and a run decides against whichever of them has happened as of its snapshot.
- **It does not act on every transition.** Actions wait out a settle window, and the engine acts on the decision that survives it. A design that must act on every flip of a flag should read a log of events instead.

## Next

Read [How it works](how-it-works.md) for the model in one page, and [Choosing maintain or commit](../programming/maintain-or-commit.md) for the one question each action must answer.
