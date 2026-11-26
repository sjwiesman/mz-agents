---
title: "Materialized agents: actions that keep up with the data"
date: 2026-11-26
status: draft
---

# Materialized agents: actions that keep up with the data

Materialize keeps the output of a SQL query current as its inputs change. When that output is what you want, such as a dashboard, an API or a feature, the job is done. But operational agents don't stop at reading context. They act on it. They hold a shipment, pause a payment, issue a refund, book a replacement courier.

Then the data changes again, and the reason for the action goes away. The recall is lifted. The missing goods arrive. A chargeback opens on the order you just refunded. The hold, the paused payment and the refund are all still out there in the world, and someone has to notice.

Today, that someone is the application. Every team that puts an agent on live business data ends up writing the same machinery around it: something that works out which changes matter, wakes the right agent, hands it fresh and consistent context, decides whether to ask the model again, works out which earlier actions no longer hold, and reverses them safely.

Today we're releasing an early preview of **mz-agents**, a Python SDK and runtime for **materialized agents**, which take that machinery off your hands.

## What a materialized agent is

A materialized view keeps a query's results current as its inputs change. A materialized agent keeps its actions current as its context changes.

You write an ordinary async Python function. It reads live, consistent data from Materialize, decides what to do, and declares the actions its decision calls for. When any data it read changes, the runtime runs it again, and brings the world in line with the new decision: it places new actions, updates the ones that changed, and undoes the ones whose reason went away.

The decision can call a model, ask a person, or be a few lines of business logic. It does not have to be "AI" at all.

## A first example: hold every recalled order

Say a company needs to stop shipping any open order that contains a recalled product. Orders and recalls live in other systems and are already in Materialize, and a view finds the affected orders:

```sql
CREATE MATERIALIZED VIEW quality.recalled_orders AS
SELECT o.order_id, o.sku, r.recall_id
FROM sales.orders AS o
JOIN quality.product_recalls AS r ON o.sku = r.sku
WHERE o.status = 'open' AND r.active;
```

Every order in that view needs a warehouse hold, and the hold should come off when the order leaves the view. With mz-agents, you declare the two warehouse operations once, and name one as the undo of the other:

```python
@action("warehouse.release", key=("order_id",), idempotency=Idempotent(ttl=DAY))
async def release(args: Hold, idempotency_key: str) -> None:
    await warehouse.release(args.order_id, idempotency_key)


@action("warehouse.hold", key=("order_id",), idempotency=Idempotent(ttl=DAY), undo=release)
async def hold(args: Hold, idempotency_key: str) -> None:
    await warehouse.hold(args.order_id, idempotency_key)
```

Then the agent:

```python
recalled_orders = view("quality.recalled_orders", key="order_id", row=RecalledOrder)
recall_hold = Workflow("recall_hold", cases=recalled_orders)


@recall_hold.run
async def hold_order(ctx: Ctx, order: RecalledOrder) -> str:
    ctx.maintain(hold, Hold(order_id=ctx.key, recall_id=order.recall_id))
    return "held"
```

Each row of the view starts a **case**, one instance of the agent, which lives as long as the row does. The case says a hold should be maintained. When the recall is lifted and the row leaves the view, the case ends and the runtime calls `release`. If the order is recalled again later, a new case places a new hold.

You wrote the warehouse calls. You didn't write a start handler, a change handler or a removal handler, and you didn't handle the race where the recall is lifted while the hold is still being placed. The view maintains the set of affected orders. The agent maintains the actions that go with it.

## Maintain or commit

Not every action should be taken back. Say the company also emails the customer about the recall. When the recall is lifted, the hold should come off, but the email was read and should stay sent.

mz-agents has two ways to declare an action, and one question to choose between them: *if the reason for this goes away, should it be taken back?*

- **`ctx.maintain`** means *this should be so for as long as I say it.* When a later run stops declaring it, the runtime undoes it. When a run declares it with different arguments, the runtime can edit it in place.
- **`ctx.commit`** means *do this once.* Once it's sent, it's a fact.

```python
ctx.maintain(hold, Hold(order_id=ctx.key, recall_id=order.recall_id))
ctx.commit(send_email, recall_notice(ctx.key, order))
```

An action can also move from one to the other. A replacement courier booking can be cancelled until dispatch, and after dispatch it's done. When the agent returns `ctx.end(...)`, everything it maintains is committed. You choose where that point is; the runtime does the bookkeeping.

## Decisions that read more data

Real decisions need more context than the row that started them. Here's a support agent that refunds a damaged order, with a model and a person choosing the remedy:

```python
@wf.run
async def handle(ctx: Ctx, ticket: Ticket) -> Remedy:
    if ctx.get(payments, ticket.order_id).open_chargeback:
        return ctx.end(Remedy(kind="reply_only", rationale="a chargeback is in progress"))
    remedy = await ctx.step(choose, ticket)               # a model and a person, fixed once chosen
    if remedy.kind == "refund":
        await ctx.maintain(refund, Refund(order_id=ticket.order_id, amount_cents=remedy.amount_cents))
    await ctx.sleep(timedelta(days=120), name="chargeback_window")
    return ctx.end(remedy)                                # the refund is committed
```

Nothing in this code says "when a chargeback opens, do this." The read of `open_chargeback` is the whole reaction:

- If a chargeback opens while a person is deciding, the approval request leaves their queue.
- If it opens after the refund was paid, the next run doesn't maintain the refund, and the refund's undo reverses it.
- After 120 days the case ends and the refund is permanent.

Every read in a run happens at one logical timestamp, so the ticket, the order and the payment state describe the same moment, even though they come from different views and different source systems. The runtime records what each run read, and only a change to that data wakes the case. With `fields=` you can narrow a read to the columns that matter, so a change to anything else wakes nothing.

## Bring your agent framework

The decision is ordinary Python, so it can be an agent you've already built. This preview includes integrations for three:

| Example | What the agent does | What happens when the data changes |
| --- | --- | --- |
| [LangChain](../../examples/langchain_invoices/app.py) | A `create_agent` clerk compares an invoice with its purchase order and goods received, holds payment, and asks a person before emailing the vendor | The missing goods arrive, the agent reconsiders, and the hold is released. The vendor email stays sent |
| [OpenAI Agents SDK](../../examples/payables/app.py) | Function tools, approvals and a fraud-desk handoff pay, hold or escalate invoices | A new receipt or verified bank details change the decision. A hold is released, or a handoff is taken back |
| [MCP](../../examples/mcp_helpdesk/app.py) | A helpdesk's MCP tools open, escalate and close a ticket for a late order | Escalation updates the ticket's priority, and delivery closes it. The message to the customer stays sent |

You write tools in each framework's own style. Tools that read views register dependencies, and tools that act declare maintained or committed effects. Approvals wait without holding a process open.

Reconsidering doesn't mean paying for the whole investigation again. The runtime records each model turn, not just the agent run as a whole. When a case runs again, unchanged turns reuse their recorded answers, and the model is asked again only from the first turn whose input changed. In the LangChain example, a clerk being assigned to the invoice costs no model call, and the missing goods arriving costs one. That's what makes it practical to keep an agent on every open invoice or order without calling a model on every update.

## Outputs are data too

What a case returns is its current outcome, and you can query it in SQL through `agents.case_outputs`. Returning doesn't end the case. It stays live, and its output changes as its decision does.

So agent outputs can feed more views:

```sql
CREATE MATERIALIZED VIEW quality.held_orders AS
SELECT case_id AS order_id
FROM agents.case_outputs
WHERE workflow = 'recall_hold' AND NOT ended AND output #>> '{}' = 'held';
```

A model's classification, a person's approval or an action's result flows back into the data model, where SQL joins it with orders, payments and recalls, and feeds the next decision, another agent, or an app. Agents sit in the middle of a computation, not just at the end of one.

## How it runs

The engine is a set of SQL views over insert-only tables, maintained by Materialize. Which cases are due, which runs still hold, which effects may be sent and which must be undone: every decision the engine makes is a query you can run. A small runtime process moves rows between the database and the HTTP endpoints that host your code.

That design leans on what Materialize already does:

- **Consistent.** Every read in a run sees every view at the same moment, so an agent never acts on a payment that has updated and an order that hasn't.
- **Live.** Changes are pushed as they happen, so the engine knows which runs a change affects without polling.
- **Modeled.** The conditions agents act on are SQL views your team already has, or can write. The same definition of "affected orders" can serve a support screen, a report and the agent that places holds.

Effects go out through a **gate**. Each one is sent once, under its business key, after it has stayed declared for a settle window, so a flag that flaps and flips back within the window sends nothing. An action whose target can't deduplicate is attempted at most once, and if the outcome is in doubt, the effect is marked `unknown` and goes to an operator rather than being retried blindly. The [guarantees](../guide/concepts/guarantees.md) page spells out exactly what the runtime promises, and under which assumptions.

Operators get answers from SQL, and from the command line:

```
$ mz-agents why order_exception case-7
order_exception/case-7: waiting, run 2 on refunds-1
  waits on step choose
  asks a person: refund
  ...
    waits on approval 'refund' in queue refunds, until 2026-11-10T22:39:42+00:00
```

`mz-agents export` writes an audit trail of runs, effects and seals as JSON lines.

## How it compares to durable execution

Durable execution engines like Temporal, Restate and DBOS keep a program alive: they record its progress so it survives crashes, retries failed calls and waits days for a person. That solves a real problem, and it doesn't tell the program when what it started stopped being a good idea. A courier booking can survive every crash perfectly and still be wrong once the original parcel turns up.

To measure the difference, we wrote the same scenarios in Temporal, Restate, DBOS, Inngest and mz-agents, against shared simulated services. For a refund that must react to a chargeback before approval, during payment or after payment, the application code came to:

| Implementation | Lines |
| --- | --- |
| Temporal | 117, plus a shared 75-line change-feed bridge |
| Restate | 168 |
| DBOS | 120 |
| Inngest | 98 |
| mz-agents | 19, plus 10 shared lines for the reversal action and its undo |

The counts exclude imports, comments, blank lines and docstrings, and measure application code for this one scenario, not total system size. The materialized agent is shorter because it states the condition directly. In the other implementations, the author writes the event handler, the re-check before paying, the withdrawal of the approval, the compensation branch, and the watch after the refund. Each is a path the author has to get right.

We want to be precise about the claim. The gap is large for one class of problem: a decision that must be revised while work is in flight, with effects to withdraw or undo. For waiting on one condition, or reconciling one flag against one row, every system we tried is about the same length. For fixed pipelines and fast agent loops, mz-agents gains nothing. The [comparison suite](../../comparisons/REACTIVITY.md) has every scenario, the infrastructure each system needs, and what we did and didn't run.

The approaches also compose. A materialized agent can commit an action that starts a Temporal workflow, whose progress flows back into Materialize as context for the next decision.

## When it fits, and when it doesn't

mz-agents fits work where:

- **A decision must be revised when its facts change.** A refund reversed when a chargeback opens, or a hold released when a recall lifts.
- **Work starts and stops with the data.** Hold every order while it's on a recall list. A case per row starts when the row appears and ends, with its maintained actions undone, when the row leaves.
- **An entitlement tracks a policy.** Access that follows a subscription through upgrades, pauses and resumes.
- **Effects must not repeat**, and many cases wait a long time. A waiting case is a few rows in the database, with no process, poller or timer service holding it open.

It doesn't fit:

- **Fast agent loops and chat.** Every awaited answer costs a pass through the database. A conversational agent with many quick tool turns is better served by a framework that keeps the conversation in memory.
- **Acting on every transition.** Effects wait out a settle window and act on the value that survives it.
- **A small footprint.** A deployment needs Materialize running all the time, data from each source system, a runtime process and your endpoints.

## Try it

The examples are the best way in. Each one is an agent and a demo that plays scenarios against a scratch database, narrating and checking what happens. The models are deterministic stand-ins, so you don't need any credentials. You need Docker, [uv](https://docs.astral.sh/uv/) and Python 3.13:

```
git clone https://github.com/sjwiesman/mz-agents && cd mz-agents
docker run -d --name mz-agents-dev -p 16875:6875 materialize/materialized:v26.47.0
uv sync
uv run python -m examples.refunds.demo
```

There are seventeen examples, from AR payment sync and dunning to incident triage and trip booking. [`examples/README.md`](../../examples/README.md) says what each one shows. To write your own, start with [Getting started](../guide/getting-started.md), then the [tutorial](../guide/tutorial.md), which builds the refund agent in seven stages, ending with a test of a chargeback that arrives mid-flight.

You can test agents without Materialize at all: `run_step` runs a body in memory with the rows and answers you give it, and `check_stable` checks that an effect, once it happens, doesn't change what the body declares.

## What's next

This is an early preview, and there are real limits. The runtime is a single process per engine with no failover: restarting it loses nothing, but while it's down, nothing runs. Endpoint security, deployment and versioning all need production designs. And the SQL engine favors being inspectable over being fast. A second implementation that runs the engine program directly on differential dataflow is already substantially faster, and points the way to production-level throughput.

The bigger idea is the one in Frank McSherry's [Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md): the machinery that keeps query results current can also run stateful computation. Materialize already takes responsibility for keeping context current. Materialized agents take responsibility for keeping the actions taken on that context current, too.

We're looking for design partners: teams with operational agents on changing data, such as invoice exceptions, order interventions or integrations that sync records between systems, where actions have a window in which they can be revised. If that's you, [get in touch](https://materialize.com/contact/). We'd like to build the first one with you.
