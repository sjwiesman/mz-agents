# Materialized Agents

Materialize keeps a computation's output up to date as its input changes. That's the whole job when the output is what you want: a dashboard, an API, a feature. But applications don't stop at reading results. They act on them. They hold a shipment, pause a payment, book a replacement courier. Then the inputs change again and the reason goes away: the recall is lifted, the missing goods arrive, the original parcel turns up. The hold, the paused payment and the courier are all still there.

Someone has to notice, and today that burden is place on the application author.

The usual tool for writing that code is durable execution, in engines like Temporal, Restate and DBOS. A durable workflow records its progress as it goes, so it can survive crashes, retry failed calls, and wait days for a person to approve something. That solves a real problem: the program finishes what it started. It doesn't tell the program when what it started stopped being a good idea. A courier booking can survive every crash perfectly and still be wrong once the original parcel arrives. Durable execution keeps a program alive. Keeping its actions justified is a different job, and the application still does it by hand.

We think Materialize should take on that second job. Developers declare which actions should be in effect, and the runtime keeps them in line with the data: it places them when a decision calls for them, revises them when inputs change, and undoes them when their reason disappears. We call these programs **materialized agents**.

The prototype runs agents built with LangChain, the OpenAI Agents SDK and MCP tools. Developers keep their frameworks and tools. Materialize supplies the live business context and keeps the actions aligned with it.

## Start with a warehouse hold

A company needs to stop shipping orders that contain a recalled product. Orders and recalls live in other systems and are ingested into Materialize. To keep the example small, each order has one product and each product has at most one active recall.

A materialized view finds the affected orders:

```sql
CREATE MATERIALIZED VIEW quality.recalled_orders AS
SELECT o.order_id, o.customer_id, r.since::text AS since
FROM sales.orders AS o
JOIN quality.product_recalls AS r ON o.product_id = r.product_id
WHERE o.status = 'open' AND r.active;
```

Every order in this view needs a shipment hold, and the hold should come off when the order leaves the view.

Today a developer would subscribe to the view and turn inserts and deletes into warehouse calls. A durable workflow engine would handle retries and restarts, but the developer would still route each change to the right workflow, start one for each new order, and release the hold when the order leaves, including when the removal arrives while the hold is still being placed.

With materialized agents, the developer declares the warehouse operations once:

```python
class Hold(BaseModel):
    order_id: str
    since: str

@action("warehouse.release", key=("order_id",))
async def release(args: Hold, idempotency_key: str):
    await warehouse.release(args.order_id, idempotency_key)

@action("warehouse.hold", key=("order_id",), undo=release)
async def hold(args: Hold, idempotency_key: str):
    await warehouse.hold(args.order_id, idempotency_key)
```

Each adapter says how to perform one operation, and `hold` names `release` as its undo. The business key is the order. `since` identifies which recall prompted the hold. The idempotency key identifies each individual call to the warehouse, which must be configured to retry safely.

Then the workflow:

```python
class Recalled(BaseModel):
    customer_id: str
    since: str

recalled_orders = view("quality.recalled_orders", key="order_id", row=Recalled)
holds = Workflow("recall_holds", cases=recalled_orders)

@holds.run
async def hold_order(ctx, order):
    await ctx.maintain(hold, Hold(order_id=ctx.key, since=order.since))
    return {"status": "held", "since": order.since}

endpoint = Endpoint([holds], actions=[hold, release], views=[recalled_orders])
```

Each row in the view starts a **case**, one running instance of the workflow. The case declares that a hold should be maintained. When the row leaves the view, the case ends and the runtime calls `release`. If the order is recalled again later, a new case places a new hold.

The developer wrote the warehouse calls. They did not write start, change or withdrawal handlers; the runtime derives all three from the declaration. The [complete example](comparisons/mz_agents/s9_recall_hold.py) also configures retries and the warehouse's idempotency contract.

The view maintains the set of affected orders. The workflow maintains the actions that go with it.

## Return values are data too

The function returns a value once the hold is confirmed. That value becomes the case's current output, queryable in SQL through `agents.case_outputs`. Returning doesn't end the case. It stays live and runs again when its inputs change.

So outputs can feed more views:

```sql
CREATE MATERIALIZED VIEW quality.held_orders AS
SELECT case_id AS order_id, output ->> 'since' AS recall_since
FROM agents.case_outputs
WHERE workflow = 'recall_holds'
  AND NOT ended
  AND output ->> 'status' = 'held';
```

Join this with warehouse data to see which affected orders have confirmed holds, or use it as the input to another workflow. As outputs change and cases end, everything downstream follows.

This puts agents in the middle of a computation instead of at the end of one. A model's classification, a person's approval or an external action's result flows back into the data model, where SQL combines it with orders, payments and recalls to decide what happens next. Other workflow engines expose results too, but getting them into the next decision is the application's job, with a routing path for every workflow and source that contributes. Here Materialize maintains the join, the runtime tracks what each decision read, and existing applications query the results like any other view.

## Some actions should stay done

The company also wants to email the customer. The hold and the email come from the same decision but have different lifecycles. When the recall lifts, the hold should be released. The email has been delivered and should stay delivered.

Two operations express the difference:

```python
ctx.maintain(hold, Hold(order_id=ctx.key, since=order.since))
ctx.commit(send_email, recall_notice(ctx.key, order))
```

`maintain` declares an action that stays in effect only while the decision still calls for it. `commit` declares an action that becomes permanent once sent. A later decision can withdraw an email that hasn't gone out yet, but not one already delivered.

An action can also move from one to the other. A replacement courier booking can be cancelled until dispatch. Before dispatch, the application should cancel it if it is no longer needed; after dispatch, it is done. Developers mark the point where a maintained action becomes committed.

Where that point sits depends on the business process and the external system, so the developer chooses it. The runtime does the bookkeeping. In a durable workflow, compensation logic makes the same warehouse and email calls, but the author also decides when compensation runs and which completed actions it covers. Here the declared undo and the maintained-or-committed status carry that information, so adding another maintained action means adding an adapter and a declaration, and its withdrawal follows the same rule.

## Let the decision read more data

So far the view alone decides whether the hold exists. Real decisions usually need more context, and that context is often easier to express in code than in SQL.

Take an order-rescue workflow that should pause whenever a payment dispute opens. Payment state lives in another materialized view, `payments.payment_state`, with one row per order. Bind it the same way:

```python
class Payment(BaseModel):
    open_chargeback: bool

payments = view("payments.payment_state", key="order_id", row=Payment)
```

and read it in the workflow before declaring any actions:

```python
payment = ctx.get(payments, ctx.key, fields=("open_chargeback",))
if payment.open_chargeback:
    return "payment dispute"

# Continue with the intervention.
```

Every Materialize read in a run happens at the same logical timestamp, so the order and its payment state describe the same moment even though they come from different views.

The read also records a dependency on this order's `open_chargeback` value. If that value changes while the case is live, the runtime reruns the function from the top against a fresh snapshot. A dispute opening takes the early return; a dispute clearing lets the intervention proceed. The new run may declare different actions or drop one an earlier run maintained, and once the new decision is accepted, the dropped action is undone. The dependency is only as wide as the read: with `fields=("open_chargeback",)`, changes to other payment fields don't trigger a rerun.

In a durable workflow, this one condition takes real work. A change feed can deliver payment updates, but the application has to map each update to the affected workflows, make them reconsider, and coordinate with any approval or action already in flight. It also has to close the gap between reading the initial value and subscribing to changes, or miss an update that lands in between. Here the read itself registers the dependency at the snapshot's timestamp, so the runtime catches changes made while the function was still running. There is no separate payment-change handler to keep in sync with the decision code.

The snapshot covers data in Materialize. It does not make independent source systems or an external payment API transactional. External writes have their own limits, covered at the end.

## Bring an agent framework and its tools

The hold follows a fixed rule. Operational agents also investigate, choose a remedy, ask a person to approve it and use tools to carry it out. The prototype includes three:

| Example | What the agent does | What happens when the business changes |
| --- | --- | --- |
| [LangChain invoice agent](examples/langchain_invoices/app.py) | Uses `create_agent` to compare an invoice with its purchase order and goods receipts, hold payment, and request approval before emailing the vendor | When missing goods arrive, the agent reconsiders and the payment hold is released. The vendor email stays sent |
| [OpenAI Agents SDK payables agent](examples/payables/app.py) | Uses function tools, approvals and a fraud-desk handoff to pay, hold or escalate invoices | New receipts or verified bank details change the decision. A scheduled payment can be withdrawn, a hold released, or a fraud handoff taken back |
| [MCP helpdesk agent](examples/mcp_helpdesk/app.py) | Uses a helpdesk's MCP tools to read customer context, maintain a ticket and message the customer | Escalation updates the ticket's priority. Delivery closes the ticket. The message remains committed |

In the LangChain example, a vendor bills for more goods than have arrived, so the agent holds payment and asks for a credit note. Later the missing goods arrive. The hold was the right call, and now it isn't. Because the agent read the receipts view, the new receipt makes it reconsider. Its new decision doesn't maintain the hold, and the runtime calls the declared release.

Developers write tools in each framework's own style and route reads and effects through the runtime. The framework runs the model interaction. Materialize supplies consistent context, decides when a decision needs reconsidering and manages the resulting actions. Approvals wait without holding a process open, and are withdrawn if the decision no longer reaches them. In the MCP example the tools come from a real MCP server: reads are recorded, and writes go through action adapters that supply business identity, retry behavior and the maintained/committed distinction. The adapter knows how to update or close a ticket; the runtime decides when to.

The runtime records each model turn, not just the agent run as a whole. On a rerun, unchanged calls reuse their answers, and new inference starts at the first turn whose input changed. A later action can change without repeating an unaffected investigation, and explicit steps can pin a decision that should survive later changes. Durable engines also preserve completed model work. The difference is pairing that with targeted reconsideration, so an agent can follow every open invoice or order without calling a model on every update.

These examples use the real framework SDKs and a local MCP server, with stand-ins for model responses and downstream systems. They show the runtime behavior around agents. Production models and real integrations are part of customer validation.

## Which work becomes simpler

A durable engine can handle every scenario above: following a changing set of orders, reading consistent payment context, preserving an investigation, withdrawing a stale approval, cancelling a booking whose reason went away. The question is how much coordination the application has to write.

Delivering change events is only part of it. The application still has to know which decisions depend on each event and how their actions should change. Materialized agents connect the whole chain: reads establish dependencies, changed dependencies trigger a new decision, and changed declarations drive the actions. That end-to-end chain is the differentiator.

We wrote the same scenarios in Temporal, Restate, DBOS and mz-agents, plus reactive examples in Inngest, against shared simulated services. The [comparison suite](comparisons/REACTIVITY.md) gives each system a route for receiving data changes and records the infrastructure it needs. For a refund that must react to a chargeback before approval, during payment or after payment, the application code comes to:

| Implementation | Lines in the chargeback comparison |
| --- | --- |
| Temporal | 117, plus a shared 75-line change-feed bridge |
| Restate | 168 |
| DBOS | 120 |
| Inngest | 98 |
| Materialized agent | 19, plus 10 shared lines defining the reversal action and its undo binding |

Counts exclude imports, comments, blank lines and docstrings; other shared helpers and framework setup are documented separately. They measure application code for this scenario, not total system size. Materialize also needs ingestion and a running cluster.

The materialized agent is shorter because it states the condition directly: if a chargeback is open, don't maintain the refund. The runtime handles reconsideration, withdraws the approval and calls the declared reversal. In the other implementations, the author writes the event handler, the re-checks around payment, the compensation branch and the continued watch. Each one is a path the author has to get right.

The race tests show what happens when one goes wrong. In the DBOS trigger integration we tested, a transaction spanning workflow startup could deliver no notification and leave the workflow reading the old value, so the refund stood with a chargeback open. That is a flaw in the integration route we tested, not a limit on what DBOS can express. In our runtime the tracked read keeps the dependency live, so a later change invalidates the decision and schedules a rerun.

The suite separates executed tests from outcomes reasoned from code: we ran the reactive scenarios on mz-agents, Temporal and DBOS, but did not run Restate or Inngest against their servers. The evidence supports a specific claim. When decisions must be revised while work is in flight, materialized agents need less application coordination and leave fewer reactions for an author to miss. Waiting on one condition or reconciling one flag is simple in several systems.

That points to a specific workload: changing dependencies, work worth preserving, and actions that stay revisable for a while. A fixed sequence of bookings gets what it needs from durable execution. A fast conversational loop has little reason to adopt the dataflow model. The case for materialized agents grows with the number of dependencies and reversible interventions.

The approaches also compose. A materialized agent can commit an action that starts a Temporal workflow, whose progress flows back into Materialize as context for later decisions. Customers can add this around an application they already run.

## Crane already builds this coordination by hand

Crane uses Materialize as a change feed and lookup service for system integrations. A Kafka sink tells a consumer that a payment changed. The consumer calls an API that queries a separate view for the full payment record, which feeds its accounting integration.

Several times, the lookup came back empty for a key the notification had just named. Checked later, the record was there. The sink emitted the change at logical time `t`, but the query read an earlier snapshot. A shared upstream dataflow and strict serializability did not give the ordering between notification and lookup that the application expected.

Carrying the notification's timestamp into an `AS OF AT LEAST` query fixes it. Crane confirmed the fix works, but found threading the timestamp through every consumer hard. The sink-frontier query enhancement we are building for them addresses that within their current architecture.

A materialized agent removes this race instead of patching it. The payment view determines which cases exist, and the runtime supplies a consistent snapshot and tracks the decision's dependencies. There is no separate notification and lookup to keep in step. External writes still have the limits covered at the end.

The [AR payment example](examples/ar_sync/app.py) models the rest of the integration. It reads a payment with its invoice applications and maintains the posting in the accounting system. Corrections update the posting, reversals void it, and period close commits it, after which changes require an adjusting entry. No model is involved.

Crane doesn't run this; it is a proposed application to their workload. It shows that the capability serving new agent applications also fixes an integration problem an existing customer has today.

## An application offering built on the data product

The warehouse example started from a view a Materialize customer could already have. The same definition of affected orders can serve a support screen, a report and the workflow that places holds.

For existing customers, that is expansion. They have already connected sources and modeled operational data. Application teams can build automated interventions on that investment, and shared models give the organization one definition of the conditions it acts on.

We have an internal candidate too. The [cloud-environments example](examples/cloud_environments/app.py) models our own environment lifecycle: maintain resource limits from the current plan, suspend an expired trial, resume it when extended, and finalize deletion when appropriate. Billing or trial changes update the actions the runtime maintains. The example uses deterministic rules today. A fleet-management agent could add investigation and recommendations on the same live model, with approvals and explicit boundaries around its actions, and we could evaluate it on our own fleet.

New developers have a way in as well. Someone building an agent that follows delayed orders and changes course with the carrier has a concrete reason to connect data and define their first views. Once those views exist, they support the next agent, an operational API or another application.

That path isn't cheap. A new customer has to arrange ingestion permissions, model the data and run an always-on service, and the first application has to justify that. We should target applications where changing dependencies already cost real engineering time or operational waste, and keep the first deployment small enough to evaluate directly.

Each direction feeds the other. Existing data makes new applications easier to build, and useful applications create demand for more data and more shared models. Materialized agents are a new entry point into the same data foundation we already want customers to grow.

## Built on what Materialize already does

The prototype establishes two things.

1. It runs on Materialize today. The SQL implementation defines the runtime's decisions as views over recorded execution state, using the same incremental maintenance we already sell. Every example above runs on it. Materialized agents apply capabilities we already support, plus an SDK and runtime that connect them to application code and external actions.

2. It can be made fast. The SQL implementation is not. A second implementation, DDIR, runs the engine program directly on differential dataflow and reaches substantially higher throughput. Together they show that the model fits Materialize and that running closer to the dataflow is a path to product-level performance.

This is the opportunity described in [Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md): the machinery that maintains changing query results can also run stateful computation. Our ingestion, shared business models and incremental execution can operate applications, not just serve their context.

External systems keep their own boundaries. Developers write action adapters and decide what can be reversed, and safe retries depend on each target's idempotency contract. The runtime coordinates actions and records uncertain outcomes for resolution. The [guarantees](docs/guide/concepts/guarantees.md) spell out these limits.

## What to build next

We have a concrete product to put in front of customers: agents on existing frameworks and tools, an AR integration shaped by Crane's problem, and a cloud-management application we could use ourselves. The next step is to prove value with production models, real integrations and real operational work.

We should fund a focused design-partner phase with existing customers and with teams adopting Materialize for their first agent application. Invoice exceptions and order interventions are good starting points: the context changes, people may participate, and actions often have a window in which they can be revised. Alongside them, validate AR synchronization with an integration team and run the cloud lifecycle as an internal trial.

Build one complete application with each partner, and measure integration time, coordination code removed, unnecessary interventions avoided and operating cost. Then build a second application on the same data model. That tests both the product value and the expansion path.

In parallel, size the work for a supported service. The prototype runs a single runtime with no failover. Availability, endpoint security, deployment, versioning and operator handling all need production designs, and we should cost them alongside customer demand.

Materialize already takes responsibility for keeping an answer current. These examples show how much of an application's behavior can be written in terms of that answer, recorded decisions and declared actions. Taking responsibility for that behavior too would put Materialize under more of the operational work our customers do.
