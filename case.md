# Maintaining What an Application Does

Nov 24, 2026 · @Seth

Materialize keeps the results of computations current as their inputs change. An application can read a result and act on it. The input can then change again, leaving the application with an action whose reason has gone away.

We should give developers a way to describe which actions their applications should keep in effect, and take responsibility for following those decisions as the data changes. We'll call these programs **materialized agents**. They extend Materialize's existing role in maintaining live business context into the applications that use it.

There is a prototype in this repository. To explain the product opportunity, we'll build up the execution model from a small example, then consider what changes when a model and a person participate in the decision.

## Start with a warehouse hold

Suppose a company needs to stop shipping orders that contain a recalled product. Its orders and recall records are maintained by other systems, and ingested into Materialize. For this example, each order has one product, and each product has at most one active recall.

We can identify the affected orders with a materialized view:

```sql
CREATE MATERIALIZED VIEW quality.recalled_orders AS
SELECT o.order_id, o.customer_id, r.since::text AS since
FROM sales.orders AS o
JOIN quality.product_recalls AS r ON o.product_id = r.product_id
WHERE o.status = 'open' AND r.active;
```

Materialize maintains this result as orders and recalls change. Introduce a recall, and the affected open orders appear. Lift the recall, and they disappear. Add another order for a recalled product, and that order appears too.

The warehouse also needs to do something. Every order in this view should have a shipment hold, and a hold placed for this reason should be released when the order leaves the view.

A developer could subscribe to the view and translate insertions and deletions into warehouse calls. They would need to record which holds were placed, retry failed calls, and recover after a restart. If a removal arrived while a placement was in flight, they would need to remember to release the hold after it finished. This is already an application with persistent state.

We can give that application a more direct expression. First declare the external operations:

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

These adapters tell the runtime how to place a hold and how to release it. The business key is the order. The `since` argument distinguishes the recall that prompted this particular hold. The idempotency key identifies the individual effect to the target; safe retry behavior must be configured to match what that target supports.

Now connect the view to a workflow:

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

Each row starts an instance of the workflow, called a **case**. The function declares that its hold should be maintained. When the row leaves, the case ends and the runtime releases the hold through its declared undo operation. If the order is recalled again later, a new case places a new hold.

The developer still implements the warehouse calls. The runtime supplies the lifecycle: when to place the hold, when its reason has disappeared, and how to coordinate the placement and release. The [complete example](comparisons/mz_agents/s9_recall_hold.py) also configures retries and the target's idempotency contract.

This is a useful extension of a materialized view. The view maintains the set of affected orders. The workflow maintains the actions associated with that set.

## Return values are data too

The function also returns a value after the hold is confirmed. That value becomes the case's current output, queryable in Materialize through `agents.case_outputs`. Returning does not end the case: it remains live and can run again when its inputs change.

We can build another view over these outputs:

```sql
CREATE MATERIALIZED VIEW quality.held_orders AS
SELECT case_id AS order_id, output ->> 'since' AS recall_since
FROM agents.case_outputs
WHERE workflow = 'recall_holds'
  AND NOT ended
  AND output ->> 'status' = 'held';
```

This view can be joined with warehouse data to show which affected orders have confirmed holds, or used as the cases view for another workflow. As the current outputs change or live cases disappear, downstream views follow those changes too.

An agent can therefore sit in the middle of a larger computation. A model's classification, a person's decision or an external action's result can return to the data model, where SQL combines it with other context and determines the next work. Existing applications can query these results through the same interface they use for other Materialize views.

## Some actions should stay done

The company might also want to notify the customer. Placing the hold and sending the notification can happen in the same decision, but they have different lifecycles.

When a recall is lifted, the shipment should be released. The email has already been delivered. Removing the order from the view should leave that fact alone.

We express the distinction with two operations:

```python
ctx.maintain(hold, Hold(order_id=ctx.key, since=order.since))
ctx.commit(send_email, recall_notice(ctx.key, order))
```

`maintain` declares an action whose continued justification matters. `commit` declares an action that, once sent, should remain a fact. A later decision can withdraw an unsent notification, but it cannot recall an email already delivered.

This distinction also applies over time. A replacement booking may be cancellable until dispatch. Before dispatch, the application should follow changes and cancel a replacement that is no longer needed. After dispatch, it should retain the booking as a completed decision. The runtime supports explicit boundaries at which maintained actions become committed.

Developers must choose these boundaries. An action's reversibility depends on the business process and the external system. What the runtime can take over is the bookkeeping needed to honor that choice.

## Let the decision read more data

So far the view determines whether the hold exists. Many decisions depend on additional context that is easier to express in ordinary code.

For an order-rescue workflow, suppose the intervention should pause whenever a payment dispute opens. Payment state comes from another materialized view, `payments.payment_state`, with one row per order. Materialize keeps this view current as the underlying payment and dispute records change. Bind it to the SDK just as we bound the recalled-orders view:

```python
class Payment(BaseModel):
    open_chargeback: bool

payments = view("payments.payment_state", key="order_id", row=Payment)
```

Inside the workflow, read that view before declaring the intervention's actions:

```python
payment = ctx.get(payments, ctx.key, fields=("open_chargeback",))
if payment.open_chargeback:
    return "payment dispute"

# Continue with the intervention.
```

This read uses the same logical timestamp as every other Materialize read in the run. The order context and the payment state therefore describe one consistent moment, even though they come from different views.

The read also records a dependency on this order's `open_chargeback` value. If the value changes while the case is live, the runtime runs the function again from the top against a new consistent snapshot. A dispute opening takes the branch above; a dispute clearing lets the intervention proceed again. The new run may declare different actions, or omit an action an earlier run maintained. Once the new decision is accepted, an omitted maintained action can be undone.

A pending or failed run does not count as a completed decision to withdraw everything it has not reached. Otherwise waiting for an approval halfway through a function could accidentally remove the actions declared by an earlier run. The runtime retains those obligations until it has a valid decision that replaces them.

This is where the programming model starts to remove substantial work. The developer writes the condition that matters to the business. Reading that condition also establishes the dependency used to reconsider it. There is no separate payment-change handler to write, route to the case, and keep consistent with the decision code.

The dependency can be narrow. Here `fields=("open_chargeback",)` means a change to another payment field does not invalidate this read.

That snapshot covers the data available in Materialize. It does not make independent source systems or an external payment API participate in one transaction. We will return to external writes shortly.

## Add a model and an approval

An order-rescue agent might need to investigate why a parcel is delayed, choose a replacement warehouse, and ask a person to approve an expensive shipment. The workflow now depends on answers that do not exist when it starts.

We can treat each answer as data too.

A model call is a request with a recorded result. When the result is absent, the workflow waits. The runtime calls the tool, records its answer and runs the function again. On that run, the answer is available. An approval works similarly: the function reaches a question for a person, waits, and continues when the recorded answer arrives.

Inside the workflow, a replacement decision could look like this:

```python
plan = await ctx.tool(plan_rescue, order_facts, delay_reason)
decision = await ctx.approval(
    "replacement", show=plan, material=("warehouse", "service"), queue="reships"
)
if decision.outcome != "approved":
    return "replacement declined"
ctx.maintain(book, Booking(order_id=ctx.key, warehouse=plan.warehouse, service=plan.service))
return "replacement requested"
```

Here `plan_rescue` is a tool adapter that calls a model, and `book` is an action adapter with a cancellation operation. The approval identifies which parts of the plan the person is approving. A different warehouse or service requires approval of that new proposal.

The workflow body performs its external I/O through these runtime operations. Its ordinary control flow is a function of the values it reads. A process does not have to remain alive while the case waits for a reviewer.

Now suppose the original parcel recovers while the reviewer is deciding. The data that justified the rescue changes. The next run no longer reaches the approval, so the request leaves the reviewer's queue. If a replacement was already booked and is still maintained, the new decision can withdraw it and trigger its cancellation.

The application author did not write a second version of the rescue logic for the event in which the parcel recovered. The runtime derived the reaction from the decision's dependencies and declarations.

This also gives us a way to control inference costs. Calls are recorded by tool, version and arguments within a case. Reaching the same call with the same inputs reuses its answer. A change that affects a later action can leave the investigation intact. A change to the facts supplied to the model can cause a new question.

The developer has to identify those facts carefully. Passing an entire account record into a prompt makes every included field part of the call's identity. Passing the relevant evidence gives the runtime a better opportunity to reuse work. Explicit steps can also fix a completed decision that should survive subsequent changes.

The result is an agent that can follow every order in flight without asking a model about every incoming update. Materialize does the continuous data maintenance; model calls happen where the program needs new judgment. Compute and retained state still cost money, but the inference bill need not track the carrier's update frequency.

## What is the runtime computing?

The runtime records runs, the values they read, the answers they requested and the actions they declared. These are relations. Much of the control logic is then a computation over those relations.

For example, a run becomes invalid when a value it read differs from the current value. Stripped of finished cases, fixed steps and the other lifecycle rules, that check has this shape:

```sql
-- Simplified relations illustrating the dependency check.
SELECT DISTINCT r.run_id
FROM run_reads AS r
LEFT JOIN current_values AS c ON r.key = c.key
WHERE r.value IS DISTINCT FROM c.value;
```

The result identifies runs that need reconsideration. Joining it to the latest run of each live case determines work the runtime should schedule. Comparing maintained declarations with recorded action state helps determine which effects need to be placed, updated or undone.

The [prototype's actual SQL](src/mz_agents/runtime/sql/views/04_agenda.sql) includes the rules omitted here. It handles new cases, waiting work, fixed decisions and finalization. The point is that the control logic itself is a data workload: the runtime records facts, and maintained views derive what should happen next. An operator can inspect those views to see why a case is due or an action is waiting.

This is closely related to the opportunity described in [Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md). Dataflow can combine changing input with recorded state to compute subsequent state. An agent runtime has that shape: business data, recorded answers and action outcomes inform its next decisions. The prototype expresses the control logic in SQL, and a second implementation runs the engine program directly on differential dataflow.

This gives Materialize an architectural starting point. We already ingest changing data, maintain shared business models and incrementally compute derived state. Materialized agents would use those capabilities to operate applications as well as serve their context.

## External actions have external consequences

A warehouse call is different from a row in a view. Retracting a declaration does not itself retract the shipment hold. The runtime must call the release adapter and record what happened.

Likewise, a timeout does not establish that a request failed. The warehouse may have placed the hold and lost the response. Retrying safely requires a target that recognizes the idempotency key. When the runtime cannot safely determine or retry an outcome, it records the uncertainty for resolution.

There is also time between checking an action's justification and sending it. Data can change in that interval. Maintained actions provide a way to correct an intervention after the runtime learns its reason has gone away, subject to the target's ability to undo it. Committed actions require a business policy that accepts finality.

These boundaries are part of the offering. The developer supplies the policy and adapters; the runtime records dependencies, coordinates action lifecycles and exposes outcomes that need attention. The [guarantees](docs/guide/concepts/guarantees.md) state the assumptions and limits in detail.

## Where durable workflows fit

A durable workflow engine records progress so a program can survive failures and long waits. That is valuable machinery for agents. It can also support every warehouse and order-rescue outcome described here, with the appropriate event delivery and reconciliation code.

The distinction is who supplies that coordination. A workflow author ordinarily connects changes to running work and describes how the process responds. A materialized agent author describes the current decision and its actions, and the runtime derives the reaction from recorded dependencies.

The [comparison suite](comparisons/REACTIVITY.md) implements shared scenarios across several systems. The benefit is largest when decisions are revised while work is in flight. The difference is smaller for a simple wait or a single entitlement flag. A fixed sequence of bookings or a fast conversational loop offers less reason to adopt this model.

The two approaches also compose. A materialized agent can commit an action that starts a Temporal workflow. That workflow carries out a process, and its progress can return to Materialize as context for subsequent decisions. A customer can add this capability around an existing application.

## An application offering built on the data product

The warehouse example began with a view a Materialize customer could already have. Connecting an agent gives that model another use. The same definition of affected orders can serve a support screen, a report and the workflow that places holds.

For existing customers, this is an expansion opportunity. They have connected sources and modeled operational data; application teams can use that investment to automate interventions. Shared models reduce the work each new application must do and give the organization a common definition of the conditions it acts on.

Order rescue, account interventions, incident routing and entitlement management all fit this pattern. Some use models to investigate or choose an action. Others use deterministic rules. In each case the value comes from keeping the application's actions aligned with business state as it changes.

There is also a path for a developer who has never used Materialize. They might arrive needing to build an agent that follows delayed orders and changes course as the carrier does. That application gives them a concrete reason to connect data and define their first views. Once those models exist, they can support adjacent agents, operational APIs and other applications.

This adoption path has a real cost. A new customer must arrange ingestion permissions, model the relevant data and operate an always-running service. The first application must justify that effort. We should pursue applications where changing dependencies already cause substantial engineering work or operational waste, and make the first deployment small enough to evaluate directly.

The relationship to Materialize is reinforcing in both directions. Existing data makes new applications easier to build. A useful application creates demand for more data and more shared models. Materialized agents would give us a new entry point into the same operational data foundation we want customers to grow.

## What to build next

The prototype establishes that the execution model can run on Materialize. Its examples exercise changing case membership, approvals, recorded calls, maintained actions and final decisions. Model and external-service responses are simulated so the runtime behavior can be tested. Production integrations and customer value still need to be established.

We should fund a focused design-partner phase, with both existing customers and teams adopting Materialize for their first agent application. Order exceptions and account interventions are useful starting points: the context changes, people may participate, and actions often have a period in which they can be revised.

Build a complete application with each partner. Measure how long integration takes, how much coordination code it removes, which unnecessary interventions it avoids, and what it costs to operate. Then try to build a second application on the same data model. That tests both the immediate product value and the proposed expansion path.

In parallel, size the work needed for a supported service. The prototype assumes a single runtime and has no failover. Runtime availability, endpoint security, deployment, versioning and operator handling all need a production design. Those are concrete engineering requirements to assess alongside customer demand.

Materialize already takes responsibility for keeping a computation's answer current. The examples here show how much of an application's behavior can be expressed in terms of that answer, recorded decisions and declared actions. Taking responsibility for that behavior would make Materialize useful for more of the operational work its customers need to do.
