# The Case for Materialized Agents

Materialize should offer **materialized agents**: durable programs that keep their actions aligned with changing business data. Today, Materialize keeps the context applications read current. Materialized agents would extend that capability to the actions applications take.

This creates two opportunities. Existing customers could use the sources and business models they already maintain in Materialize to automate more operational work. New customers could adopt Materialize to build a specific agent, then use the same data foundation for additional agents, APIs and applications. Each application gives customers another reason to bring operational data into Materialize; each new source makes more applications possible.

The prototype in this repository demonstrates the execution model. We should take it into a focused design-partner program, starting with applications whose decisions must change as the business changes. The next step is to establish that the coordination we remove is valuable enough to buy, and that the offering can both expand existing accounts and bring new developers to Materialize.

## An action outlives its context

Consider an agent that rescues late orders. A carrier reports a delay. The agent investigates, reserves stock at a closer warehouse, books a replacement shipment and tells the customer what to expect.

Two hours later, the original parcel recovers. The replacement is no longer needed. Someone must release the stock, cancel the booking and remove the note from the order. If the replacement has already dispatched, someone must recognize that those actions have become final.

The model's initial decision may have been reasonable. Every tool call may have succeeded. The business still ends up with an unnecessary shipment unless the application keeps following the facts behind the decision.

Developers handle this with change feeds, event routing, polling, approval queues, re-checks and compensation logic. They decide which changes matter, find the affected work, distinguish pending actions from completed ones, and work out what to undo. Every new dependency adds another path to maintain and test.

Agents make this problem more common. They can investigate more cases and propose more interventions, but each intervention creates work that must remain appropriate while people, data and external systems move on. The opportunity for Materialize is to own that coordination.

## Decisions maintained over live data

A materialized view keeps a query's result current as its inputs change. A materialized agent applies that idea to the actions a program declares should be in effect.

The developer writes an ordinary function that reads business context, optionally calls a model or asks for approval, and declares actions. The runtime records its dependencies and results. When relevant data changes, it re-evaluates the decision and reconciles the actions with the new result.

Actions have two lifecycles:

- **Maintain:** keep this action in effect while the decision calls for it. When the decision changes, update it or undo it through the adapter the developer supplies. A stock reservation or a warehouse hold belongs here.
- **Commit:** carry out this action as a permanent decision. Later changes do not cause the runtime to undo it. Sending a customer email belongs here. A maintained action can also become committed at an explicit boundary, such as dispatch.

A recall hold illustrates the model. Start with a materialized view joining open orders to the current recall status of their products:

```sql
CREATE MATERIALIZED VIEW quality.recalled_orders AS
SELECT o.order_id, o.customer_id, r.since::text AS since
FROM sales.orders AS o
JOIN quality.product_recalls AS r ON o.product_id = r.product_id
WHERE o.status = 'open' AND r.active;
```

Bind that view to the SDK, using `order_id` to identify each case:

```python
class Recalled(BaseModel):
    customer_id: str
    since: str

recalled_orders = view("quality.recalled_orders", key="order_id", row=Recalled)
holds = Workflow("recall_holds", cases=recalled_orders)

@holds.run
async def hold_order(ctx, order):
    await ctx.maintain(hold, Hold(order_id=ctx.key, since=order.since))

endpoint = Endpoint([holds], actions=[hold, release], views=[recalled_orders])
```

Materialize keeps the join current as orders and recalls change. A row entering the view starts a case and places its hold. Lifting a recall removes its affected rows, ending those cases and releasing their holds. The developer supplies the warehouse adapter and declares `release` as the hold's undo operation once; no additional arrival, departure or cleanup handlers are required. The [full example](comparisons/mz_agents/s9_recall_hold.py) includes those adapters and a committed customer notification.

The same model accommodates a longer investigation. Recorded model answers are reused when the same call is reached with the same inputs. Decisions can remain live while an approval is pending, and explicit steps can preserve results that should become fixed. Developers choose which parts of the application must follow changing data and which should retain a decision already made.

## What customers gain

The initial fit is operational work that depends on data owned by other systems, waits for people or external events, and must revise its actions as conditions change.

| Application | What changes | Customer value | Coordination the runtime supplies |
| --- | --- | --- | --- |
| **Late-order rescue** | The original parcel recovers, or its delay is reclassified | Avoid unnecessary replacement shipments and release inventory for other orders | Reconsider the rescue plan, withdraw maintained bookings and reservations, and preserve committed notifications |
| **Refund approval** | A chargeback opens while a reviewer is deciding | Remove obsolete approval work and prevent a refund from proceeding on an invalidated decision | Withdraw the pending request and reconsider the remedy as payment state changes |
| **Entitlements** | A customer pauses, resumes or changes plan | Keep access aligned with the customer's current entitlement | Grant, update or revoke access through declared adapters |

The refund scenario can also maintain a reversible remedy after approval, provided the target system supports reversal. The runtime handles its lifecycle; the application defines the business policy and the integration's capabilities.

These applications offer three forms of value. They reduce the time engineers spend building coordination around business logic. They reduce operational waste from interventions that are no longer needed. And they let a business monitor a broad population of orders, accounts or incidents while reserving model calls for decisions that need them.

That last point matters to the economics of agents. Continuously watching data does not have to mean continuously asking a model. Materialize maintains the context and identifies relevant changes; the runtime reuses recorded answers where their inputs and the program's retention rules permit it. Database compute and retained state still have costs, but inference need not grow with every incoming update.

Entitlements demonstrate that the foundation is useful without a model. Agents are a compelling entry point into a broader class of operational automation: decisions whose actions should follow live business state.

## Differentiation: the runtime owns the reaction

Durable execution makes long-running programs recoverable. It records progress so work can survive crashes, deployments and long waits. Materialized agents need that foundation too.

The additional capability is deriving the lifecycle of actions from the data the decision read. With a conventional durable workflow, the developer wires changes into the process and writes its response. With a materialized agent, the runtime tracks those dependencies and reconciles the declared actions.

Both approaches can produce the same business outcome. The difference is how much coordination the application author must supply.

| Responsibility | Application built on durable execution | Materialized agent |
| --- | --- | --- |
| Identify affected work when business data changes | Connect change events to workflow instances | Track reads of modeled data and schedule affected cases |
| Reconsider a pending approval | Write the event handler and withdrawal logic | Withdraw a request when the current decision no longer reaches it |
| Remove an action that is no longer warranted | Write the compensation branch and its lifecycle bookkeeping | Invoke the declared undo when a maintained action loses its reason |
| Preserve expensive work | Record results and define reuse rules | Reuse recorded calls by their inputs and preserve explicitly fixed steps |
| Explain the runtime's next action | Inspect workflow state, history and integration logic | Query the relations describing dependencies, pending work and action state |

Materialize makes this combination practical. A tracked read both obtains a value and establishes the dependency used to reconsider the decision. The application does not separately register a listener and hope no update falls between the read and registration. Reads through Materialize use a consistent logical snapshot, and dependencies can be restricted to the fields a decision actually needs.

The advantage grows with the number of dependencies, changing conditions and reversible actions. The [comparison suite](comparisons/REACTIVITY.md) shows this most clearly in decisions revised while work is in flight. It also shows where the advantage is small: waiting on one condition or reconciling one boolean can be straightforward in several systems. Our product should target applications where the accumulated coordination is the problem.

There is a natural integration with existing durable engines. A materialized agent can commit an action that starts a Temporal workflow; that workflow's progress can flow back into Materialize as context. The agent determines whether an intervention is warranted, and the workflow carries out the process. Customers can adopt the capability around work they already run.

## Why this belongs in Materialize

Materialize already does much of the work an application needs before it can act: ingest changes from operational systems, join them into business objects, maintain derived results and serve consistent context. Materialized agents would put that foundation to use throughout an application's lifecycle.

The connection to our core capabilities is direct:

- **Live models determine which work exists.** A view can identify every late order, at-risk account or affected shipment. As membership changes, cases begin and end.
- **Incremental computation keeps shared context current.** Many agents can use the same customer, order or payment model instead of each assembling and polling its own copy.
- **Logical time makes decisions explainable.** Reads within a run use one Materialize snapshot. Recorded inputs and action state provide a basis for understanding why the runtime reconsidered a decision.
- **SQL makes the control state inspectable.** In the prototype, which cases are due, which actions may be sent and which must be undone are relations that can be queried.

This is an application of the structure we already provide for changing data. It gives that structure a larger role in the customer's operational systems. The [Control discussion](https://docs.google.com/document/d/1Oq3WMe5mK1KXWrceIzYBXrPPQGa1GaWaMAWFoO9Sh5s/edit) describes the broader opportunity: Materialize can take responsibility for repeated work that customers currently coordinate themselves. Continual tasks extend what customers can express within the data platform; materialized agents extend that control through adapters into external systems.

Our ingestion, modeling and incremental execution capabilities give us a substantial head start. The prototype demonstrates that agent control state can itself be expressed as a Materialize workload. Building a supported offering still requires a managed runtime and operational tooling, but it builds on the core product and increases the value of using it.

## Two paths to adoption

### Existing customers: more value from the same data

A customer already using Materialize has done much of the foundational work: connecting sources, resolving identities and defining business models. Materialized agents would let application teams use those models to automate interventions.

For example, a late-order view could serve a customer support screen and drive the rescue agent. An account-health model could support a dashboard and maintain intervention tasks. Both applications use the same definitions and benefit from improvements to the same data model.

This creates an expansion path from serving context to operating applications. More teams can use Materialize, more business processes can depend on it, and an existing investment in data becomes useful for additional work. Design partners should establish which opportunities customers would fund and how much integration effort the shared foundation actually saves.

### New customers: an application worth adopting Materialize for

A developer may arrive with a concrete requirement: build an agent that follows every delayed order and changes course when the carrier does. That application can make the need for Materialize immediately understandable.

The first deployment should require a bounded set of sources and views, an SDK function, and adapters for the actions it takes. Once connected, those sources and models can support adjacent agents, operational APIs and other applications. Materialized agents give developers a reason to reach for Materialize at the beginning of a project, with a path to broader adoption as their needs grow.

This path has a higher initial hurdle than expansion within an existing account. Ingestion permissions, data modeling and an always-running service must be justified by the first application. We should target work whose changing dependencies already require substantial engineering or cause meaningful operational waste. Fast setup and clear operating costs are part of the product we need to validate.

The two paths reinforce each other: a useful data model makes agents easier to build, and a valuable agent creates demand for a richer data model.

## Why now

Long-running agents are creating demand for infrastructure that can preserve progress through failures, approvals and external calls. Temporal's [2026 funding announcement](https://temporal.io/blog/temporal-raises-usd550m-series-e-at-usd12-55b-valuation-ai) describes this shift in customer workloads, and [Vercel Workflows](https://vercel.com/docs/workflows) brings durable execution into an application platform.

That demand creates an opening for a distinct promise: keep an agent's maintained actions aligned with the live business conditions that warrant them. Materialize has the data foundation for that promise, and the prototype gives us a concrete way to demonstrate it. Customer validation should now determine where this distinction is valuable enough to drive adoption.

## What the prototype establishes

The repository contains an SDK, a runtime and runnable examples. The SQL implementation represents execution history, dependencies and action state in tables and derives scheduling and action decisions through views. It demonstrates how this capability can run on Materialize and remain inspectable with SQL.

The examples exercise changing case membership, approvals, maintained and committed actions, recorded model calls, and updates to decisions already in flight. Model and external-service responses are simulated so scenarios can be controlled and asserted. These demonstrate runtime behavior; they do not establish the quality of a production model's decisions or the reliability of a real warehouse or payment integration.

The [comparison suite](comparisons/README.md) implements shared scenarios in Temporal, Restate, DBOS and mz-agents, with additional reactive examples in Inngest. It documents the infrastructure each route needs and distinguishes executed tests from outcomes reasoned from code and documentation. This provides evidence about the coordination the programming model removes.

A second implementation runs the engine program directly on differential dataflow. It provides a path to investigate performance closer to the underlying execution engine. The product decision should rely on reproducible measurements of representative workloads, including retained state, inference reuse, ingestion latency and external-action handling.

The [guarantees](docs/guide/concepts/guarantees.md) also define the boundaries. A consistent database snapshot does not make external services one transaction. Changes can arrive after an action is checked, undo can fail, and safe retries depend on the target's idempotency contract. The runtime records uncertain outcomes for resolution. The current prototype assumes one runtime and has no failover; a supported service needs to address that availability gap.

## The next investment

We should fund a focused design-partner phase around decisions that revise while in flight. Order exceptions and account interventions are promising starting points because they combine changing context, human judgment and actions with a useful reversible period.

Recruit both existing Materialize customers and teams that would adopt Materialize for their first agent application. Build one complete application with each partner, including real sources, model calls where useful, action adapters and operator handling. Measure time to first working application, coordination code removed, unnecessary interventions avoided, model-call reuse and total operating cost. Test whether the resulting data model supports a second application.

In parallel, scope the production service around the gaps these applications expose: runtime availability and recovery, secure endpoint execution, deployment and versioning, visibility into actions and approvals, and resolution of failed or uncertain effects. We should size that work explicitly before committing to a general release.

The decision to expand should rest on three findings: customers will pay for the application value, the runtime removes meaningful engineering work after integration costs are counted, and adoption increases the usefulness of Materialize's shared data foundation. A first deployment that leads naturally to a second application would be especially strong evidence.

Materialized agents would give Materialize responsibility for more of the work customers want their computers to do. We already maintain the data that tells an application what is happening. This offering would let us help maintain what the application should do about it.
