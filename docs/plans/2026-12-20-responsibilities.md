# What should survive an agent run?

December 20, 2026 · [Experiments, measurements and limitations](../../research/responsibilities/README.md) · [Earlier harness proposal](2026-12-20-ambient-agents.md) · [Loop proposal](2026-12-20-loop-api.md)

The [December 21 implementation](../../research/harness/README.md) exercises the five layers in an on-call desk, a travel manager and a warehouse. It uses in-memory settlement and leaves durable recovery for separate work.

**Build an agent that can answer “what are you still responsible for?”** A travel manager owes the traveler an arrival by a deadline. A booking is one attempt. If the flight disappears, the agent still owes an answer. If the traveler withdraws permission to spend, the agent still owes an account of any outstanding charges.

I would make this a pattern over existing workflows first. Give each responsibility a stable business key, a desired outcome, a scope, a way to tell whether the outcome holds, and explicit conditions for giving up or handing off. Keep the model and the bounded loop replaceable. The most important new runtime capability is durable settlement of operations that outlive their caller.

[Cohen and Levesque](https://www.sri.com/publication/persistence-intention-and-commitment/) ask under what conditions an agent can drop a goal. In a system that acts for people, there is a second question. Who owns the consequences of an earlier attempt after that goal disappears?

## One trace that changes the API

The [travel replay](../../research/responsibilities/audit.py) has three separate lifetimes.

| Hour | What changed | What remains true |
| ---: | --- | --- |
| 0 | Buy a nonstop ticket for 195 | The traveler still needs to arrive. The unconfirmed purchase ties up money. |
| 1 | The grant disappears while the receipt is missing | No further purchase is allowed. Someone still has to learn what happened. |
| 3 | A ticket is confirmed | The original purchase counts even though its grant has gone. |
| 60–63 | The carrier cancels. A refund settles after spending permission is withdrawn again. | The traveler has 420 available. The goal is open and the replacement needs permission. |
| 76 | A new grant arrives | An eligible replacement costs 361. The refund at hour 63 backs the purchase. |
| 210 | The goal is scored | With the renewed grant the traveler arrives. Remove that one event and the traveler misses the trip. Both histories settle the refund. |

The experiment assumes continuing authority to reconcile and request a refund. A product must specify who can do each of those things. A grant to buy need not authorize cancellation or disclosure to a new recipient.

A single status field such as `done` cannot describe this. The **goal** may be open, satisfied, infeasible or withdrawn. A **proposal** is current only while its evidence and authority hold. An **operation** can be unresolved, confirmed or definitively absent. A delivered effect stays in history after its proposal vanishes. An undo is another operation with its own authority and receipt.

## The smallest authoring model I would try

This is a proposed interface. The [runnable version](../../research/responsibilities/installed.py) uses ordinary workflow rows and typed application decisions. The layers below can be tried independently.

```python
# One typed decision, usable as a helper or inside a bounded investigation.
interpret = judgment(task=TravelRequest, output=Constraints, model=small_model)

@app.workflow(over=trips, reads=[grants, offers, bookings], calls=[interpret])
async def plan(ctx: Ctx, trip: Trip) -> TripStatus:
    actual = ctx.rows(bookings).get(trip.id)
    if actual and actual.unresolved:
        return Reconciling(actual.operation)
    if actual and actual.arrived:
        return Arrived(actual.receipt)
    if actual and actual.cancelled:
        return RefundDue(actual.receipt)
    if actual and actual.ticket:
        return Watching(actual.ticket)

    grant = ctx.rows(grants).get(trip.id)
    if not grant or not grant.covers(trip):
        return NeedsPermission(trip.id)
    constraints = await ctx.compute(interpret, trip.request)
    if constraints.ambiguous:
        return NeedsClarification(trip.id)
    return select(trip, constraints, ctx.rows(offers), grant)

# Only a current proposal enters admission. Admission checks all competing
# claims together. Settlement has a separate durable owner.
purchases = admit(plan.proposals, against=[grants, offers, balances])
settle(purchases, via=carrier, key=booking_operation, reconcile=lookup_booking)
```

`select` may return no option, a request for review or several acceptable alternatives. The application decides whether a deadline is hard and who can choose a more expensive plan. `admit` and `settle` describe contracts to prototype. The example leaves their implementation open. The application must also route refunds and fund them independently.

* **Computation.** A model call, a hand-coded rule and an investigation can all return a typed value. Use `Continue[State] | Stop[Result]` for a bounded sequence where the next question depends on the last answer. A fresh input can revise the result of a completed computation.
* **Responsibility.** A keyed workflow reads the evidence that matters now. It returns a visible answer, including what it is waiting for. A timer, a watch or a child can be another workflow. For an ongoing duty like service health, recovery ends an incident while monitoring continues.
* **Admission.** The owner of scarce capacity admits the whole set of promises. A decision carries the exact terms, evidence versions, active grant and resource claims. Recheck before an external send. No caller gets to convert `unknown` into `failed`.
* **Settlement.** Reserve the stable operation key before dispatch. A retry of an uncertain booking uses the original key. A genuinely new ticket after confirmed cancellation has its own key. Preserve the charged budget and operation through edits, model changes and worker loss. Provide an exception queue when the external system cannot answer.
* **Explanation.** Record which answer changed, the versions that justified it, who authorized it, what was charged and what is still unknown. Branch from a recorded cut with a simulated provider. Never replay a real send in order to explain it.

## What the studies answer

| Question | Recommendation | Evidence and remaining risk |
| --- | --- | --- |
| Should a responsibility be a runtime primitive? | Start with a keyed goal row and a separate operation journal. | Five policies ran under the current SDK at sampled times. Worker replacement failed. A richer loop cannot supply recovery. |
| Can agents program their own future? | Allow a model to propose a bounded watch and draft. An independent supervisor grants the source, tools, budget and lifetime. | Eight requests yielded five accepted programs, two rejected programs and one abstention. A wrong comparator passed its own test. The supervisor used hand-written task contracts. |
| What should memory mean? | Keep history, evidence, current beliefs, commitments and experience distinct. | A stale preference caused 254 unwanted pages with last-arrival wins. Explicit epochs worked here. Conflicting authoritative users remain open. |
| Can many agents coordinate locally? | Let each scarce resource have one decision owner. Declare how to value waiting. | Both negotiated policies filled 20,400 orders. One left 259 buyers empty all month. Cross-supplier bundles still need joint admission. |
| Can uncertainty compose? | Preserve operation identity through derived constraints. Ask what can safely be promised before resolving every ambiguity. | Linked transfers supported 1,310 more promises than separate local bounds. The calculation needs complete transfer semantics. |
| When should a human intervene? | Charge attention to a shared budget. Compare against a simple reservation rule. | Holding the last interruption for a later urgent decision reached 217 more critical messages. Real interruption costs and the cost of asking for clarification are unknown. |
| What guarantees matter? | Test authority at the action boundary, durable settlement, cancellation, provenance and upgrades independently. | The runners shared a policy that allowed an unsafe promotion. An independent check exposed it. Snapshot recovery only establishes read-only decisions. |
| Where is this simpler than Python? | Use a Python function for cheap isolated choices. Track reads when subscriptions become hard to keep correct. | The local Python index matched DDIR's evaluation count. A new clearance condition silently delayed an explicit event handler by two hours. No engine speed advantage follows from this. |

## Product decision

My first product test would be **an operations desk that can keep a promise while parts of the world are uncertain**. Have an operator inspect a disrupted trip, see the pending purchase, withdraw spending permission, and compare two permitted recovery plans. Then use the same controls for an incident with a live canary. A possible differentiator is showing precisely which actions remain safe, what blocks the rest, and the smallest useful question or lookup that would unblock them. The research does not establish market uniqueness.

The first implementation gate should be a durable operation and reconciliation test. Kill a worker after a provider accepts a request, revoke authority, deploy new code and deliver a late receipt. Verify one business outcome, the original charge, no duplicate send and an explanation across the upgrade. Include a provider with no lookup and an expired idempotency window. The only acceptable automatic answer there may be “unresolved”. The [earlier process experiment](../../research/agents/pressure.md) shows why the provider contract matters.

I would defer a general agent scheduler, a universal memory store, unbounded generated Python, and a universal uncertainty solver. The evidence favors a small computation API with separate contracts for authority and settlement. Reconsider a new responsibility type if two independent applications still need the same lifecycle code after those contracts exist.
