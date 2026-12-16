# Standing decisions and shared resources

**Design proposal for the DDIR branch.** A workflow author should be able to say which outcomes are acceptable, which resources each one needs, and when the choice becomes permanent. The engine should keep those promises as the inputs change, even while every Python worker is busy.

Start with [the trading desk](#the-trading-desk). It needs ordered decisions, two-sided exposure and a deadline. [The warehouse](#competing-alternatives) adds multiple ways to fulfill one request. [The view operators](#views-that-remember) cover incidents, recalls and fleeting opportunities without requiring a resource.

| Status | What we have evidence for |
| --- | --- |
| Installed | [Guarded publication](../../formal/MODEL.md#ddir-assignment-and-guarded-publication), [final decisions and pending holds](../../src/mz_workflows/ddir/admission.ddp), [local allocations](../../src/mz_workflows/ddir/allocations.ddp), graph repair and provider delivery |
| Standalone experiments | [First eligible row](../../research/ddir/first.ddp), [stable intervals](../../research/ddir/stable.ddp) and [ordered single-resource admission](../../research/ddir/standing.ddp). See the [measurements and limits](../ddir-research.md). |
| Proposed here | All new Python interfaces below, shared ordering across producers, standing multi-resource requests, promotion into a final decision, and collective assignment |
| Open research | Incremental optimal matching, general clearing policies and author-defined state transitions |

The SDK examples are sketches. The SQL in the trading example targets the existing fixture. This document changes no live behavior.

**Reading guide.** [Trading desk](#the-trading-desk) · [Shared ordering](#what-is-shared) · [Competing alternatives](#competing-alternatives) · [Promotion](#promote-exactly-the-chosen-hold) · [Views and agents](#views-that-remember) · [Engine design](#how-small-can-the-engine-stay) · [Validation](#validation-and-rollout)

## The trading desk

### What the author should write

Take all visible orders for each symbol in request order. If the order fits, book it or hold it for review. Otherwise issue a permanent refusal. Freeze the terms used for the receipt. Keep valuing booked shares at the current price.

The [current application](../../examples/workflows/trading/app.py) already delivers these outcomes. Its [input SQL](../../examples/workflows/trading/inputs.sql) picks one head per symbol, filters out existing bindings, joins pending admissions back into the source and synthesizes expiration rows. Python then turns each row into a fixed choice of receipts. None of those steps needs arbitrary Python computation in this example.

| Concern | Desk today | Proposed desk |
| --- | --- | --- |
| Order priority | SQL selects one head per symbol and reads back final bindings | DDIR orders visible requests and filters bound keys locally |
| Exposure | Python yields two signed legs | Register both legs as field projections |
| Price and review policy | SQL joins the market and applies the instrument threshold | Keep those business rules explicit and freeze the chosen terms |
| Approval | SQL joins pending decisions to authorized votes and generates timeout rows | The source supplies authorized votes. The engine starts and resolves the review clock. |
| Receipt | Python constructs four possible results per reviewed order | Bind one status plus the frozen fields |
| Execution | A worker must supply a valid final proposal | The installed rule can decide a complete batch with no workflow worker |

Here is a proposed replacement for the booking function. `col` names a typed field of the request. The app validates these references at registration. The engine can project a field without running Python on every price change.

```python
app = App("trading")
orders = app.view("app.trade_requests", "id", TradeRequest)
limits = app.view("app.limits", "side", Limit)
votes = app.view("app.valid_votes", "admission_id", Vote)
room = app.capacity(over=limits, limit="ceiling", price="price")

book = app.admit(
    "book",
    over=orders,
    partition_by="symbol",
    order_by=("requested_at", "id"),
    requires=[
        room.consume(col("debit_side"), col("shares")),
        room.credit(col("credit_side"), col("shares")),
    ],
    freeze=("price", "threshold", "ceiling"),
    accept="booked",
    otherwise="insufficient",
    pending=Until(
        votes,
        accept="approved",
        release={"rejected": "rejected"},
        within_ms=col("review_ms"),
        expired="expired",
    ),
)
```

This installs a rule once. No invocation of `book` is necessary. `book` names the decision and its output views. The key comes from `orders`. An accepted vote selects the stored success value, so the desk sees `booked`. A nullable review duration is part of this proposed contract. A null means no review, a positive value starts a review at admission, and a missing or malformed field blocks the request.

The proposal uses typed status strings plus frozen fields to construct the existing receipt shape `{status, price, threshold, ceiling}`. A custom return type or an arbitrary Python predicate can still use a final workflow. The engine should support a small set of field projections first. We should avoid inventing a Python expression compiler.

### What stays in SQL

Keep the existing indexed `app.market` and `app.limits` views. The following two indexed views replace `app.next_requests`, `app.pending_trades` and `app.trade_resolutions` as **inputs**. The desk can read the review deadline directly from the proposed held output.

```sql
CREATE VIEW app.trade_requests AS
SELECT o.id, o.symbol, o.requested_at, abs(o.quantity) AS shares,
       o.symbol || CASE WHEN o.quantity > 0 THEN '/buy' ELSE '/sell' END AS debit_side,
       o.symbol || CASE WHEN o.quantity > 0 THEN '/sell' ELSE '/buy' END AS credit_side,
       m.price, i.ceiling, i.threshold,
       CASE WHEN abs(o.quantity) * m.price > i.threshold
            THEN i.window_ms END AS review_ms
FROM upstream.orders o
JOIN upstream.instruments i USING (symbol)
JOIN app.market m USING (symbol);

CREATE INDEX ON app.trade_requests (id);

CREATE VIEW app.valid_votes AS
SELECT DISTINCT ON (admission_id) admission_id,
       CASE WHEN approved THEN 'approved' ELSE 'rejected' END AS outcome,
       reviewer, vote_id
FROM upstream.reviews
WHERE authorized AND approved IS NOT NULL
  AND reviewer <> '' AND vote_id <> ''
ORDER BY admission_id, vote_id;

CREATE INDEX ON app.valid_votes (admission_id);
```

The row models follow the projected fields. `TradeRequest` has a string symbol and side keys, integer request time, positive shares, price and ceiling, an integer threshold and nullable positive review duration. `Vote` has an outcome, reviewer and vote ID. The source supplies unique, immutable order IDs and nonzero signed quantities. Prices and monetary values use integer cents. The application validates sizes and arithmetic bounds before admitting rows.

The source still owns who can vote and how to break a tie between eligible votes. The first qualifying closed cut for the exact pending admission wins. A later vote with a smaller ID cannot replace it. At the deadline, expiry wins. A vote for a prior admission cannot release a new hold. Keep the upstream order key separate from the admission ID used by reviewers.

**An important cost.** Joining all historical orders to the latest mark can change millions of rows for one tick. Use the SQL above to check semantics on the small desk. For scale, project immutable order facts separately, remove bound IDs inside DDIR, index outstanding requests by symbol and priority, then join the selected requests to current instrument terms. Reprice the aggregate booked units for a symbol once. Measure rows crossing the bridge per tick before adopting the joined version. Preserve a separate order-presence relation if a missing mark must be distinguished from withdrawal. An inner join alone cannot tell them apart.

### Follow the same orders through the rule

The [scripted desk](../../examples/workflows/trading/demo.py) sets a ceiling of 100 on each side, a review threshold of 40 and a five-second review window. Both sides start with 100 available. All amounts below are in the fixture's integer units.

| Closed change | Result | Buy room | Sell room |
| --- | --- | ---: | ---: |
| A buys 20 at 1 | Book 20 shares and post the opposite credit | 80 | 120 |
| B buys 50 at 1 | Hold 50 on the buy side for review. No sell credit yet. | 30 | 120 |
| Price goes to 2 | A now uses 40. B still holds 50. | 10 | 140 |
| B is approved | Replace the hold with 50 booked shares. Its receipt keeps price 1. | -40 | 240 |
| C buys 1 at 2 | Bind `insufficient` for C. No charge. | -40 | 240 |
| D sells 25 at 2 | Hold 50 on the sell side for review | -40 | 190 |
| D reaches its deadline | Bind `expired` and release exactly D's hold | -40 | 240 |

Approval honors the existing hold even if the market has moved. A fresh admission must pass its debit check, but repricing can take previously admitted exposure over the ceiling. Rechecking at approval would be a different business policy. A pending order has already consumed its place in the queue, so later orders can proceed. A withdrawal after admission leaves the review in force under the current desk policy.

**What was checked.** The existing demo ran against Materialize and DDIR. The two SQL definitions above were separately exercised on the [simulated upstream tables](../../examples/workflows/trading/simulation.sql) with the [scripted instrument](../../examples/workflows/trading/scripted.sql), both prices, four orders and competing votes. The trace is the acceptance target for the proposed rule. No new admission implementation was run.

Preserve the desk's read model. Publish receipt fields, admitted and completed times, reviewer evidence and a deterministic completion order for same-time fills. The [position and lot queries](../../examples/workflows/trading/outputs.sql) need that order for FIFO accounting. A random receipt ID is an unsuitable economic tie-breaker. Map the desk's pending query to `book.held` and preserve the indexed final and balance projections. The simulation books internal positions. It never sends an order to a broker.

### Two useful improvements beyond parity

**Let an order wait for room.** Replace `otherwise="insufficient"` with `wait=Wait(until=col("valid_until"), expired="expired")`. That variant needs a new absolute deadline from the source. A waiting order has no hold. A held order has already passed admission and has its own review clock. If the 50-unit hold on B were rejected at price 2, buy room would rise from 10 to 60. A waiting request for 15 shares at 2 would cost 30. It could then book, leaving 30 available without another worker reply. C in the parity example stays refused.

**Support a standing limit order.** Keep the instruction visible until its source deadline. Use a separate eligibility predicate on the live mark. A price crossing can cause admission even if it lasts one source timestamp. Freeze the actual price and allocate exposure in the same transition. Capturing a quote first and trying to reserve later cannot guarantee both. If an order can route to several venues, use the [alternative selection rule](#competing-alternatives) and bind at most one route per order.

Strict FIFO must define what happens when an earlier buy cannot fit. For instance, an offsetting sale behind it might be the only way to make room. Immediate refusal advances the queue. Waiting behind a strict head can block the sale indefinitely. Use explicit first-fit or separate eligibility rules if that is unacceptable. Never change this policy silently.

### When the desk needs Python

A smaller first step retains the existing `Trade.receipt` and `exposure` functions. Supply all requests with their source priority fields. Let the runtime own queue order and expiry. The Python result still returns through the existing worker protocol.

```python
@app.workflow(
    over=requests,
    final=True,
    allocation=exposure,
    reads=[votes],
    admission=desk_order,
)
async def book(ctx: Ctx, trade: Trade) -> Receipt:
    review = None
    if trade.review_ms is not None:
        review = Until(
            votes,
            accept="approved",
            release={"rejected": trade.receipt("rejected")},
            within_ms=trade.review_ms,
            expired=trade.receipt("expired"),
        )
    return ctx.finalize(
        trade.receipt("booked"),
        otherwise=trade.receipt("insufficient"),
        pending=review,
    )
```

Here `desk_order` is a shared ordering declaration described below. This alternative needs a valid worker proof before admission. With strict source order the engine must see the earlier driver's place in line even while its worker is slow. It may speculate on later proposals but cannot let them jump that place. No worker-dependent predicate can promise to catch every transient price. Prefer the view rule when the terms are fully relational.

## One model for competing decisions

[Frank McSherry's Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) gives us a useful starting point. Two desks can have the same orders and prices now, yet own different positions because they admitted different orders earlier. Maintain the state that distinguishes those histories. For the desk that means outstanding instructions, exact holds, final receipts and signed positions. A workflow journal adds no information the rule needs.

Separate three questions.

| Question | Owner | Result |
| --- | --- | --- |
| Which outcomes are acceptable? | An indexed view or a validated Python proposal | Zero or more candidates per request |
| Which choices fit together? | One admission policy for the shared resources | An assignment, a wait or a refusal |
| When does the choice become irreversible? | A named binding rule | A final receipt and any permanent postings |

A **binding** records a decision once under a business key. It can bind a refusal with no resource change. A **hold** consumes room but can be released. A **candidate** consumes nothing. A workflow owner can propose several business keys in a page, and a business key may have several alternatives. Keep all three identities distinct from the worker slot.

```text
indexed sources ──► eligible alternatives ◄── validated Python proposals
                            │
prior holds and positions ─►│◄── current supply and prices
                            ▼
                  shared admission rule
                    │       │       │
                 waiting   held    final
                            │       │
                            └───────┴──► indexed outputs ──► workflows and actions
                            │       │
                            └───────┴──► opening state for the next cut
```

### What is shared

```python
desk_order = app.admission(
    resources=[room],
    partition_by="symbol",
    order_by=("requested_at", "id"),
)
```

`app.admission` registers a policy. `app.admit` applies one to a relation. The inline ordering in the desk is shorthand for a private policy over its declared resources. A second producer of claims on the same balance must use the same authority. Reject conflicting policies at installation. This includes local reservations, permanent decisions and releases. Independent partitions can advance separately only if no bundle spans them. Otherwise combine the affected partitions or reject the configuration.

For example, replacement shipments and new sales can both draw on warehouse stock. Let the operations team set priority once. Producers supply authenticated facts such as service class and request time. Break ties by declared priority, producer identity and business key. Keep timestamps immutable. A late order can take precedence among still-open requests, but cannot undo a final receipt.

**Ordering has a cost.** Strict order among upstream requests requires a visible request row before any Python evaluation. A missing or slow proof can hold up that queue. Ordering among submitted proposals only is cheaper and allows worker timing to affect the winner. Make the distinction explicit. A cutoff for a collective batch also needs a closed membership set and a policy for missing proofs.

### Request lifecycle and output views

| State | Capacity | What can change it |
| --- | --- | --- |
| Waiting | None | A relevant change to eligibility, demand, supply, price, policy evidence or the deadline |
| Held for planning | Selected bundle | Authorized reassignment, withdrawal, release or exact promotion |
| Held for review | Frozen debits, no credits | The first valid resolution or expiry for the exact admission |
| Final success | Permanent postings | Future explicit business adjustments can change exposure. The receipt remains fixed. |
| Final refusal | None | Terminal for this identity, including rejection or expiry |

Expose indexed `.waiting`, `.held`, `.accepted` and `.rejected` relations. The latter two form `.final`. Return the business key, selected option if any, status, frozen terms and relevant source times. Holds expose a generation and any deadline. Waiting rows should distinguish unavailable evidence, insufficient capacity and a higher-priority predecessor. A credible explanation should name the blocking resources. Consumers can drive normal workflows from any of these relations or read them at an assignment pin.

A changed driver or stale proof invalidates an outstanding proposal. A confirmed withdrawal cancels an unfilled request. A temporarily unavailable source blocks new commitments and cannot by itself authorize a release. Keep an accepted review hold intact until its declared resolution. A terminal key remains bound after withdrawal. Use a fresh identity to try again.

An immediate refusal and a wait are mutually exclusive shortage policies. Unknown supply never implies a known shortage. An explicit source deadline can end a still-valid waiting instruction even when capacity is unknown. Never invent a receipt from missing required fields. Freeze enough information at registration to produce that expiry result, or reject the policy. A timed wait must not reserve capacity before it fits.

## Competing alternatives

A customer permits either Chicago or Detroit. Python supplies acceptable outcomes in preference order. A blind proposal carries the whole list.

```python
@app.workflow(over=orders, final=True, admission=warehouse_policy)
async def fulfill(ctx: Ctx, order: Order) -> Receipt:
    return ctx.finalize(
        choose=[
            Option(
                key=site,
                value=order.ship_from(site),
                requires=[stock.consume(site, order.units)],
            )
            for site in order.permitted_sites
        ],
        otherwise=order.backordered(),
    )
```

`choose` and a single success value are alternative shapes of the same finalization. The registered policy must validate each permitted site, amount and outcome against the pinned order. A worker cannot grant itself access to a warehouse, lower a required debit or manufacture a credit. Set a maximum list size in the manifest. Reject repeated option IDs and incomplete bundles. A complete empty list has no feasible option. A blocked lookup must suspend the proposal instead.

### Three ways to decide

Suppose each warehouse has one free unit. Each order needs one. All three requests are known before this decision.

| Order | First choice | Second choice | Greedy A, B, C | Maximum filled |
| --- | --- | --- | --- | --- |
| A | Chicago | Detroit | Chicago | Detroit |
| B | Chicago | None | Unfilled | Chicago |
| C | Detroit | Dallas | Detroit | Dallas |

1. **Immediate first fit.** In business order, take each request's first feasible option. A wins Chicago. B receives its declared shortage outcome. C takes Detroit. This is the simplest default for an explicit immediate decision.
2. **Standing first fit.** Keep B waiting until Chicago becomes available or B expires. Do not reopen an already bound A. If another warehouse becomes acceptable, replace B's outstanding options as one revision.
3. **Collective assignment.** Among eligible options, maximize filled orders, then minimize total preference cost, then use a deterministic ordering of request and option IDs. That policy can give Detroit to A and fill all three. It must be explicitly selected because it can sacrifice an earlier customer's preference.

Now let A and C arrive before B. Moving C to Dallas frees Detroit for A, which frees Chicago for B. This path is legal only while the affected selections are movable. If A has already booked Chicago, B must wait or lose. No algorithm can promise both an immediate irreversible choice and an optimal response to unknown future requests.

### Continuous assignment

```python
shipping = app.assign(
    over=shipping_options,
    key="order_id",
    option="option_id",
    requires=[stock.consume(col("warehouse"), col("quantity"))],
    cost="shipping_cost",
    policy=warehouse_policy,
)

@app.workflow(over=shipping.held, maintain=[reserve])
async def prepare(ctx: Ctx, shipment: Selection) -> Reservation:
    return await ctx.maintain(reserve, shipment.target)
```

The input has one keyed row per possible assignment. The request relation must also expose orders with zero options if the system should distinguish them from cancellations. Use a request view alongside the options in that case. The selected view contains at most one option per request. Losing options remain available for later changes. Charge the selected internal hold once. The external reservation mirrors it and must not independently debit the same local stock.

Default to retaining valid holds. Reassignment for improved cost, preemption for higher priority, and maximum-cardinality matching are distinct policies. Choose the order of objectives explicitly. Minimizing churn ahead of fill count can leave B waiting. Allowing preemption can displace a customer after a promise, so a protected review hold is never movable by default.

For a warehouse, truck and labor bundle, group all requirements under one option. Reserve every leg together or none. A reassignment plan must validate every affected generation and publish the whole exchange at one cut. An infeasible replacement leaves the prior feasible allocation intact. If the old assignment itself becomes invalid, explicitly surface a shortfall and follow the declared release policy. A disappearing input during loading supplies no evidence of cancellation.

### Promote exactly the chosen hold

A dispatch authorization should name the held allocation and its generation. A separate final workflow can bind it.

```python
@app.workflow(over=dispatch_authorizations, final=True, admission=warehouse_policy)
async def ship(ctx: Ctx, row: AuthorizedShipment) -> Receipt:
    return ctx.finalize(row.receipt, requires=row.hold)
```

The runtime must verify an engine-issued reference against the current owner, request, option, resource bundle and generation. Both workflows must use the same decision identity. A stale or foreign reference cannot promote the replacement. A stale authorization needs fresh evidence, never a silent substitution. Convert the hold and bind the receipt atomically. For unchanged units the extra debit is zero. Preserve the backing allocation while changing its lifecycle.

The alternative of awaiting `ctx.maintain` and calling `ctx.finalize` in one function is attractive, but [final workflows](../../src/mz_workflows/sdk/app.py) currently forbid effects. Prefer a separate authorization view until we can prove safe composition. Local promotion also needs an explicit handoff for a corresponding external hold. Avoid an undo triggered solely by the row moving from held to final. Pin the same action identity, or require definitive external confirmation before binding. If a provider cannot atomically exchange reservations, track the pending handoff and any refusal. Internal atomicity cannot turn two remote calls into one transaction.

### A policy is a business decision

| Policy | Useful when | Trade-off |
| --- | --- | --- |
| Strict priority | The queue order is a contractual promise | One large request can block all later work |
| First fit | Small orders may use otherwise idle room | Large orders can starve |
| Sticky assignment | Moving a reservation has a real cost | Can leave a better plan unused |
| Preemption | Urgent work may replace a lower-priority plan | Needs explicit authority and a displacement policy |
| Partial fill | A divisible order accepts less than requested | Needs filled and remaining quantities plus unique fill IDs |
| Maximum matching | Interchangeable unit resources can move | One new request can change an entire connected component |
| Batch clearing | Every participant agrees to one decision boundary | Requires explicit membership, timing and settlement rules |

A 100-unit pool receiving 80, 40 and 20 in that order makes a good policy test. Strict waiting leaves 20 idle behind the 40. First fit admits the 20. Immediate refusal binds the 40's fallback. A partial fill is a separate contract. Do not infer it by splitting an indivisible request.

### Clearing across accounts

`app.clear(orders, partition_by="symbol", policy=auction)` is a possible library surface for a closed cohort. Name the cutoff, freeze the participants and quotes, and publish all successful postings under one clearing ID. Use fixed tie rules and independently check conservation, currency conversion, rounding and every gross requirement.

Keep the desk's gross-debit rule by default. Three parties each owing 100 in a cycle with zero funds cannot pay under that rule. A business agreement permitting multilateral netting could settle the cycle with zero net movement. That requires a separate conservation and authorization model. Even a conservative veto on an oversubscribed pool changes semantics. Two claims for 6 against 10 yield one winner in serial order and none under a veto of the whole pool.

## Views that remember

A **cut** contains all changes at one source timestamp once the frontier has passed it. Consolidate additions and retractions before applying the rule. No ordering exists inside the cut unless the application supplies one. A row added and removed in one cut never qualified. A row present for a single complete cut did qualify. Each operator below should return a typed view that can drive a workflow or feed another operator.

| Proposed expression | What survives | Example |
| --- | --- | --- |
| `app.capture(eligible_quotes)` | First unique, ready payload and source time per instruction key | Remember the first freight offer under the ceiling |
| `app.episodes(unsafe_shipments)` | One identity per continuous interval of membership | Treat two temperature excursions as separate incidents |
| `app.stable(eligible, for_=duration)` | A live row after its projected value has stayed equal for the whole duration | Qualify a price after five minutes without a change |
| `app.latch(enter=over_90, exit=under_70)` | The active state between two thresholds | Keep congestion active at 80% if utilization was above 90% |
| `app.snapshot(shipments, when=recalls, by="component_id")` | All matching members and their values at a trigger cut | Freeze the population of a recall |

**Capture.** Install the rule before the event. Include a qualifying initial snapshot. Never claim evidence from before enrollment. A new instruction needs a new key. A later worker can use the frozen payload alongside current reads at its own pin. The receipt cannot reconstruct arbitrary rows at the earlier time. A race such as first approval, cancellation or expiry can reduce simultaneous eligible branches by explicit priority, then capture one. A generic `ctx.first` invoked later would miss pre-registration events. If the choice spends resources, use the shared admission rule.

**Episodes.** Expose `.active` with an episode ID, key, start, initial value and current value. Payload changes preserve identity while membership continues. A confirmed exit closes the interval and supplies end time and last evidence in `.completed`. Re-entry creates a new ID. Blocked or ambiguous input is unknown. Preserve existing holds, suspend qualification and require fresh continuous evidence for a duration guarantee.

```python
excursions = app.episodes(unsafe_shipments)

@app.workflow(over=excursions.active, maintain=[quarantine])
async def isolate(ctx: Ctx, event: Excursion) -> None:
    await ctx.maintain(quarantine, event.shipment_id)
```

A workflow sleeping on the active row may never report a 16-minute excursion that ended before a worker ran. For mandatory reporting, apply `stable` to a projection containing just the active episode identity, capture it after 15 minutes and drive `ctx.commit` from the receipt. The temperature can fluctuate without resetting the interval. A report based only on completed episodes can instead use their duration.

**Time.** Membership duration and payload stability differ. Debounce waits for a quiet interval after the latest change. Cooldown suppresses repeat decisions for an interval after success. Absence needs a known set of expected keys and an authoritative clock. A crossing compares the previous and closing value. For a latch, reject conflicting enter and exit conditions unless a tie rule is declared. Scheduled changes retract on cancellation. A withdrawal exactly at the stability deadline prevents qualification. Clock progress is required even if no user rows change.

**Snapshot.** Capture the trigger ID and the exact membership of a keyed join at its first ready cut. Identify each frozen member by trigger and member key. Keep a completion marker or expected count even for an empty cohort. Later arrivals never expand it. A live join remains the right choice for an expanding cohort. A recall can drive notifications per member and produce a completion view when all frozen members have confirmed receipts. No parent function needs to enumerate child workflows. The cost is proportional to the frozen population and retained evidence.

### Agents supply judgments

The [freight agent](../../examples/agents/freight/app.py) evaluates compatibility and selects a load for one lane. With several interchangeable trailers, compute compatibility for each distinct set of handling terms. Join those judgments to the current shipment and trailer options. Let the shared assignment rule allocate across lanes. Price and availability changes can then change the winner without repeating the model call. A changed handling restriction invalidates its evidence. Unknown compatibility cannot authorize dispatch.

For procurement, a model could propose a set of acceptable substitutes. A registered policy independently bounds suppliers, spend and validity. A standing instruction can then accept an eligible quote without asking the model again. The model cannot add capacity, override authorization or act on terms it never assessed.

## How small can the engine stay?

| Capability | Needed state | Compositions to test |
| --- | --- | --- |
| Stateful keyed views | Previous closing state plus this cut's changes | First capture, episodes, latches, cohorts |
| Scheduled changes | A signed change at a named source time | Stability, deadlines, cooldowns, absence |
| Atomic conditional binding | Business keys, alternative bundles, hold generations, resource balances and receipts | Finalization, pages, review, reversible assignment and promotion |

A conditional binding is the unifying hypothesis. A plain final result binds one key without legs. A page binds a group. A pending result binds a protected hold with preset resolutions. Capture binds a payload once. A maintained allocation can reuse hold accounting. A committed allocation can reuse promotion. Keep graph-local `step` sealing, worker retry, external action delivery and saga compensation separate until their distinct guarantees can be proved equivalent.

Try library operators over these capabilities before adding more engine operations. A possible future extension is a typed transition over previous keyed state and a closed set of changes. First require deterministic ordering, a declared key scope, bounded state or retention, and an incremental implementation. Arbitrary asynchronous Python cannot decide every cut while workers are absent. A Python optimizer may propose a plan computed at a pin, with the engine checking freshness, feasibility and atomicity before accepting it.

## Execution and safety

### Two clocks and one authority

The [bridge](../../src/mz_workflows/ddir/bridge.py) and [runtime](../../src/mz_workflows/ddir/engine.py) distinguish source milliseconds M from the private worker epoch E. Several epochs can share M and one advance can skip many milliseconds. Keep `ctx.read_at` and pinned WebSocket lookups unchanged. A completed proposal enters a later E. Only preinstalled source rules can promise to observe every eligible source cut.

1. Consolidate input changes. Apply revisions including readiness, withdrawal and values restored after an intervening edit. Group all scheduled events at their true source times. A source-only dataflow can use `delay` and sparse frontier advances. Feed its closed results into the engine in time order, even when several deadlines fall between source updates.
2. Resolve existing protected holds first. Honor declared deadlines, release exact losing holds and convert accepted ones once. Apply covered stock reconciliation before computing new room.
3. Validate returning proposals against their assignment pins. Use one exclusive writer per workflow owner. A change to a worker's guarded evidence invalidates the proposal. Changed availability alone can recheck a standing demand if its terms remain valid. Separate the facts used to compute the demand from the facts the engine uses to check its cost.
4. Admit current candidates against the resulting balances. A request for a missing price waits. Check gross debits before applying credits. A failed option has no effect. Publish the full chosen bundle and receipt together. Only a valid terminal choice can consume the permanent key.
5. Publish the closing relations, feed retained state to the next cut and dispatch independent Python work. Read assignment evidence at E. Validate external authority again before delivery. The SQL mirror can lag source inputs, so explain decisions with frozen receipt evidence.

Source rules and worker proposals must never draw independently from the same balance. The installed engine gives final tickets precedence over local allocations. Preserve that order until a shared policy explicitly defines a replacement. Priority across all producers requires routing every relevant claim through that policy. The [owner proof](../../formal/MODEL.md#ddir-assignment-and-guarded-publication) covers independent worker publication only. Overlapping business keys and resource bundles require their own arbitration.

### Incremental work and retention

Index outstanding requests by decision key and by every resource they can use. Reconsider affected contenders after a release, new supply, expiry or evidence change. Keep a reverse index from guarded inputs to dependent proposals. An unrelated market move should leave other symbols alone. Retain live admission state and permanent bindings. Keep closed episodes and frozen populations only as long as their consumers and deduplication rules permit. An identity that can recur needs a receipt or another permanent fence.

For a single partition, start with an ordered scan of its changed candidates. A changed hot partition may need a full scan. For unit matching, try augmenting paths from affected requests and compare against an exhaustive solver on small graphs. Multi-resource bundles can connect otherwise independent partitions and may require a full solve. Bound batch size and make the fallback policy explicit. Never silently replace an optimality guarantee with greedy admission.

A warehouse reporting current available stock differs from a gross lane ceiling. Preserve the [sample coverage protocol](../../src/mz_workflows/ddir/samples.ddp) so an already reflected purchase is never subtracted twice. Keep permanent business receipts even when a covered debit is retired. No cumulative sales counter is required.

## Decisions to validate

| Question | Recommended approach | What would change the decision |
| --- | --- | --- |
| Should users get both `app.admit` and `ctx.finalize`? | Use one candidate representation. Support a view rule for field projections and a final workflow for Python policy. | If the descriptor needs arbitrary code, move that logic to an upstream view or validated worker. |
| Where should priority live? | At the shared resource policy. Default to explicit order and stable IDs. | Use submission order only if the application accepts worker timing as a tie-breaker. |
| Is `app.assign` a primitive? | Expose it as a view of movable holds, with distinct protected review holds. | Split the internals if assignment needs an exchange protocol ordinary holds cannot support. |
| Should the engine optimize all requests together? | Start with deterministic first fit. Add collective policies for closed cohorts or movable plans. | Require measured gain over first fit and an explicit objective before adding a solver. |
| Can a user write arbitrary state machines? | First prove a small library of keyed transitions and scheduled changes. | Expose a lower-level builder only if multiple examples cannot be expressed cleanly. |
| What transfers to SQL? | Keep the business contracts portable. Study source guard validation separately. | SQL dispatch currently sends hints and permits concurrent work for one owner. Prove equivalent ownership through publication before removing general OCC. |

## Validation and rollout

These are proposed research stages. They do not change the implementation plan on `main`. Run against the vendored DDIR server on this branch. Assume uninterrupted subscriptions and definitive provider replies. Recovery, upgrades and distributed bridge ownership remain outside this study.

1. **Trading parity.** Compare against the existing desk trace above. Inject a slow earlier worker, tie timestamps, a vote at the deadline, ambiguous votes, withdrawn orders, a stale price restored before reply and an idle source. Require identical receipts and balances for the parity cases. Measure ordering and mark fan-out for long histories.
2. **View operators.** Expose first capture and episode identity as indexed results and workflow drivers. Test simultaneous cancellation, recurrence after absence, duplicate input, lost readiness, empty cohorts and sparse frontiers. Use [the executable probes](../../research/ddir/test_probes.py) as starting points.
3. **First feasible alternative.** Compare single and multi-leg choices with a serial oracle. Check at most one outcome per request, no double spending, no leaked partial legs, gross debit before credit, no unauthorized credit and no stale evidence. Keep atomic page acceptance intact.
4. **Standing admission.** Test replenishment, head-of-line blocking, retries on relevant changes, exact expiry and shared priority across two workflows. With no worker available, require a preinstalled eligible instruction to win at the correct source time.
5. **Movable holds and promotion.** Exercise reassignment, capacity shrinkage, failed replacement, stale generations, exact promotion with zero extra debit, and external refusal. Demonstrate one charge across maintenance and finalization. Validate warehouse sampling and freight handoff separately.
6. **Collective matching and clearing.** Reproduce the three-warehouse example, compare with exhaustive search and test that final bindings cannot move. Add an atomic multi-account transfer case before considering net settlement. Measure affected component size, changed assignments, retained state and latency per cut.

Before implementing each new semantic rule, update [the formal model](../../formal/MODEL.md), prove the applicable invariants in Lean, and use TLC mutations to demonstrate that removing a guard breaks the expected result. A passing operator benchmark alone cannot justify a change in business semantics.
