# Awaiting admission in a workflow

[Prototype findings and branch index](../ddir-prototype-findings.md) compare the executable subsets and proposed SDK choices.

**Design proposal for the DDIR branch.** Let a workflow ask for several things together, wait without occupying a worker, use the reservation to perform one action, then publish a final receipt. The engine owns admission order and the lifetime of the reservation. Python decides what the result means to the application.

**Generalize the thing we reserve.** A reservation can claim a quantity, a time interval, membership in a set or permission to coexist with other claims. Each rule answers the same question. If we add this whole request to the outstanding promises, can we still honor them?

[Trading example](#a-trade-from-request-to-receipt) · [Lifetime](#what-the-await-means) · [Beyond sums](#beyond-sums) · [DDIR](#execution-in-ddir) · [Experiments](#validation-plan)

An [executable prototype](../../research/ddir/grants/README.md) tests trading, dock intervals and joint bundles in isolation. See [the example workflows](../../research/ddir/grants/demo.py) for the supported subset and [the Materialize probe](../../research/ddir/grants/source.py) for one-cut eligibility.

## A trade from request to receipt

Suppose an upstream order asks for room to buy 30 shares of ABC. The desk must reserve that room before a deadline. Buying consumes buy room and eventually creates sell room. A broker can still reject the order after the desk has set aside the 30 shares. Another order must never spend that prospective sell credit before execution succeeds.

Here is the proposed SDK. All admission interfaces below are sketches. The example assumes a full execution at the agreed terms or a definitive refusal. A broker acknowledging receipt of an order is insufficient.

```python
exposure = app.capacity(over=limits, limit="ceiling", price="price")

desk = app.admission(
    resources=[exposure],
    partition_by="symbol",
    order_by=("priority", "requested_at", "id"),
    allocation="first_fit",
)

@app.workflow(over=orders, admission=desk, commit=[execute_trade])
async def book(ctx: Ctx, trade: Trade) -> Receipt:
    reservation = await ctx.admit(
        exposure.consume(trade.debit_side, trade.shares),
        exposure.credit(trade.credit_side, trade.shares),
        wait=Wait(until=trade.valid_until),
    )

    if reservation.expired:
        return ctx.finalize(trade.receipt("expired"))

    execution = await ctx.commit(execute_trade, reservation.request)

    if execution.rejected:
        return ctx.finalize(trade.receipt("rejected"))

    return ctx.finalize(
        trade.receipt("booked"),
        requires=reservation,
    )
```

The [trading example](../../examples/workflows/trading/app.py) currently books internal positions. This version adds an external execution step. Its indexed driver exposes **all** orders, a globally unique ID, immutable order terms, both side keys, positive shares, priority, request time and an absolute source deadline in milliseconds. The desk supplies current quotes and validates the instrument. There is no SQL queue head. The example omits human review to isolate execution.

- `admission=desk` authorizes this workflow to request claims under one shared policy and implies a final result per business key. No separate `final=True` or per-workflow queue.
- `ctx.admit(*claims, wait=...)` submits one indivisible bundle. The result is a tagged union of `Granted[Trade]` and `Expired`. Only a grant carries the engine-issued reference and frozen `request`. A generic field works for shipments and meetings too. No action can use an expired result.
- `Wait(until=...)` bounds the time to **win admission**. Expiry wins a tie. Require a finite waiting deadline in the first API. To support immediate refusal later, return a distinct `Denied` for a known shortage. Unknown supply never proves denial.
- `ctx.commit` requests the one registered execution against the exact frozen payload. The engine binds it to the sole grant in this invocation. An action receipt proves what happened at the provider.
- `ctx.finalize` binds the workflow receipt. With `requires=reservation` it also promotes that exact hold. Without it, an expired request or definitive refusal can finish without spending. **Omission alone never releases a successful or uncertain execution.**

The frozen `Trade` used on granted runs includes the order ID and quoted terms used by `trade.receipt`. Before admission the live driver can change. After admission replay supplies the frozen driver, so updating a price cannot rewrite the receipt or the action. Keep live marks in the exposure view. If expiry requires a field that might be missing, use an expiry receipt based only on the registered instruction.

### Who authorizes the legs?

A list of resources only grants access to a desk. It cannot prove that buying 30 should consume 30, or that the credit belongs on the opposite side. Install a trusted, deterministic projection per producer. It derives the allowed bundle and execution payload from the authoritative request and permitted terms. Compare the complete normalized request with that projection before admitting it. Reject omitted debits, duplicate or foreign keys, excess credits, forged priority and arithmetic overflow. Ambiguous or missing inputs block admission.

For the inline example the projection is implicit in the sketch. The desk must also verify the waiting deadline against the order, so the caller cannot extend it. A concrete first implementation can reuse a registered function, evaluated by the trusted runtime on a changed request.

```python
def trade_claims(trade: Trade):
    return (
        exposure.consume(trade.debit_side, trade.shares),
        exposure.credit(trade.credit_side, trade.shares),
    )

@app.workflow(
    over=orders,
    admission=desk,
    allocation=trade_claims,
    commit=[execute_trade],
)
async def book(ctx: Ctx, trade: Trade) -> Receipt:
    reservation = await ctx.admit(wait=Wait(until=trade.valid_until))
    # Handle expiry, execution and finalization as above.
```

These are alternative spellings. Prefer the second for fixed bundles if the inline form would require authors to state the same rule twice. For a dynamic choice, pass a permitted option ID to `admit` and let the policy derive its legs. Never infer authorization from the contents of a worker message. A field projection can also install the entire request before Python runs. That enables the [view-only path](2026-12-15-standing-decisions.md#the-trading-desk) to catch a one-cut opportunity.

## What the await means

A suspended invocation keeps no coroutine, worker slot or Python lock. Before a grant, Python sees the driver at its assignment pin. It emits a blind request with its read evidence and returns control. A later invocation replays against a recorded outcome. A change to available room can wake the admission rule without rerunning the author. A change to a fact used by Python to derive the request invalidates that proposal. Keep balance reads out of Python to avoid rerunning the workflow on each room change.

Start with one root-level admission per decision and a mandatory final return. With no registered commit, the booking is internal. With one registered commit, execution is mandatory after a grant. Reject multiple registered commits in this mode.

Combine all resources in one call. Two sequential acquisitions invite deadlock. Exclude nested admissions, unrelated effects, sleeps, loops across the boundary and new live reads after the grant in the first experiment. Validate the trace on the runtime side. A longer-term extension can seal a verified prefix like `ctx.step`, including the evidence needed to replay it. Initially require the prefix to depend only on the driver and registered projections so replay needs just the frozen driver. A guarded change before admission can trigger a fresh proposal. A replay that asks for a different bundle after admission is a protocol error.

| State | Claims counted | What can happen next |
| --- | --- | --- |
| Waiting | None | Grant the full bundle, expire, invalidate a proposal or honor confirmed withdrawal |
| Expired | None | Record an expiry fence immediately and resume solely to format the receipt |
| Granted | Exact tentative claims | Authorize one matching execution, promote an internal booking, or release on a proven pre-send cancellation |
| Executing | Same tentative claims | Await the exact operation result even if the driver disappears |
| Executed | Same tentative claims until settlement | Promote once and publish success |
| Refused | Hold retained until settlement | Release once and publish rejection |
| Final | Only committed claims with their own lifetime | Return the existing receipt, never execute again |

**While waiting.** No offer exists until the request is installed. An order that has already expired when its first valid proposal arrives can only receive expiry. A confirmed withdrawal closes its ID. A stale proof alone leaves the instruction eligible for a new proposal. After grant the waiting timer is disarmed.

**Before send.** Recheck current execution authority, the exact generation, the provider key and payload at dispatch. A confirmed cancellation or revoked permission that wins before send prevents dispatch. Prove that no delivery is outstanding before releasing. Record a terminal cancellation for the business ID. Missing evidence pauses dispatch. A pre-send cancellation needs a registered cancellation result or a separate canceled status in the decision view. The sample uses the latter. A worker failure or skipped assignment alone cannot justify release.

**After send.** Execution begins at the engine's last irrevocable authorization to deliver. Keep an independent owner for settlement keyed by the decision, even if no live order drives the graph. Route a returning provider result to that owner. Continue replay from the frozen request, grant and receipt. Never ask the provider again because a graph was repaired. A withdrawal after dispatch cannot cancel an already authorized call. A true trade execution deadline requires a provider-enforced deadline as well. A waiting deadline alone cannot promise that.

**After reply.** Register a trusted classifier on the action. It maps a typed execution receipt to full execution or definitive rejection and checks the order ID, quantity and terms. The runtime must use that classifier even if the workflow takes the wrong branch. A timeout, arbitrary exception, partial fill, mismatched payload or unknown status leaves the charge protected and raises a visible unresolved case. Do not interpret a generic failed call or a model's judgment as a trading rejection. Exclude partial executions and providers with ambiguous replies from the first prototype.

| Evidence on replay | Valid final return | Atomic change |
| --- | --- | --- |
| Deadline won before grant | Expiry without `requires` | Finish the fenced key, no debit |
| Grant with no registered external action | Success with the exact grant | Promote all claims |
| Definitive refusal for the linked operation | Rejection without `requires` | Release the whole grant |
| Full execution for the linked operation | Success with the exact grant | Replace tentative claims with their committed form |
| Unknown, inconsistent or foreign evidence | None | Retain protection and expose the error |

The runtime controls the settlement kind independently of the user-defined receipt. Typed output alone cannot stop Python from labeling a refusal “booked”. Expose the authoritative outcome alongside the payload. If a consumer relies on a status field, validate that mapping at registration and publication.

A successful external execution and a local receipt cannot form one atomic transaction. The initial design keeps the reservation until Python supplies the matching final return. A stalled formatter delays release and opposite credits. If the grant understates the confirmed position after a price move, pause new affected admissions between the success reply and finalization. Blind proposals can still arrive. A fixed hold alone cannot safely stand in for a larger known debit.

For positions that must update immediately on the provider reply, predeclare the two result projections and settle directly from that reply, as with [conditional decisions](../../formal/MODEL.md#ddir-admission-order). Measure that variant before accepting the extra round trip.

### Follow the balance

Start with 100 on each side, no position and price 1. A wants 70 shares. B wants 40.

| Event | Buy room | Sell room | Result |
| --- | ---: | ---: | --- |
| A wins, B waits | 30 | 100 | Hold 70. No opposite credit. |
| A is executing | 30 | 100 | A later withdrawal cannot free the 70 |
| A succeeds and finalizes | 30 | 170 | Replace 70 held with 70 booked. B still waits. |
| Alternatively A is refused and finalizes | 100 | 100 | Remove exactly A's hold before reconsidering B |
| B then wins on that refusal path | 60 | 100 | Hold 40 under B's own generation |

If the price doubles before success, the desk's fixed hold is still 70. Booking 70 shares at the live mark uses 140, leaving buy room of −40 and sell room of 240. This follows [the existing exposure policy](2026-12-15-standing-decisions.md#follow-the-same-orders-through-the-rule). The desk honors earlier promises and blocks new uncovered buys. A hard worst-case exposure guarantee would require a different reservation bound.

## Beyond sums

Treat each claim as a **row with an owner and a lifetime**. A sum is one way to summarize those rows. A calendar can check interval overlap. A site license can count different people. A cargo manifest can check forbidden pairs. The reservation API stays the same.

An eligibility rule can check whether a driver holds a valid license using an ordinary indexed view. An admission rule is necessary when granting one request can change whether another request fits. Two drivers can both see an empty dock. Only the resolver can safely promise the same time slot to one of them.

### Three rules that exercise different kinds of state

| Resource | Proposed claim | Test on the combined state | What to index |
| --- | --- | --- | --- |
| Exposure | `exposure.consume(side, shares)` | Gross debit fits at the current price | Units and fixed holds by side |
| Exclusive dock | `docks.occupy(dock, start, end)` | No overlapping interval on this dock | Dock and interval endpoints |
| Licensed users | `seats.include(account, user)` | Distinct users on the account stay within the limit | Count by account and user, then cardinality by account |
| Compatible cargo | `cargo.place(trailer, category)` | No forbidden pair shares the trailer | Trailer membership and the symmetric incompatibility relation |

**Intervals.** A dock is occupied from 09:00 until 11:00. A 10:00 to 10:15 request conflicts. An 11:00 to 12:00 request fits. Enforce nonempty half-open intervals and check `a.start < b.end and b.start < a.end`. The two proposed bookings each use one dock. The difference is when. Avoid discretizing time into thousands of artificial capacity keys.

**Distinct membership.** A two-seat plan already covers Ana. Two independent jobs for Ben can both enter. A job for Cara waits. If one Ben job is rejected, Cara still waits. Removing the last Ben claim opens the seat. Persist both Ben owners even though only one distinct member is charged. A cached marginal cost of zero on the second job would lose the seat when the first leaves.

**Compatibility.** Two food pallets can travel together. A cleaning chemical cannot share that trailer with either one. Check candidate rows against both prior claims and their siblings in the same request. An empty trailer cannot accept a mixed forbidden bundle. A missing safety classification blocks the request. Absence of a conflict is meaningful only with complete policy data.

### Put several rules in one reservation

A loading request needs a dock interval, space in a trailer and a compatible cargo class. Assume the facility owns its docks and trailers. An independent facility can proceed in parallel.

```python
docks = app.calendar(over=dock_inventory)
cargo = app.compatibility(over=trailers, forbidden=incompatible_classes)
space = app.capacity(over=trailers, limit="pallets")

yard = app.admission(
    resources=[docks, cargo, space],
    partition_by="facility",
    order_by=("pickup_deadline", "id"),
    allocation="first_fit",
)

@app.workflow(over=loads, admission=yard)
async def schedule(ctx: Ctx, load: Load) -> Booking:
    slot = await ctx.admit(
        docks.occupy(load.dock, load.start, load.end),
        cargo.place(load.trailer, load.category),
        space.consume(load.trailer, load.pallets),
        wait=Wait(until=load.pickup_deadline),
    )
    if slot.expired:
        return ctx.finalize(load.booking("missed"))
    return ctx.finalize(load.booking("scheduled"), requires=slot)
```

All three checks use one candidate state. A cargo conflict leaves the dock and pallet space available. No workflow takes the dock and waits while another holds the trailer. Unrelated facilities need no shared lock. If a trailer moves between facilities, the partition proof fails. Use a common authority for the overlapping claims or reject that configuration.

The final receipt and the lifetime of the resource are distinct. A dock interval stops conflicting at its end. Release cargo and pallet occupancy on an authoritative unload for the exact booking. Retain decision identity after occupancy ends. For inventory sampled as “available now”, preserve the [coverage protocol](../../src/mz_workflows/ddir/samples.ddp) when retiring a reflected purchase. Never subtract the same purchase a second time.

### Which predicates are safe?

Let `S` be the current source facts, `C` the committed claims and `H` the active holds. For an ordinary exclusion rule, try a new bundle `B` by asking whether the affected part of `C ∪ H ∪ B` has a violation. Rows include the generation and leg identity, so equal claims from distinct owners remain distinct. Check all legs together. A simultaneous writer on the same partition must see prior winners, even if both Python invocations read identical inputs.

A simple sufficient condition for independently revocable reservations at fixed source facts is:

1. Removing any tentative bundle from a valid state preserves validity. Mathematically the feasible family is downward closed in the tentative claims.
2. Replacing a hold with its successful version preserves validity for every other promise. For calendars and membership, promotion changes ownership status without expanding the footprint.
3. A tentative benefit cannot authorize someone else's irreversible action. Post credits only after success. If final usage can exceed the reservation, state the allowed shortfall policy explicitly or reserve a conservative bound.

For unchanged footprints, any combination of refusals just removes a subset of holds. Any combination of successes keeps the other rows. That proves safety for every reply order under those assumptions. The quantities, overlap, distinct-seat and forbidden-pair examples satisfy the removal test. Signed exposure needs its separate gross-debit check and repricing policy.

**Counterexample.** A shift is allowed to open only with two qualified staff. Two tentative acceptances satisfy the minimum. If one can withdraw independently after the other commits, the remaining shift is invalid. A similar mistake lets an unconfirmed sale fund a purchase. Use a closed group with all-or-none settlement, require existing certified coverage, or treat the minimum as a condition to start work after staffing is confirmed. A general Boolean `fits` callback cannot make those promises independent.

**Small check.** I enumerated ordered triples of tentative claims. For each feasible triple, I tried all eight success or refusal combinations in all six reply orders, checking validity after each reply. A success kept its exact footprint. A refusal removed only its own row.

| Rule and input domain | Valid traces | Traces that break the rule |
| --- | ---: | ---: |
| Nonoverlapping intervals with integer endpoints 0 through 4 | 2,016 | 0 |
| At most two different members from Ana, Ben and Cara | 1,008 | 0 |
| Food, chemical or neutral cargo with food and chemical incompatible | 720 | 0 |
| A shift may have zero or at least two staff, starting with three | 24 | 24 |

These are finite checks of the removal property, with fixed facts and no new grants mid-trace. They do not test the DDIR runtime or prove general correctness.

**External edits can break a valid plan.** A policy change might newly forbid two classes of cargo already loaded. Detect and publish the exact violation. Block new conflicting claims, preserve prior receipts and trigger remediation. Avoid testing that the entire database is violation-free before every unrelated admission. Define the conflict partition and how a request that repairs a shortfall can proceed.

### How general should the engine be?

Start with a small catalog of typed constraints. Each supplies a normalized set of claim rows, the affected keys, a check that returns concrete blockers, and transitions for hold, release, promotion and retirement. The shared resolver owns ordering, generations and atomicity. A new constraint should never need its own scheduler.

A useful next experiment is an indexed **violation relation** inside DDIR. A calendar rule emits pairs of overlapping booking IDs. A license rule emits over-limit account IDs. A graph rule could reject a proposed dependency edge when its destination already reaches its source. Adding two edges together can introduce a cycle, so validate the whole candidate graph. Reachability may connect an entire partition and make this expensive.

Do not put arbitrary Python callbacks in the serial decision loop. A Python predicate on an older snapshot can miss a concurrent winner. A Materialize view over last cut's bookings has the same gap. A precomputed indexed view is useful for source facts such as forbidden pairs. Competition among new promises must be checked inside the authority choosing the winners. A future custom DDIR rule needs declared dependencies, deterministic output, complete conflict keys and a settlement argument. A solver can propose a plan, but admission must still validate it.

## Execution in DDIR

The current [SDK](../../src/mz_workflows/sdk/app.py) separates pure final workflows from action workflows. [Local allocation](../../src/mz_workflows/ddir/allocations.ddp) supports positive quantities, [final admission](../../src/mz_workflows/ddir/admission.ddp) supports signed legs and protected review holds, and [provider dispatch](../../src/mz_workflows/ddir/providers.ddp) tracks action ownership. None currently implements this combined contract. Avoid simply removing the SDK restriction.

### Keep three identities separate

| Identity | Purpose |
| --- | --- |
| Desk, producer and immutable business ID | One terminal decision, including a rejection or expiry |
| Decision and grant generation | One exact bundle and frozen request. An old return cannot promote a replacement. |
| Registered action, business key and execution ID | One provider operation bound to one grant and payload. Worker slot and epoch only route the reply. |

Issue opaque references on the runtime side. Validate the owner, grant, action, payload and outcome on every transition. An ordinary commit with the same action key must not bypass this policy. Reject an action registered for unguarded use on the same key space. If multiple grants ever share an invocation, require an explicit link such as `ctx.commit(..., requires=reservation)`. The sole-grant shorthand is safe only while that link is unambiguous.

### One closed cut

1. **Refresh evidence.** Consolidate source changes, readiness and scheduled deadlines. Preserve source time separately from worker epochs. Reject stale proposals, including changes restored before reply. Distinguish withdrawal from a temporarily missing join. Expire waiting instructions at equality.
2. **Settle prior work.** Match exact provider replies and outstanding final returns. Apply each authorized release or conversion with its binding. Ignore stale generations and delayed duplicates. An execution already sent keeps its settlement owner across driver edits.
3. **Choose winners.** Revisit affected contenders in [shared priority order](2026-12-15-standing-decisions.md#prioritizing-waiting-orders). Strict order may wait for an earlier visible driver's proof. First fit repeatedly chooses the highest-priority feasible bundle, with stable ties. Reconsider an earlier request when a settled credit opens room. A provisional sale cannot open room. All producers of overlapping claims must participate.
4. **Publish and wake.** Install the winning generations and claim rows together. Resume only owners with new answers. Dispatch linked actions through the existing slot, budget and authority checks. Emit a permanent output only when the final return and settlement agree.

The graph can record a new suspension and answer using the existing WebSocket pattern. A worker emits a proposed admission and tracked reads. The runtime returns a grant or expiry on replay and attaches a protected execution to the grant. The final marker carries the reference through the same channel. No separate client ingress, Python lock or workflow journal. A preinstalled rule can act at the first eligible source cut. A worker-generated request competes only after its proof arrives. Queue order cannot recover a missed quote.

Expose indexed `.waiting`, `.held`, `.executing`, `.unresolved` and `.final` views. Include resource keys, blockers, deadlines, observed terms and decision provenance within the reader's scope. Retain a reverse index from resource or policy keys to affected requests. A blocker disappearing triggers a recheck, never automatic authority. A changed hot partition may require a full scan. Preserve permanent identity fences, prune unreachable tentative evidence through maintenance and measure retained state.

### Relationship to other forms of admission

| Need | Preferred expression |
| --- | --- |
| All terms already visible and the first eligible cut matters | Install a standing rule over a view |
| Pure computation, permanent result and no intervening work | Keep a single `ctx.finalize` proposal |
| Review answer arrives as an authorized source row | Predeclare `Until` and resolve the exact hold directly |
| Execution or another bounded decision depends on winning | Await `ctx.admit` and resume with the grant |
| Desired state should track changing inputs indefinitely | Keep `ctx.maintain` with its own release semantics |

The common operation is conditional publication of a bundle under a business key. A direct internal booking can combine grant and promotion. A review or an awaited execution separates them. Keep the existing one-cut fast path whenever the decision can be described in advance.

## Validation plan

This is a research proposal. Assume uninterrupted subscriptions and definitive provider replies. Upgrades, recovery and exactly-once delivery across independent external systems are outside the experiment.

1. **Model first.** Extend the [formal model](../../formal/MODEL.md), TLA+ and Lean before changing the engine. Prove unique ownership, no double spend, all-or-none bundles, promotion without double charging, no early credit, and no release after send without a matching outcome. Check mutations that drop the generation, expiry tie, sibling check or withdrawal guard.
2. **Internal grants.** Compare quantities and dock exclusions with a serial oracle. Include two workers competing for the same free interval, adjacent intervals, overlapping siblings, a stale price restored before submission, priority changes, a silent source crossing a deadline and cancellation on the grant cut.
3. **One external execution.** Script success and refusal, withdrawal on each side of dispatch, delayed duplicate replies, a reprice after send, omitted promotion after success and a foreign grant. Require one execution and one eventual receipt for well-formed continuations. Invalid continuations must preserve protection and surface an error.
4. **Non-additive bundles.** Add distinct membership and cargo compatibility. Exhaust small sets of grants and all reply orders. Test the last Ben claim leaving, simultaneous forbidden rows and a conflict in the last leg. Compare with a full recomputation after every change.
5. **Measure costs.** Count touched partitions, candidate rechecks, retained claims, worker round trips and time from execution to released room. Compare the awaited version with direct binding and preset outcomes. Keep the narrower API if a feature needs a second scheduler or cannot preserve a promised invariant.

**Recommendation.** Prototype the trade and the dock together. A quantity alone could hide a sum-specific design. Intervals force the runtime to demonstrate that the same grant, wait, commit and settlement machinery works with a genuinely different conflict test.
