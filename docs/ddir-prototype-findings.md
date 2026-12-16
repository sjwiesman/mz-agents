# Which decisions should the runtime keep?

**Recommendation.** Start with time-aware views and shared admission. Give an agent a way to leave a small set of acceptable choices behind. Let the same rule that serves ordinary workflows decide which choice can use a scarce resource. Keep the workflow author in control of when a choice becomes a promise.

A delayed shipment makes the distinction clear. A specialist can assess the handling instructions once. A new quote can change which carrier is cheapest without changing that judgment. A free trailer can turn the best acceptable quote into a reservation. A signed dispatch can make that reservation permanent. Only the first question needs the model.

These are isolated experiments on `prototype/comparison`. [Run the comparisons](#reproduce-the-results) or [pick a branch](#branch-index). The installed SDK, worker protocol, `ddir-runtime` and SQL runtime are unchanged.

## What I would build first

| Priority | Capability | Workflow payoff | Agent payoff | Recommendation |
| --- | --- | --- | --- | --- |
| 1 | First qualifying value, continuous episodes and stable intervals | Deadlines, escalations, transient conditions | Preserve important events while models are busy | Return ordinary typed views. Compose a latch and frozen cohorts above them. |
| 2 | One authority for waiting, reservations and final receipts | No double spending across producers | A model can propose options without acquiring permission to spend | Use the same claim rows for direct decisions and awaited execution. |
| 3 | Current, scoped judgments with explicit missing evidence | Share expensive checks between owners | Reuse one answer across many decisions and invalidate it precisely | Start with workflow outputs. Prove the dependency check at admission before using this for external actions. |
| 4 | Ordered alternatives and targeted questions | Choose a fallback without a round trip | Ask for evidence only where the answer matters | Start with indivisible options and independent single-slot choices. |
| 5 | Movable plans and exact promotion | Improve fulfillment before dispatch | Revise plans without repeating judgments | Opt in per resource. Measure reassignment cost as well as fill count. |
| Specialized | Clearing, custom constraints, split fills, policy replay | Express a particular business contract | Explain or compare plans under that contract | Keep separate from the default path. |

The most broadly useful **workflow** feature is a durable result for an event that could otherwise pass between invocations. The strongest **agent** feature is the separation between a reusable judgment and the changing opportunities to use it. Shared admission makes both useful when a decision spends something.

## How the pieces fit

```text
closed inputs ──► live facts and timed views ───────┐
                       │                            │
                       ▼                            ▼
               missing questions ──► judgments ──► eligible options
                                                    │
                           prior promises ──────► admission
                                                    │
                           waiting ◄────────────────┼──► final receipts
                                                    ▼
                                      exact hold and generation
                                                    │
                                    review or external execution
                                                    ▼
                                     release or promote once
```

A *cut* is the set of changes at a source time after the frontier has passed it. Consolidate changes before checking eligibility. A return from Python belongs to a later engine epoch. A rule installed ahead of time can see every closed source cut. A late worker cannot retroactively win a quote.

Three compositions ran end to end within their research harnesses.

1. **Cold-chain incident.** [The view rule](../research/ddir/ideas/test_views.py) uses a threshold with hysteresis, an episode identity, a continuous observation requirement and a frozen shipment cohort. A reading of 80 keeps an existing alarm active without starting a new alarm. A data gap preserves the incident but resets continuous evidence. A second incident gets a new cohort. Advancing the frontier from 1 through 1,000 with no intervening reads still reported the 15-tick threshold at 16.
2. **Shared purchasing.** [The agent study](../research/ddir/ideas/test_agent_options.py) stages supplier IDs through the real Python worker and ledger with scripted replies. One validated list feeds several requests. When two units arrive, one request changes evidence revision in that same cut. It gets nothing. The other two get distinct first and fallback units. The model never chooses the tenant, unit, budget or right to act.
3. **Warehouse assignment.** [The planner and publisher](../research/ddir/ideas/test_comparison.py) exchange a complete set of proposed moves. DDIR checks permission, revision, exclusivity and protected owners before publishing. An authorization for a previous generation cannot promote its replacement. An unchanged hold keeps its generation. A move away and back creates a new one.

The three paths share an identity discipline. Evidence has a scope and revision. A request has a business key. A hold has a generation. A delivery has an operation ID. Reusing one of these as another can turn a refreshed fact into a second purchase or let an old authorization ship a replacement.

## Choosing a workflow API

Use the cheapest path that preserves the required timing and authority. These SDK sketches describe a proposed public surface. The linked studies are executable subsets.

| What the author needs | Choose | What the choice gives up |
| --- | --- | --- |
| Remember the first eligible value | `app.capture` | Capturing a price spends no inventory |
| Know whether something remains true | `app.stable` over a projected value | Later changes retract the live row. Capture the qualification to keep it. |
| Act once for each recurrence | `app.episodes` and a workflow per episode | A new episode needs a confirmed exit |
| Preserve a population at a trigger | `app.snapshot` | Storage grows with the frozen members. Include empty cohorts. |
| Bind one complete decision now | Existing `ctx.finalize` | No intervening external work |
| Catch the first eligible cut that also has capacity | Install `app.admit` over a view | All necessary options and authority must already be available |
| Work after obtaining a reservation | `await ctx.admit` | A continuation costs extra epochs and can delay release |
| Resolve a hold from an authoritative source | Preset outcomes using `Until` | The outcome mapping must be known in advance |
| Keep a reversible external state aligned with live plans | `ctx.maintain` over the selected view | External updates and undo have their own cost and failure modes |

### A timed condition is a view

```python
breaches = app.episodes(unsafe_shipments)
persistent = app.stable(breaches.active, by="episode_id", for_=minutes(15))
reports = app.capture(persistent)

@app.workflow(over=reports, commit=[notify])
async def report(ctx, incident):
    return await ctx.commit(notify, incident)
```

Project the episode identity when duration matters. Project the full quote when price stability matters. A changing payload resets only the latter. Capture one row per episode, with the threshold time and evidence. An ordinary live view is enough when a late consumer should ignore resolved incidents. A generic `ctx.first()` called after a race cannot recover missed events.

There is a subtle time boundary here. A scheduled wake can occur without a clock row at that instant. [The incident rule](../research/ddir/ideas/incident.ddp) carries the start and derives the due time inside the dataflow. A literal join with an input clock pulse would miss that wake. The standalone [capture](../research/ddir/ideas/capture.ddp) and [snapshot](../research/ddir/ideas/snapshot.ddp) probes assume a pulse on the triggering cut. Carry event time through composed operators before shipping a general API.

### A reservation bridges two decisions

```python
@app.workflow(over=orders, admission=desk, commit=[execute_trade])
async def book(ctx, trade):
    grant = await ctx.admit(
        exposure.consume(trade.debit_side, trade.shares),
        exposure.credit(trade.credit_side, trade.shares),
        wait=Wait(until=trade.valid_until),
    )
    if grant.expired:
        return ctx.finalize(trade.receipt("expired"))
    result = await ctx.commit(execute_trade, grant.request)
    if result.rejected:
        return ctx.finalize(trade.receipt("rejected"))
    return ctx.finalize(trade.receipt("booked"), requires=grant)
```

Prefer this spelling when Python chooses among authorized claims. If the registered projection already determines the entire bundle, derive the claims once and let the author write `await ctx.admit(wait=...)`. The runtime must verify the exact bundle, deadline, payload and execution result either way. Limit the initial API to one bundle and one linked execution. A second acquisition while holding the first can deadlock.

[The grant experiment](../research/ddir/grants/README.md) caught the price 4 in a 9 → 4 → 9 Materialize subscription. A grant for 20 shares held 80, the scripted provider honored 4, and the position was then worth 180. Waiting expiry and approval expiry are different deadlines. Once sent, a withdrawal cannot free the hold. An unknown result stays protected. A real venue may refuse a stale quote.

[The preset variant](../research/ddir/ideas/test_preset.py) closes directly on a matching reply. Prefer that path when the result is fully specified. The awaited path needs another Python return and can hold up other buyers after a known fill. I would keep both user expressions and lower them to one transition. Preset settlement is the first integration target because it makes credits visible at the earliest safe cut.

## What the allocation tests changed

**Immediate versus protected.** With 10 buy units free, A wants to buy 30, B sells 20 and C wants to buy 10. Strict priority stops at A. Repeated first fit books B and then A. A single forward scan would book B and C. The [signed DDIR rule](../research/ddir/ideas/test_desk.py) matched the repeated serial choice for 140 orders over 35 changing marks. If B only obtains a review hold, its credit is unavailable. Then C can win. These policies cannot be substituted as an optimization.

**Priority versus throughput.** With 100 units and requests for 80, 40 and 20, strict leaves 20 idle. First fit spends it. Partial fill instead creates a remaining obligation of 20 on the second order. Aging can move a large request forward but cannot accumulate room. A bypass limit deliberately leaves capacity idle. Require an explicit queue policy at the shared resource, including how missing proofs affect precedence. Keep the initial version whole-order only.

**Irreversible versus movable.** [The comparison](../research/ddir/ideas/compare.py) enumerates every three-request, three-unit eligibility graph, with fixed request priority and ascending unit preference. All 512 graphs run in one disjoint DDIR batch for first fit. A Python augmenting-path planner is checked against exhaustive enumeration.

| Objective | Result over 512 graphs |
| --- | ---: |
| Greedy first feasible choice | 1,141 fills |
| Maximum unit matching | 1,236 fills |
| Graphs with more fills | 95 |
| Different plan with no fill gain when solving from scratch | 119 |
| Different plan with no fill gain when augmenting the existing plan | 0 |

Start from the existing feasible plan and search from unmatched requests. Every successful augmentation adds a fill. This avoids gratuitous changes in the tested domain. It does not minimize the number or cost of moves required for a gain. If a customer has already received a promise, protect that assignment. These numbers describe an exhaustive tiny domain with equal weight per graph. They are not a forecast of warehouse utilization or performance.

**Beyond sums.** A calendar needs interval overlap. A seat plan needs distinct users with a reference per job. Cargo needs a forbidden-pair check including siblings. A dependency graph needs reachability across the entire proposed bundle. These checks can all return blockers, but their update costs and permission to release differ. Start with quantities and intervals. Retain contribution identity even when its marginal cost is zero. A minimum staffing guarantee can fail on withdrawal. A cycle of transfers with zero opening balances fails gross funding and can pass authorized net clearing. Require explicit closed membership for such joint promises.

## What belongs in the agent framework

Keep `run_agent` focused on bounded reasoning with typed outputs and staged tools. The current `Decision` already describes an answer and proposals. Use an ordinary workflow to validate and publish them. Give developers helpers for scoped questions, permitted alternatives and evidence requests before adding new model-facing tools.

```python
@app.workflow(over=handling_questions, loops=[screen])
async def assess(ctx, question):
    decision = await run_agent(
        ctx, screen, question.handling_terms, bindings=question.scope
    )
    return decision.output
```

The example is the proposed shape for a read-only specialist. The question key includes tenant, access scope, material terms and revision. Avoid sending internal IDs, full case histories or prices to a handling specialist when they don't affect compatibility. Share the keyed result only among authorized consumers. A price tick can change the winning carrier without changing the question.

### Ask fewer questions

[The screening comparison](../research/ddir/ideas/test_inference.py) covers 1,024 independent lanes with five ranked loads each. Each load is known good, known bad, or unknown with one of those two fixed answers. The optimistic winner treats unknowns as possible for planning. The confirmed winner uses only verified results. When they agree, stop. Otherwise ask about the top unresolved contender.

| Strategy | Questions | Winner agreement |
| --- | ---: | ---: |
| Resolve every unknown | 2,560 | Reference |
| Ask only until the winner is determined | 992 | 1,024 of 1,024 lanes |

That is 61.25% fewer questions in this constructed domain. These are simulated questions, not billed LLM calls. The current freight loop already stops early. The benefit to test against that loop is **sharing answers and scheduling questions across owners**. The shortcut is unsound for coupled assignments where a lower-ranked candidate can free an entire chain of resources.

[One shared call](../research/ddir/ideas/test_attention.py) could unlock 100 of potential savings on three independent lanes. The highest-value individual load could improve its lane by only 50. Funding the shared question first gives an upper bound of 300 versus 50. Neither number estimates the probability of success. Use trusted deadline and urgency first, then potential improvement per cost. Keep the rolling provider budget at dispatch. A high score grants no additional spending authority.

### Decide who should answer

| Situation | Mechanism | Guard |
| --- | --- | --- |
| Assessment missing | Demand one scoped question | Keep the answer alive independently of the demand row to avoid a feedback loop |
| Evidence insufficient | Maintain a document task shared by dependent cases | A completed uncertain assessment should not endlessly reissue the same prompt |
| Different expertise needed | Join independent specialist results | A tariff revision should invalidate only that opinion. Bound delegation and detect cycles. |
| Specialists disagree | Route the exact revision to a human | A reviewer slot is permission to investigate. Approval still needs signed authority. |
| Trusted correction arrives | Scoped, expiring interpretation | Conflicting corrections block use. Never rewrite a final receipt. |
| Opportunity missed | Capture evidence and run read-only policy comparisons | A queue today cannot reconstruct yesterday's eligibility. Missing answers stay unknown. |

A team with scarce reviewer capacity can assign one sticky slot to the document blocking the largest number of cases. Reassigning a person on each ranking change wastes work. By contrast, a model call that has not yet started can safely move down a queue. A dispatched call may still cost money after withdrawal.

### Bound the agent's options

Give a procurement model a catalog of permissible alternatives. Validate its full staged set, including duplicates and unknown IDs. Derive actual targets, prices, limits, approvals and deadlines from trusted data. At admission join the exact current evidence revision, independently checked permissions and live quote. Recheck authority at provider dispatch. In the [scripted trace](../research/ddir/ideas/test_instructions.py), four orders see a one-cut price of 480. Only one qualifies. A withdrawn supplier permission, a deadline tie and a changed evidence key each prevent a purchase. A later answer cannot reclaim that quote.

This is where to draw the SDK boundary. Offer a library that translates validated proposals into option rows. Keep the same admission rule for agents and hand-written workflows. Avoid separate `agent.finalize`, approval ingress, model-defined priorities and a dedicated subagent execution tree. A distinct child workflow becomes useful when a specialist needs independent ownership, output visibility, authorization or a separate lifetime.

## Integration sequence and open risks

1. **Time and evidence first.** Give typed source views a composable way to return live rows, episode keys and receipts. Propagate true event time through sparse schedules. Verify membership changes, duplicates, unknown readiness, cancellation and expiry ties. Enforce unique source keys or block ambiguity at the adapter.
2. **One admission authority.** Normalize a business key, order, alternatives, claims and outcomes for each producer. Start with quantities and half-open intervals. Require a deterministic shared policy. Prove that every release, rejection, replacement and promotion conserves claims. Retain generation fences. The existing owner guard alone cannot arbitrate overlapping producers.
3. **Make preset and awaited settlement agree.** Compare identical traces through both before exposing the combined `commit` and `finalize` API. Confirm a successful execution never frees its capacity through cancellation or formatter failure. Measure protected time and lost opportunities. The prototypes have different input contracts and have not proved this equivalence.
4. **Join agent evidence at the deciding cut.** Carry scope, revision, readiness and validity directly from the live graph. Exercise a stale answer, restored value, lost authorization and a one-cut quote together. The experiments use explicit input revisions. They do not yet derive transitive authorization from production graph nodes.
5. **Add movable plans last.** Validate all changed claims as one proposal with both source and plan revisions. Preserve protected generations. The exchange study checks a supplied source revision for one complete component. It assumes a single plan producer. Test concurrent publishers and remote reservation handoff before widening it.

Keep an independent serial oracle for each policy. Before changing installed semantics, update the formal models and check negative mutations. Benchmark the cost of high-degree contention, repeated first fit, cohort retention and connected-component repair. The studies establish small-domain behavior. They do not measure production latency, solver scalability, real provider accuracy, crash recovery or upgrade safety.

## Branch index

All names below have the local prefix `prototype/`. The [lab](../research/ddir/ideas/lab.py) branch provides a signed-input test harness on top of [awaitable-admission](../research/ddir/grants/README.md). Independent studies fork from `lab`. Compositions inherit their prerequisites. `comparison` collects all of them without modifying the base branches.

| Branch | Executable study | Decision it isolates |
| --- | --- | --- |
| `capture` | [First branch](../research/ddir/ideas/test_capture.py) | Resolve same-time ties and retain the first eligible evidence |
| `episodes` | [Excursion](../research/ddir/ideas/test_episodes.py) | Distinguish a changed reading from re-entry |
| `stable` | [Continuous evidence](../research/ddir/ideas/test_stable.py) | Qualify after a quiet interval, including known absence |
| `latch` | [Hysteresis](../research/ddir/ideas/test_latch.py) | Hold a decision through the middle band |
| `snapshot` | [Recall](../research/ddir/ideas/test_snapshot.py) | Freeze members and preserve empty cohorts |
| `view-sdk` | [Incident rule](../research/ddir/ideas/views.py) | Compile the composition for temperature incidents |
| `standing-admission` | [Signed trades](../research/ddir/ideas/desk.ddp) | Reconsider buyers after an offsetting sale |
| `queue-policy` | [Serial policies](../research/ddir/ideas/queue_policy.py) | Compare strict, bypass, partial fills and aging |
| `preset-settlement` | [Preset outcomes](../research/ddir/ideas/preset.ddp) | Settle without an extra Python invocation |
| `distinct-seats` | [Seat owners](../research/ddir/ideas/seats.ddp) | Keep the charge until the last user reference leaves |
| `compatibility` | [Cargo](../research/ddir/ideas/cargo.ddp) | Check forbidden pairs inside and across loads |
| `graph-constraint` | [Dependency closure](../research/ddir/ideas/acyclic.ddp) | Veto a cycle introduced by an entire proposed bundle |
| `alternatives` | [Ranked options](../research/ddir/ideas/options.ddp) | Choose one complete eligible bundle |
| `assignment` | [Python planner](../research/ddir/ideas/matching.py) | Augment a matching of unit resources |
| `promotion` | [Plan validator](../research/ddir/ideas/promotion.ddp) | Exchange atomically and bind the exact hold |
| `clearing` | [Isolated batches](../research/ddir/ideas/clearing.ddp) | Compare gross and authorized net settlement |
| `shared-judgments` | [Scoped answers](../research/ddir/ideas/judgments.ddp) | Share across owners and handle revocation and TTL |
| `standing-agent` | [Procurement](../research/ddir/ideas/instructions.ddp) | Act within bounded authority after a model run |
| `agent-sdk` | [Worker and options](../research/ddir/ideas/test_agent_options.py) | Join staged choices to competing claims |
| `selective-inference` | [Question demand](../research/ddir/ideas/inference.ddp) | Skip questions that cannot change a winner |
| `attention` | [Call scheduling](../research/ddir/ideas/attention.ddp) | Spend one equal-cost provider token across lanes |
| `specialists` | [Evidence dependencies](../research/ddir/ideas/specialists.ddp) | Delegate, request missing facts and escalate disagreement |
| `review-slots` | [Human attention](../research/ddir/ideas/reviewers.ddp) | Assign one sticky reviewer per tenant |
| `corrections` | [Signed overrides](../research/ddir/ideas/corrections.ddp) | Apply scoped corrections until withdrawal or expiry |
| `counterfactual` | [Python replay](../research/ddir/ideas/shadow.py) | Explain the blockers at a historical decision |

## Reproduce the results

Run these commands on `prototype/comparison` from the DDIR checkout. The standalone experiments need no provider credentials. The complete suite also needs local Materialize as described in the [README](../README.md).

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run python -m research.ddir.ideas.compare
uv run pytest -q research/ddir/ideas research/ddir/grants
MZ_REQUIRED=1 uv run pytest -q tests research/ddir
```

The `@trace` studies run against the vendored DDIR server with one and four workers. The queue policies, assignment planner and historical replay are Python references. Agent tests exercise scripted provider replies and precomputed labels. No real trade, purchase or external reservation is sent. On an individual study branch run `uv run pytest -q research/ddir/ideas` for just its available studies and dependencies.
