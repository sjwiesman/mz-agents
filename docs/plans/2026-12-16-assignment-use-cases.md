# Which decision should the workflow watch?

[Continuous assignment](2026-12-16-continuous-assignment.md) publishes the chosen plan. An operations team also needs to know **which decisions have alternatives, where one extra resource would help, and what evidence explains the result**. These answers can change while the plan stays exactly the same.

**Recommendation.** Keep the existing proposal for one-to-one dispatch. Add read-only views for alternatives and capacity, then support integer quotas on both sides. Keep one assignment per distinct pair. Test the first application on ambiguous remittances and the second on review workloads. Use DDIR's [explanation transform](#a-note-for-astra-on-ddir-explain) to retrieve supporting inputs on demand.

This is research on the DDIR branch. The [experiment](../../research/ddir/planning/quotas.ddp) checks a supplied feasible plan. It has no authority to spend, post cash or contact a customer.

## Three cases worth building

### 1. Which payments actually need investigation?

Two equal payments arrive for two open invoices on the same account. The remittance notes are incomplete. Either payment could cover either invoice. The desk proposes P1 to I1 and P2 to I2. A new document later rules out P1 to I2.

| What a workflow can see | Before the document | After the document |
| --- | --- | --- |
| Selected pairs | P1 to I1, P2 to I2 | P1 to I1, P2 to I2 |
| Alternatives consistent with matching both payments | The payments can swap invoices | None |
| P2 to I1 viewed in isolation | Eligible | Still eligible |
| P2 to I1 in a plan matching both | Possible | Impossible, because P1 would have nowhere to go |

A workflow subscribed only to selected pairs would see no change. A workflow subscribed to **ambiguity** can update the review case for both payments when one document arrives. If the evidence is withdrawn, reopen the ambiguity. This is useful even when every item already has a proposed match.

[Oracle documents ambiguous matches](https://docs.oracle.com/en/cloud/saas/account-reconcile-cloud/suarc/admin_trans_match_about_match_rules.html). Our proposed addition checks alternatives across the whole group. Keep three distinct labels for eligible pairs.

| Label | Meaning at the current cut |
| --- | --- |
| `forced` | Every plan matching the maximum number of pairs includes this one. |
| `optional` | Some maximum plans include it and others omit it. |
| `excluded` | No maximum plan includes it. |

These labels ignore travel costs, retention and tie-breaking. A deterministic tie-break can select a winner without adding evidence. **Forced means necessary under the declared assumptions.** A missing invoice, bad candidate filter or incorrect assumption that both payments belong to this group can still lead to a wrong answer.

Use the [cash application agent](../../examples/agents/cash_application/app.py) for a shadow trial. Restrict the study to positive, equal-amount, one-invoice candidates within one complete account and currency group. Group related alternatives into one investigation. Keep the existing case owner when possible and flag splits or merges for review. Let the agent look for independent remittance evidence that distinguishes the alternatives. Preserve the current explicit-reference checks, review fingerprint, independent approval and ledger revision checks. Keep partial payments, credits and multi-document receipts on their existing path. [Real remittances can cover parts of several invoices](https://docs.oracle.com/en/cloud/saas/financials/26c/faofc/guidelines-for-applying-receipts-and-on-account-credit-memos.html).

**Trial metric.** Count avoidable duplicate investigations and cases resolved by one new document. Reviewers should be able to see an actual competing assignment and the assumptions behind it.

### 2. Who should take one more review?

[OpenReview](https://docs.openreview.net/how-to-guides/paper-matching-and-assignment/how-to-do-automatic-assignments/how-to-run-a-paper-matching) describes demand per submission, reviewer load limits and conflicts. The same structure applies to procurement approvals, change reviews and batches of model evaluations requiring distinct reviewers.

A needs two reviews and B needs one. Dana and Eli each have capacity for one. Both can review either item. Fran can review neither. Dana and Eli are assigned to A.

| Single change | Extra review assignments possible |
| --- | ---: |
| Increase Dana's quota by one | 1 |
| Increase Eli's quota by one | 1 |
| Increase Fran's quota by one | 0 |
| Establish that Fran can review A | 1, by moving Dana or Eli to B |

The desk can ask one person for relief. Once that person agrees, the other request loses its purpose. The gains are separate what-if questions and cannot be added together. The graph also enforces that the same person cannot review A twice, even if they have spare capacity.

A possible SDK over the [review reminder example](../../examples/workflows/reviews/app.py) follows. View and argument names are illustrative.

```python
reviews = app.matching(
    "reviews",
    requests=submissions,
    slots=reviewers,
    eligible=conflict_free_pairs,
    group_by="round",
    demand="reviews_needed",
    capacity="max_reviews",
)

@app.workflow(over=reviews.capacity_gains, maintain=[staffing_case])
async def flag_shortage(ctx: Ctx, gain: CapacityGain) -> Case:
    return await ctx.maintain(staffing_case, StaffingRequest(round=gain.round, reviewer=gain.reviewer))
```

Group the gains by round before contacting people. The example maintains internal cases, and a separate policy would choose whom to contact. Protect accepted assignments. On withdrawal, keep the identity and reminder generation of every unchanged pair.

**Boundary.** Maximizing reviews placed differs from maximizing submissions with a complete panel. Four assignments could cover two papers twice or four papers once. If fairness requires one review for each before a second, add decreasing rewards per additional review. If only a complete panel has value, use a separate grouped decision model. Quotas alone cannot enforce it.

### 3. Which jobs justify opening a specialist queue?

[Zendesk routing](https://support.zendesk.com/hc/en-us/articles/4409149119514-About-omnichannel-routing) uses availability, capacity and, depending on the plan, skills and deadlines. Consider a bilingual team. All German speakers are busy, but some are handling English cases. One more English-only seat could allow a bilingual responder to pick up a waiting German case.

A utilization dashboard shows a busy team. The capacity view identifies **which additional seat would actually clear work**. An agent can retrieve shift availability or check a missing skill record for the specific alternatives. Exclude conversations already in progress from reassignment. Each protected conversation consumes one unit of that responder's capacity.

Use a rolling queue of tentative assignments and freeze the exact pair when an agent accepts. The count-only model cannot rank tomorrow's request below a case about to breach its SLA. Add deadline classes before retention, wake the pool at class boundaries, and specify whether unaccepted work can move. Test against the simpler queue using deadline misses and changes per case. If every agent can serve every case, ordinary queueing is usually enough.

## Other workloads and the smallest useful change

The links describe real requirements. The proposed adaptations are our own.

| Workload | Concrete decision | Fit and smallest change |
| --- | --- | --- |
| [CI runner assignment](https://docs.github.com/en/actions/reference/runners/self-hosted-runners) | Move an unstarted Linux build off the only GPU runner before dispatch. | Unit matching works within a dispatch wave. Treat runner acceptance as protection. Compare with simple label routing. |
| [Studio reservations](../../examples/workflows/studios/app.py) | A flexible team can use either studio. A second team needs the soundproof room. | Unit matching across studios for one fixed period. Publish the actual alternative to explain a proposed move. |
| [Freight recovery](../../examples/agents/freight/app.py) | Two lanes can use the same standby trailer. Which load avoids the most loss? | One pool across competing lanes. Rank by total avoided loss before retention if a valuable load should displace a draft. The coverage shortcut then stops being sufficient. |
| [Warehouse sourcing](https://learn.microsoft.com/en-us/dynamics365/intelligent-order-management/fulfillment-returns-optimization) | Redistribute 60 units of one SKU across three warehouses after stock changes. | Allow quantities on each pair and linear unit costs. A fixed fee per shipment or a limit on the number of sources needs additional discrete choices. |
| [Order consolidation](https://help.shopify.com/en/manual/fulfillment/setup/order-routing/understanding-order-routing) | Keep a three-item basket together when a warehouse can ship everything. | A complete bundle consumes several SKU balances. Three independent matches can split the order. Use atomic bundle admission or a richer solver. |
| [Airline upgrades](https://www.aa.com/pubcontent/en_US/aadvantage-program/answers-support/upgrades-for-status-members.html) | Allocate available seats while respecting an established upgrade order. | Enforce priority entitlements ahead of coverage or keep ordered admission. Maximum count alone can skip the entitled traveler. |
| [Field service](https://docs.timefold.ai/field-service-routing/1.38.x/visit-service-constraints/visit-time-windows) | Fill one cancelled appointment or replan an entire day's route. | A fixed, independent visit window fits. Travel between visits makes choices depend on sequence. Use a routing solver for the full day. |
| [GPU training](https://kueue.sigs.k8s.io/docs/concepts/all_or_nothing/) | Launch a job only if all its workers can run together. | Reserving individual devices can strand half a job. Require grouped placement, readiness and release. Keep this outside pair matching. |
| Agent evaluation and escalation | Allocate two different assessors per high-risk answer, with per-assessor call quotas. | Distinct pairs with quotas work for unit calls. Correlated model families, minimum expertise mixes and variable token charges need explicit additional constraints. Enforce actual spend at admission. |

## What changes in the engine?

One request can use up to its demand. One resource can serve up to its quota. An eligible pair can be used once. Both bounds default to one. Keep the public assignment identity at **(pool, request, resource, generation)**. Use the pair for identity while it is live. A release and later reacquisition gets a fresh generation. Never let a quota resize rename surviving assignments.

Subtract protected use at both endpoints and remove the protected pair itself. The endpoints may have other free units. A quota cut below existing protected use requires an exception. If a cut makes movable assignments infeasible, select a feasible repair before exposing the analysis. Treat unavailable input as unknown. An empty set of alternatives on an incomplete graph is misleading.

The [DDIR study](../../research/ddir/planning/quotas.ddp) uses the residual graph of a flow network. Give each job an incoming arc with its demand, each eligible pair a unit arc and each resource an outgoing arc with its capacity. Show a forward direction for spare capacity and a reverse direction for use that can move.

1. A path from the source to the sink means we can already add an assignment. Output `repair` and suppress all other conclusions for the pool until that is fixed.
2. A resource reachable from the source would gain one assignment from one extra unit of quota. A new pair helps when its job is reachable from the source and its resource can reach the sink.
3. A pair is optional when its residual arc lies on a directed cycle. Reversing the cycle exchanges assignments without changing the count. Two maximum flows differ by a circulation, so every changed unit pair must participate in such a cycle. Include cycles through the source or sink to account for unmatched endpoints.

The [allowed edges literature](https://arxiv.org/abs/1107.4711) treats unit matching. The [flow decomposition and optimality argument](https://courses.csail.mit.edu/6.854/20/Notes/n09-mincostflow.html) explains the extension. The reference computes all reachable pairs. For larger pools, compare two directional searches plus strongly connected components with full closure. A dense closure can have quadratic size.

**What remains valid.** For maximum count followed by retention, a feasible opening plan with no way to add another pair still wins. For a selected plan with different weights, distinguish alternatives that preserve count from those preserving the entire business score. The latter need a valid optimal flow and cycles of zero reduced cost. Do not let a preference for yesterday's draft hide ambiguous evidence.

**What must change.** The original one-to-one weighted checker cannot certify general quotas unchanged. A saturated unit pair has its own upper bound, even when both endpoints have room. For a weighted extension, check nonnegative endpoint prices, zero prices on slack endpoints and a nonnegative bonus per saturated pair. Require each weight to be covered by the endpoint prices plus its bonus, with equality on selected pairs and zero bonus elsewhere. Summing quota times price plus bonuses bounds every assignment. A plan meeting those conditions attains the bound. The proof extension still needs implementation and tests. If a pair can carry multiple units, its two residual directions can form a meaningless immediate reversal. The unit-pair ambiguity test must change too.

## A note for Astra on DDIR explain

DDIR can turn a program into another program that answers a query about one output row. The result is a set of rows from each input sufficient to reproduce that output. This can give an agent the inputs relevant to a particular exception without sending an entire account, queue or graph.

In the payment example we asked **why is P1 to I2 a possible alternative?** The [live test](../../research/ddir/planning/test_explain.py) ran the same [program](../../research/ddir/planning/quotas.ddp) normally and with the server's `explain` transform. Of 14 source rows, it returned eight.

| Returned inputs | Why they matter |
| --- | --- |
| Two payment rows and two invoice rows | Establish their endpoints and quotas. |
| Two selected pairs | Show what can be undone. |
| Two cross-pair eligibility rows | Show the exchange. |

Replaying those eight rows regenerated the queried alternative. The unrelated third payment and invoice were absent. **So were the eligibility records for the two original selections.** The program assumes a feasible plan and uses selected pairs directly for its reverse arcs. A reviewer approving a transaction would still need the omitted checks. A sufficient explanation need not be minimal, be the only explanation, or form a complete valid business snapshot.

This suggests three separate questions for the SDK.

| Question | How to answer it |
| --- | --- |
| Why did this result appear? | Ask `explain` for supporting rows at the relevant cut. |
| Why is my job missing? | First publish a positive diagnostic such as a waiting job with its blocking constraints. Explain that row and include completeness evidence for absence. |
| Which change would improve the plan? | Compute a counterfactual such as `capacity_gains`, then explain the resulting positive row. |

The [server interface](../../vendor/differential-dataflow/interactive/server/README.md) adds a `query` input shaped as `(key, (value, query_id))`. The [rewrite](../../vendor/differential-dataflow/interactive/src/explain/mod.rs) targets the first export, uses an iterative scope and exports `demand:<source>` sets. It strips the query ID when combining results. Isolate queries that need separate attribution or access control. Reapply row and field permissions before sharing any evidence. Retain original input multiplicities on replay. Removing the query retracted demand in the test.

The vendored transform supports nested iteration in this example but rejects feedback variables at the program root. Feed the opening plan as an explicit input to a separate diagnostic program. This explains a decision given its state. It does not reconstruct the sequence of earlier choices that produced that state. Measure the extra dataflow and retained traces before enabling it broadly. See also the [upstream sufficiency tests](../../vendor/differential-dataflow/interactive/tests/explain.rs).

## Verification and next decision

The [enumeration tests](../../research/ddir/planning/test_quotas.py) run one case per maximum opening on every 3 by 3 unit graph, plus one maximum opening for each 2 by 3 graph with every endpoint quota set independently to one or two. This gives 3,072 cases. Both one and four DDIR workers agreed with exhaustive enumeration.

| Question | Result |
| --- | --- |
| Which eligible pairs occur in every, some or no maximum plans? | 3,831 forced, 6,252 optional, 912 excluded |
| Which single missing pairs add one assignment? | 4,875 of 10,509 |
| Which single resource quota increases add one assignment? | 702 of 9,216 |

The counts include repeated graphs with different openings. They test correctness only. They predict neither return on investment nor the cost of explaining large real pools.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run pytest -q research/ddir/planning
uv run python -m research.ddir.planning.test_quotas
```

Start with the one-to-one ambiguity view and a scoped explanation for treasury reviewers. Then add quota-based staffing suggestions. Compare against a simple queue on actual rounds before investing in a general solver. An application should be able to use these views even when it never lets the system change an external assignment.
