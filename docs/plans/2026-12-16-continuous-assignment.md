# Continuous assignment for materialized workflows

**Decision proposed for the DDIR branch.** Build one kind of shared admission that can move tentative assignments. Start with one request per job and one exclusive slot per resource. Let the application describe *which pairs work*. Let a pool choose among them together. Publish the result as an ordinary keyed view.

The design has a useful division of labor. A solver searches for a better plan. DDIR continuously checks whether the standing plan is still feasible and whether it is still provably optimal. With this policy a travel-time edit alone never needs a solver call. Workflows use the existing action lifecycle to act on the result.

[Two executable studies](../../research/ddir/planning/) test the checks against exhaustive search. They run independently of the installed engine. The SDK and runtime changes below are proposals.

[Additional use cases and evidence](2026-12-16-assignment-use-cases.md) covers assignments that stay unchanged while their alternatives change, two-sided quotas and [an executable DDIR explanation](2026-12-16-assignment-use-cases.md#a-note-for-astra-on-ddir-explain).

## A morning at a dispatch desk

One delivery wave has three jobs and three drivers. A driver can take one job in this wave. Alice has a refrigerated van. Bob may have a loading permit. Carol is free.

| Job | Confirmed drivers | Tentative assignment |
| --- | --- | --- |
| A, restricted loading bay | Alice | Alice |
| B, refrigerated | Alice | Waiting |
| C, standard | Bob, Carol | Bob |

Dispatch has two questions. Would confirming Bob's permit for A help? Would qualifying Alice for C help?

A search for alternate drivers **for B** misses the answer. Proving Bob can deliver A would allow this exchange.

```text
B takes Alice  →  A takes Bob  →  C takes Carol
```

All three jobs get drivers. Qualifying Alice for C alone changes nothing. If Carol calls in sick, neither question can increase coverage. If A has already been released to Alice for pickup, the exchange is forbidden.

This is the product opportunity. **A dispatcher can see the one missing piece of evidence that would free a refrigerated van, even when that evidence concerns a different, already covered job.** The system can also tell when to stop chasing it.

A second use case is field service. Each engineer has one afternoon visit. A customer site requires a badge, another requires a specific certification. An agent can investigate whether a badge record is missing from the directory. A confirmed credential changes eligibility. Jobs that need two engineers simultaneously or involve overlapping time ranges fall outside this model.

## What is shared with maintain and admission?

| Concept | Contract |
| --- | --- |
| Request | An active job wants any one of its eligible slots. It can stay unassigned. |
| Allocation | Admission decides who owns each slot. A tentative allocation can move within this pool. |
| Maintained action | A worker reconciles a reversible external effect for the selected target. Its receipt describes what actually happened. |
| Protected allocation | An exact assignment has crossed the dispatch boundary. Both endpoints leave the movable problem. |
| Commitment | Existing `commit` semantics apply to an exact action target. Permanent receipts survive later changes to the plan. |

The [current local allocator](../../src/mz_workflows/ddir/allocations.ddp) already accounts for replacement deltas. The [admission program](../../src/mz_workflows/ddir/admission.ddp) already treats related choices as a unit. The missing capability is **reassigning several tentative owners together**. The [worker scheduler](../../src/mz_workflows/ddir/assignment.ddp) assigns compute slots and has no role in this business policy.

A pool must exclusively control its slots. Mixing its allocations with independent capacity claims against the same supply requires a shared admission authority. Initially reject overlapping registrations. Give a reusable physical vehicle a fresh slot ID for each disjoint wave. Never free capacity by deleting a permanent receipt.

## Proposed SDK

Define a pool once. Use indexed application views for the requests, slots and eligible pairs. Keep a row for a job with zero options. Its absence means withdrawal.

```python
dispatch = app.matching(
    "dispatch",
    requests=deliveries,        # (wave, job)
    slots=driver_shifts,        # (wave, slot)
    eligible=qualified,         # (wave, job, slot, travel_minutes)
    group_by="wave",
    cost="travel_minutes",
)

@app.workflow(over=dispatch.assigned, maintain=[draft_route])
async def plan_route(ctx: Ctx, row: Assignment) -> Draft:
    return await ctx.maintain(
        draft_route,
        Route(row.job, row.slot, row.generation),
    )
```

Each wave is independent. A slot identifies a single driver's commitment for that wave. An eligible row describes a complete acceptable choice. Create that view from business rules such as certifications and driving distance. If a workflow must interpret a document, publish its verified decision as an input to eligibility. Ordinary input changes should not require Python to enumerate every possible driver again.

`draft_route` is keyed by job and supports update and undo. It is an internal draft, safe to replace independently. A provider that treats a draft as exclusive possession of the driver needs the [handoff protocol](#where-atomicity-ends) first.

Expose the following projections over the same accepted plan.

| View | What a consumer can infer |
| --- | --- |
| `assigned` | One current assignment per covered job, including slot, generation and protection status. |
| `waiting` | Active, uncovered jobs. Distinguish no eligible slot, competition for slots and pending search. |
| `status` | Per pool, whether inputs are complete, the current plan is feasible, coverage is maximal and the full score is certified. |
| `exceptions` | A protected assignment has lost valid support, or an external operation has an unresolved outcome. |

A caller reading these inside a workflow gets the same pin as other reads. A cost or proof change alone does not create a new assignment generation. The result of `await ctx.maintain` is still the provider receipt. A plan row alone cannot certify delivery.

### Why start with a view instead of one_of on maintain?

Two workflows independently awaiting a winner must expose **all** their alternatives while suspended. If a resumed workflow publishes only its selected driver, the engine loses the other edges that make later exchanges possible. If the set of choices depends on the outcome of that same choice, the plan can oscillate.

A separate request relation has an independent lifetime and is visible even for waiting jobs. Authors can use it with no external action at all. Later, add an SDK convenience for `ctx.maintain(action, one_of=...)` only if it can lower to the same persistent request, preserve every alternative across awaits and declare a stable identity before receiving a result. Never silently make an ordinary maintained action movable.

## Which solution wins?

Start with a named, exact policy for a single pool and wave. A job has no more than one slot and a slot serves no more than one job. Only current eligible edges may be selected. First set aside protected assignments and remove both endpoints. For the remaining graph, optimize in this order.

1. Cover the largest possible number of jobs.
2. Among those plans, retain as many exact pairs from the opening plan as possible.
3. Among the remaining ties, minimize total integer travel minutes.

These priorities are deliberately strict. A move that covers one additional job can displace many drafts. Saving travel alone cannot displace a single still-feasible pair if full retention is possible. A new high-priority job has no right to evict an existing job at equal coverage. There is no starvation guarantee. If those terms are wrong for a business, choose a different explicit policy or keep [ordered admission](2026-12-15-awaitable-admission.md). Keep priority classes, aging and priced disruption out of the first API.

An exact tie permits any optimal plan. Use a deterministic solver with stable ID order for reproducible trials. A certificate proves the declared score only. It does not certify a canonical choice among ties. Once the plan is accepted, retention protects that choice on an unchanged graph.

**Why the opening plan matters.** With A on Alice and Bob idle, both drivers can deliver B. A depth-first search may try Alice first, move A to Bob and give B to Alice. Assigning B directly to Bob fills both with zero moves. Our [existing planner](../../research/ddir/ideas/matching.py) can make this avoidable move. Merely finding a maximum matching leaves the business question open.

### A shortcut that changes the design

**Once the current plan is the retention baseline, we need only a coverage test to keep it.** Remove invalid movable pairs first. If no additional job can be covered, retaining every remaining pair already wins the second objective. No different matching of that size can retain all those pairs. Travel cost has no remaining tie to break.

This saves substantial machinery on the common path. If travel minutes change but eligibility stays the same, skip search altogether. On eligibility edits, use the two reachability searches below. Only a possible gain in coverage requires a weighted solve. Check the weighted proof **against the old baseline before adopting the new plan**. Rebasing first would let a solver give itself credit for its own unnecessary moves.

For example, when Bob is idle and already qualifies for B, assigning B to Alice and moving A to Bob reaches maximum coverage. It fails the retention objective against the opening plan. Once published it would be self-justifying. The acceptance check is the point at which we can still prevent that mistake.

This also exposes a product choice. If dispatch wants to trade one driver change for an hour of travel savings, use a finite switching cost instead of strict retention. Then the shortcut disappears, and keeping the weighted proof live between edits becomes more valuable. Test that policy separately.

### The score as an assignment problem

Use integer weights. Let `N` bound the number of pairs a pool can select and `C` bound an edge's travel minutes. Choose stable bounds for a wave. Reject out-of-range input and check arithmetic before compiling the score.

```text
retain = N*C + 1
fill   = N*retain + N*C + 1
weight(job, slot) = fill + retain * was_selected(job, slot) - minutes(job, slot)
```

One retention bonus exceeds the entire possible travel difference. One fill exceeds all possible retention and travel differences combined. Maximizing the sum gives exactly the stated order. With N = 3 and C = 8 the bonuses are 25 and 100. DDIR uses signed 64-bit integers. The experiment also caps each proof value at one billion. Use staged optimization if the bounds do not fit.

The [Google OR-Tools assignment example](https://developers.google.com/optimization/flow/assignment_min_cost_flow) shows the unit-capacity network formulation. An implementation can send one flow per job with a zero-reward unassigned option. A mandatory perfect assignment would incorrectly fail on shortage. Prefer an exact bipartite matcher that supplies vertex potentials. A generic min-cost flow adapter must translate its result and prove it passes the same checks.

## Keep the proof of the plan live

The useful question after a small edit is often **can we keep what we already have?** Re-solving a wave on every travel update defeats much of the reason to use DDIR.

A solver can return a number for each job and each slot along with its plan. These numbers are mathematical bounds, unrelated to provider charges. The [LEDA weighted matching interface](https://leda.uni-trier.de/leda/guide/graph_algorithms/bipartite_weighted_matching.html) demonstrates this separation between producing and checking a solution. The [DDIR checker](../../research/ddir/planning/certificate.ddp) maintains four conditions.

1. Every chosen pair is eligible and no endpoint occurs twice.
2. Each endpoint has a nonnegative price. An unused endpoint has price zero.
3. For every eligible pair, the two prices sum to at least its weight.
4. Every chosen pair meets that bound exactly.

Why does that work? Any assignment can count each endpoint at most once. Its total weight cannot exceed the sum of all prices. The chosen assignment reaches the sum. No other assignment can beat it.

Suppose a job has Alice at weight 8 and Bob is idle. Its proof assigns 6 to the job, 2 to Alice and 0 to Bob.

| New weight for Bob | Result |
| --- | --- |
| 4 | The proof still holds. Keep Alice without a solver call. |
| 7 | The bound 6 fails. Alice still wins. A new proof of 8 for the job and 0 for Alice suffices. |
| 9 | Bob wins. The old matching remains feasible but loses optimality. |

The numbers illustrate generic weights. Under the strict retention policy a pure travel change cannot by itself justify moving a fully retained plan.

**A failed proof means unknown.** Keep every feasible assignment. Use the coverage shortcut when applicable, otherwise ask for a replacement proof or plan. If eligibility vanishes, withdraw invalid movable pairs immediately. A missing proof must never trigger external undo on its own.

### Carry the solution into the next cut

Use the opening and closing distinction in [Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) and our [state experiment](2026-12-16-materialized-state.md). Evaluate proposals against one opening plan. Publish the winner now. Use it as the retention baseline at the next business cut.

Adopting the winner changes the weights. There is a cheap way to preserve its proof. Increase the job price on each newly selected pair by the retention bonus. That pair stays tight. Edges losing their bonus become easier to cover. Other bounds only loosen. This works because each job has just one selected edge and the graph and base costs remain the same across this bookkeeping step. Recheck against any later input change.

With strict retention, the standing coverage check makes keeping these rebased prices optional. The experiment tests rebasing so we can compare both designs. The two studies supply snapshots to the checks. Persisting the plan and scheduling a solver from the deltas are integration work.

## Ask questions that can change coverage

The [second DDIR program](../../research/ddir/planning/opportunities.ddp) takes a feasible matching and candidate pairs that a permitted investigation might confirm. It uses the [alternating path characterization of maximum matching](https://algs4.cs.princeton.edu/code/edu/princeton/cs/algs4/BipartiteMatching.html).

Direct unused eligible edges from job to slot. Direct assigned edges from slot back to job. Follow the arrows from every waiting job. Separately, follow the arrows backwards from every spare slot.

- If the first search reaches a spare slot, an exchange is already possible. Request a repair and suppress questions for that pool.
- Otherwise coverage is maximal. A missing pair improves coverage by one exactly when its job is reachable from a waiting job and its slot can reach a spare slot.

Any new path increasing coverage must cross the new edge. Conversely the two searches supply a prefix and suffix for such a path. They cannot overlap while coverage is maximal, since an overlap would already connect a waiting job to a spare slot. This is why we need two reachability calculations instead of a separate optimization run for every question.

For the dispatch example the forward search finds jobs B and A. The reverse search finds slots Carol and Bob. The candidate A to Bob connects the two. This is a practical use for a model that can interpret a permit document.

```python
# Proposed library over the pool. The candidate view links each possible
# pair to a specific piece of evidence that could establish eligibility.
questions = dispatch.coverage_questions(candidate_permits)

@app.workflow(over=questions, loops=[permit_reader])
async def investigate(ctx: Ctx, question: PermitQuestion) -> Assessment:
    return (await run_agent(
        ctx, permit_reader, question.document, bindings=question
    )).output
```

Group questions by document, scope and revision. Check the extracted evidence under the application's qualification policy. Make confirmed findings independently available for their evidence lifetime. If confirming a permit removes its question, withdrawing the finding along with the question would immediately recreate it. The [judgments study](../../research/ddir/ideas/judgments.ddp) separates evidence from demand. A late answer to a withdrawn or superseded document cannot authorize a driver.

The theorem covers **one added edge**, equal value per fill, no other constraints and a fixed set of protected endpoints. Two useful questions may compete for the same spare slot. Two individually useless answers may help together. A document can establish several edges. Do not sum the gains or describe a negative result as evidence that the document is worthless. This query also ignores travel-only savings.

## Runtime contract

A pool owns one logical plan. A business cut contains all changes for one closed source timestamp, or an eligible plan or protection decision. An idle dataflow tick, worker registration or stale reply cannot advance the plan revision.

```text
indexed views → jobs, slots, eligible edges → DDIR validation and scoring
                    ↑                                  ↓
             verified evidence                 solve requests by pool
                    ↑                                  ↓
           targeted investigations             stateless solver
                                                       ↓
assigned, waiting, status ← DDIR accepts a complete plan and proof
```

1. **Project inputs.** Use one consistent cut from the [bridge](../../src/mz_workflows/ddir/bridge.py). Validate unique IDs, complete sources, one weight per pair, pool membership and cost bounds. Keep isolated jobs and slots. On incomplete input, retain ownership, block new promotions and sends, and expose an unavailable status. Missing data cannot stand for cancellation.
2. **Check existing authority.** A protected pair stays occupied even if its job disappears or its credential is withdrawn. Surface the conflict and prevent unsafe dispatch. Require an explicit resolution. Drop withdrawn or ineligible movable pairs as a set. Keep the still-feasible subset as the baseline. Advance membership generations on withdrawal and re-entry, even for an equal target.
3. **Resolve protection first.** A dispatch request must identify the current job, slot, exact target and generation. Require fresh supporting evidence. A valid protection request wins over a competing rearrangement in that cut. A request against an already invalid pair fails. This ordering is a deliberate change from the [standalone exchange experiment](../../research/ddir/ideas/promotion.ddp), which tests promotion after exchange. Protect *before* allowing pickup. A report that a driver has already departed is too late to enforce the boundary.
4. **Maintain the checks.** Exclude protected endpoints. Keep the feasible baseline if coverage is maximal. A passing weighted proof suffices too. Otherwise request one solve per unsettled pool. Do not block input writes. Coalesce superseded work. Use a stable per-pool order for competing replies. Start with a whole wave. Component-level repair later requires old and new edges to handle splits and merges.
5. **Accept a complete proposal.** The solver reads a pinned graph and returns a complete matching, its proof and the input, policy and opening-plan revisions. Stage rows under an immutable proposal ID with an explicit completion header, including for the empty plan. Validate against trusted weights. Reject a stale revision, malformed proof, missing protection or duplicate endpoint as a whole. Only one proposal may advance an opening revision. Keep the old feasible subset on rejection. The [owner resolver](../../src/mz_workflows/ddir/resolver.ddp) protects a single owner and cannot by itself arbitrate this exchange.
6. **Publish once.** Keep the generation of unchanged pairs. A moved pair receives a fresh identity even after A to B to A. Publish the plan delta and proof status at one pin. Feed [workflow witnesses](../../src/mz_workflows/ddir/inputs.ddp) directly. Give derived keys revision guards for permanent decisions, including disappearances. Keep provider authority checks at send time. Only maintenance may reclaim unused proposal rows after all readers and outstanding effects have released them.

Input churn can starve a slow solver under strict revision checks. Distinguish reuse of an already accepted certificate from publication of a delayed proposal. Start with strict checks on the latter. Measure rejection rate before allowing revalidation across changed revisions. A score proof alone cannot establish that old business evidence is still authorized.

### Where atomicity ends

DDIR can exchange three **internal** assignments at one timestamp. Three independently delivered API calls are observable at different times. Updating B before removing A's reservation could double-book Alice. A cycle of two external holds might have no safe first move.

Start with advisory assignments and independently reversible drafts. For binding dispatch, persist protection for the selected generation before issuing an external command. A proposed API could bind a dispatch authorization view to the pool and let a workflow over protected rows call `ctx.commit`. Promoting an identical existing action reuses its receipt under [the current rules](../../README.md#declare-actions). If the carrier needs a separate dispatch operation, give that operation its own idempotent identity.

For external reassignment require an atomic provider exchange or a separately specified release and reacquire protocol. An unconfirmed release still occupies the slot. Block the affected endpoints during uncertain handoff. Independent `maintain` calls and saga compensation cannot guarantee an atomic swap. Keep exclusive remote handoffs out of the first release.

## Why this design over the alternatives?

| Approach | What we take from it | Decision |
| --- | --- | --- |
| [Timefold repeated planning](https://docs.timefold.ai/timefold-solver/1.x/responding-to-change/responding-to-change) | Pin work that cannot move, allow unassigned jobs and price the disruption of changing a published plan. | Closest broader model. Use it as a comparison when richer scheduling constraints matter. |
| [Incremental answer set solving](https://potassco.org/clingo/) and [optimization statements](https://potassco.org/guide/language/) | Rules can specify admissible sets and preferences declaratively. | Useful when complex logical exceptions dominate. A new general-purpose language is a large cost for one-to-one assignment. |
| Pure DDIR path repair | An augmenting path can increase coverage. Reachability gives a reusable diagnostic. | Use for coverage and questions. Simultaneous paths may conflict, and local repair alone gives no minimum-disruption guarantee. |
| [Online matching with replacements](https://arxiv.org/abs/1707.06063) | Choosing shorter augmenting paths can bound reassignment work in an arrival model. | Our inputs include removals, pins and price changes. We have no such bound for these workloads. |
| Exact weighted matching plus maintained proof | Separate potentially expensive search from cheap local checks on the standing plan. | Preferred first experiment. Keep admission authority in DDIR and benchmark search separately. |
| [OR-Tools CP-SAT](https://developers.google.com/optimization/cp/cp_solver) | Rich business constraints and explicit feasible, optimal and unknown outcomes. | Consider for teams, bundles and intervals. A feasible response alone cannot satisfy an exact optimality contract. |

Keep ordered admission for first-come rights, irrevocable trades and quantities already promised. Keep ordinary `maintain` for one known target. A multi-stop vehicle route, a nurse roster with rest rules and a trade that debits several accounts need more than one-to-one matching. The proof above does not generalize to arbitrary constraints.

## Evidence and decision gates

The [enumerator](../../research/ddir/planning/domain.py) visits every 3-job, 3-slot graph and every feasible opening matching for that graph. This weights graphs with more feasible openings more heavily. These are exhaustive tiny cases, not a production workload.

| Check | Observed result |
| --- | --- |
| 512 graphs, 5,504 graph and opening pairs | 4,480 openings had a possible coverage gain. DDIR identified all of them. |
| Existing depth-first repair versus exact retention at maximum coverage | 1,959 original pairs lost versus 1,089 necessary. In 774 cases search order cost at least one avoidable move. |
| 4,365 missing edges across the 1,024 already maximum openings | Re-solving separately found 1,881 gains. DDIR returned exactly that set. |
| Weighted plans with one synthetic cost schedule per case | All 5,504 exhaustive optima passed the certificate check, including after changing the retention baseline. |
| Adversarial inputs and live edits | Tested duplicate claims, missing, negative and loose prices, absent eligibility, conflicting endpoints, loss of a proof without loss of optimality, and a real improvement. |

The [proof tests](../../research/ddir/planning/test_certificate.py) derive prices from known optima. The [question tests](../../research/ddir/planning/test_opportunities.py) assume already feasible residual plans. Both run the real vendored DDIR server with one and four workers. We have no measurements of solver performance, proof reuse on real traffic or external handoff safety.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run python -m research.ddir.planning.domain
uv run pytest -q research/ddir/planning
```

### Recommended implementation sequence

1. **Build a shadow dispatch board.** Connect a real exact matching solver to the two DDIR checks. Use the three-job example, withdrawals, protected jobs, pool splits and a busy depot trace. Compare ordered first fit, existing repair, full exact re-solve and reuse of proven plans on identical closed inputs. Track coverage, lost pairs, travel, proof reuse, stale proposals, time to a certified plan, CPU and retained state. If proof maintenance costs more than solving again, keep the pool API and use full solves for that workload.
2. **Specify the authority boundary before integration.** Extend the formal model, TLC and Lean with per-pool revisions, simultaneous exchange, protection races and exact generations. Check exclusivity, conservation, stale rejection, no silent loss of protected work, and independence from empty worker epochs. Test mutations that remove each guard. Require agreement with exhaustive optima on small traces.
3. **Integrate read-only outputs, then drafts.** Drive a real Materialize subscription through DDIR and the WebSocket worker. Exercise a delayed solver, delayed promotion, source unavailability, withdrawal, an empty replacement and identical targets returning with fresh generations. Test no draft churn on a proof-only change. Keep live dispatch disabled until the protection and provider contract is verified.
4. **Evaluate questions against real work.** Compare investigating all missing credentials, only those for waiting jobs, and the two-search result. Measure additional fills per confirmed document and per model call. Stop if the candidate universe is too expensive to construct or the evidence rarely changes outcomes.

**Recommendation.** Proceed with the shadow dispatch board. Defer a general constraint language, automatic agent authority, remote swaps and changes to the meaning of ordinary `maintain`. Compare the coverage shortcut, a maintained weighted proof and a full re-solve under realistic churn before choosing the runtime path.
