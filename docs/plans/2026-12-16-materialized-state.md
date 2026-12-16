# Let workflows define what a view remembers

**Proposal for the DDIR branch.** Give an application a way to define a relation whose next value depends on its previous value. Expose the result as a regular view. Keep loops over sets inside the dataflow. Start with a library for reachability and a library for recording a cohort at a particular event.

**Start with supplier quality.** A model reads a notice and writes a handful of rules. The dataflow checks those rules, applies them across shipments, and measures what they got wrong. The most useful result of the experiment was a question the dataflow knew to ask the model.

[Run the prototype](#reproduce-the-experiment) or read the [three Python policies](../../research/ddir/state/cases.py). These experiments use the vendored server. Nothing here changes the installed SDK or runtime.

## A failure worth designing around

A supplier says that Line 7 packaging has weak seals and that weak seals can lead to moisture damage. The quality team has already associated the notice with Line 7 and a moisture test. It wants a watch list for open shipments and evidence of how well its rules work.

In a live OpenAI run, the model returned a valid, incomplete answer.

```text
weak seal  →  possible moisture damage
```

A shipment comes in with only its production line known. Can this rule ever flag it? We can answer that question **before a single shipment arrives**. Start at the moisture test and follow every rule backwards. We reach weak seals. We never reach Line 7. The dataflow has found an input on which the program cannot do its job.

The [demo](../../research/ddir/state/demo.py) passes that specific gap and the previous rules back for one reassessment. In a live trial the gap remained, so the demo stopped for review. With clearer instructions about identifying both production lines and defects, a fresh run returned both links. This is one small example of a model failure, with no estimate of its frequency.

```text
Line 7  →  weak seal  →  possible moisture damage
```

A path proves that the rule can fire. A fabricated path would pass too. Keep the predictions in shadow evaluation, separate from shipment holds. The [existing quality workflow](../../examples/agents/quality/app.py) can continue to contain known exposures.

### One program, three questions

The model emits a list of pairs chosen from a fixed vocabulary. Each pair means that the first trait suggests the second. The model supplies data to a fixed interpreter. Python constructs this plan once.

```python
# Which lines mentioned in the notice cannot reach the test?
covered = targets.reverse().expand(rules.reverse()).reverse()
p.output("gaps", scope.without_keys(covered))

# Which shipments reach the test right now?
risks = facts.expand(rules).reverse().where_keys(targets).reverse()
p.output("live", risks)
```

Here `facts` holds (shipment, trait), `rules` holds (trait, trait), and `targets` holds (trait, test). The prototype runs one notice and one target at a time. `expand` follows zero or more edges, keeping the original key. The backward query starts with (test, trait). The forward query starts with (shipment, trait). They share the same operation.

The third question needs memory. **What did we predict before we knew the answer?**

```python
enrolled = p.state("shipment", "lot")
forecasts = p.state("shipment", "trait")

fresh = dispatch.without_keys(enrolled).without_keys(checked)
cohort = enrolled.union(fresh)
frozen = forecasts.union(risks.where_keys(fresh))
enrolled.set(cohort)
forecasts.set(frozen)

scored = cohort.where_keys(checked)
p.output("misses", defects.where_keys(scored).minus(frozen))
p.output("false_alarms", frozen.where_keys(scored).minus(defects))
```

Record everyone assessed, including shipments with an empty forecast. A completed inspection certifies the full result for this test. Until then, silence says nothing. A shipment first seen with its inspection already complete is too late to enroll. Inspection corrections update the score. Rule corrections leave the forecast alone.

| Closed batch | Current risk | Forecast at dispatch | What we can conclude |
| --- | --- | --- | --- |
| Dispatch 101 from Line 7 and 102 from Line 8 | 101 | 101 | Both were assessed. Neither has a score. |
| Withdraw the notice | None | 101 | No open alert. The original prediction survives. |
| Inspect both and find damage only on 102 | None | 101 | 101 was a false alarm. 102 was a miss. |

The next useful model input is a **specific counterexample**. For instance, does the report for 102 mention a shared sealing machine? A proposed link to that machine could affect many shipments. Compare a candidate and incumbent on the same future dispatches. Keep the policy version, supporting facts and test scope with each frozen prediction. Deduplicate investigation requests by evidence and revision. These extensions are proposed. The prototype stops at the error relations and already implements the earlier coverage check.

This is a useful boundary for agents. A bulletin change may need interpretation. A shipment, a withdrawal, a new route through the rules, or a corrected inspection can all change the answer without another model call.

## The two kinds of iteration

[Frank McSherry's Beyond IVM](https://github.com/frankmcsherry/blog/blob/master/posts/2026-11-20.md) gives us the first distinction. An opening balance is available during a batch. A transition produces the closing balance. Publish the closing balance now and carry it forward. A whole collection can participate in a transition, including decisions that depend on multiple accounts.

| Question | DDIR mechanism | Example |
| --- | --- | --- |
| What should survive until the next batch? | Outer `var` and `set` | The forecast at dispatch |
| What follows from the current facts, however many hops it takes? | Nested iteration to a fixed point | Every risk implied by a notice |

The [vendored language](../../vendor/differential-dataflow/interactive/LANGUAGE.md) supports both. The agent application is our extrapolation. Ordinary reachability can also run in recursive SQL. The benefit here is composing that query with a transition on the same closed input, then using both results directly in workflow decisions.

A **cut** is the complete set of input changes for one logical time. Let `X[t]` be the current input after those changes. Let `S[t]` be the state at the start of the cut.

```text
closing = transition(S[t], X[t])
output  = project(S[t], X[t], closing)
S[t+1]  = closing
```

All state reads see the opening value. All assignments take effect together. To see today's answer, use the expression passed to `set`. Publishing the opening relation would put the output one cut behind. A nested expansion settles within this calculation. It never advances business time.

The [compiler](../../research/ddir/state/plan.py) supports sets of integer pairs with named domains. Each state has one assignment. It rejects domain mismatches and cross-plan references. Inputs are signed changes to bags with nonnegative multiplicities. Set membership collapses duplicate support. A deletion removes support. It only undoes a past decision when the transition says so.

`entered()` is a library expression. Save the previous input and subtract its pairs from the current set. Equal rows removed and restored within one cut never left. An occurrence that must count separately needs its own identity. On startup the opening set is empty, so rows in the first complete snapshot count as arrivals. Unavailable data must suspend the transition.

The only recursive operation in the prototype is finite reachability. The step adds reachable pairs until no new pair appears. It cannot invent values. Cycles terminate, removing an edge can retract results, and another path can keep a result alive. Keep thresholds, negation and choices outside this loop. An arbitrary Python callback, an LLM request or an action has no place in the iteration.

## Two other places the same operations earn their keep

### Collections across invoices

[Invoice reminders](../../examples/workflows/dunning/app.py) end when an invoice is paid. Suppose account management wants a review after two distinct broken payment promises since the last explicit clearance. A late payment can remove a missed promise from the live view. Its history still matters to the customer relationship.

```python
p = Plan()
missed = p.input("missed", "customer", "promise")
cures = p.input("cures", "customer", "clearance")
prior = p.state("customer", "promise")

strikes = prior.union(missed.entered()).without_keys(cures.entered())
prior.set(strikes)
p.output("review", strikes.at_least(2))
```

Two customers can have identical empty unpaid views. One broke two promises and needs review. The other paid on time. A workflow over the review view can maintain one case per customer, even when the invoices have gone.

A clearance wins a tie with a new miss. A standing miss stays cleared until it leaves and reappears. A standing clearance cannot wipe out later misses. If an old ID can disappear and return because of a source repair, use an explicit occurrence ID and a clearance boundary from the source. The snapshot alone cannot distinguish repair from recurrence. If the source already exposes the full history and clearance times, start with a SQL view.

### Trading across linked desks

Extend the [trading example](../../examples/workflows/trading/app.py) with a circuit breaker. A breach freezes its origin until a fresh authorization arrives while that breach is clear. A desk that shares a guarantee inherits the block for as long as the link exists. Links can form cycles.

```python
prior = p.state("desk", "incident")
halted = prior.without_keys(releases.entered()).union(breaches)
prior.set(halted)
affected = halted.reverse().expand(links)
p.output("blocks", affected.reverse())
```

Freeze A, with A guaranteeing B and B guaranteeing C. Prices recover. A stays frozen. Remove A's link to B and both B and C can reopen, provided no other frozen desk reaches them. Storing the complete expanded set as tomorrow's state would wrongly keep them frozen. **Remember the cause. Recompute its live consequences.**

This time a live breach wins a tie. The clearance order follows from the expression. There is no conflict-policy flag. Each incident ID is unique to its origin. The result is a set of (desk, incident) reasons. A workflow can explain them, and admission can eventually check their absence. This experiment has no authority to block a booking. A real booking must check the current guard inside admission, including same-cut changes, and still satisfy the existing capacity checks.

## What the SDK should expose

The experiments suggest **one addition to workflow authoring**, a way to define a stateful view before registering workflows. Keep `ctx` as the interface for reading a pinned view and declaring work. A single customer history can serve many consumers, including times when no Python invocation exists.

Here is the proposed integration. The executable experiment uses `Plan` and integer ports in place of `app` bindings.

```python
# Define once at application setup.
p = app.relations()
misses = p.pairs(broken_promises, key="customer_id", value="promise_id")
clears = p.pairs(clearances, key="customer_id", value="clearance_id")
opening = p.state_like(misses)
closing = opening.union(misses.entered()).without_keys(clears.entered())
opening.set(closing)
reviews = p.view("reviews", closing.at_least(2), row=Review)

# Run on a stateless worker. Review has customer_id and count.
@app.workflow(over=reviews, maintain=[review_case])
async def collections(ctx: Ctx, row: Review) -> Case:
    return await ctx.maintain(review_case, row.customer_id)
```

The app owns the plan. A state belongs to one named relation, never to an individual worker or invocation. Use business keys for identities. For a many-valued output such as blocks, expose a composite identity or first reduce to a unique row per desk. A missing key and a key whose source is still loading have different meanings.

| Keep in the core | Implement as a library | Defer |
| --- | --- | --- |
| Typed input and output bindings, simultaneous next-state assignment, relational operators, a bounded form of positive recursion | Entered rows, latches, cohort capture, thresholds, reachability, rule coverage and prospective scoring | Arbitrary recursive user code, model-generated DDP, automatic rule promotion, a general SQL replacement |

The prototype implements reachability directly. Wait for a second recursive shape before exposing a general fixed-point builder. Keep ordinary filtering and joins in indexed Materialize views where possible. A previous result can be expressed in this layer even when reproducing it in SQL would require retaining source history.

Use `ctx.compute` when the unit of reuse is a Python answer and its witnesses. Use a relation when many owners share a set that must advance even if no worker is running. Use `ctx.observe` or `run_agent` for external interpretation. Keep irreversible choices under `finalize`, admission and the existing action protocol. Combining these features never authorizes a side effect from inside a transition.

## How to put this into the runtime

1. **Start with one source-driven view.** Add the plan to the app manifest. Compile trusted expressions at install, with typed projections of indexed inputs. Use the [bridge](../../src/mz_workflows/ddir/bridge.py) to take all changes at one closed Materialize timestamp together. Never split a batch or merge distinct source timestamps. Require complete inputs. Start with the collections policy and compare it against a serial reference on the same snapshots.
2. **Define a business tick.** The [pump](../../src/mz_workflows/ddir/engine.py) also advances DDIR for worker completions, timers and feedback. Gate every assignment, including the hidden state in `entered()`, on a complete relevant source cut. Otherwise hold the opening state. For a blocked source, withhold dependent outputs and resume on the next complete snapshot. Test repeated progress, empty feedback, two changes at one timestamp and a blocked source becoming ready. A worker reply alone must never cause another business transition.
3. **Make outputs real dependencies.** Feed closing rows directly into [input and witness maintenance](../../src/mz_workflows/ddir/inputs.ddp) and publish their changes through the existing mirror. Pin reads at the same epoch as other views. Never subscribe to the mirrored copy to drive the plan. A changed result invalidates consumers. Equal results cut off propagation. For permanent decisions, generate revision guards in the dataflow for derived keys, including disappearance and A to B to A. Test a delayed worker across a new trading block against the [resolver](../../src/mz_workflows/ddir/resolver.ddp). Keep admission checks in the same cut.
4. **Add a separate candidate rule relation.** Accept a verified worker output at a later closed boundary, scoped to tenant, bulletin revision, line and test. Drop stale interpretations. A coverage gap drives a new workflow with a bounded retry policy. Promote a complete candidate only into shadow scoring. In the trial the demo explicitly sequences review before dispatch. For live traffic, distinguish missing coverage from a negative forecast and record how many shipments lacked coverage. Keep the old published version separate from a candidate being repaired. No same-cut cycle through Python.
5. **Prove the boundary before shipping it.** Update the formal model, TLC and Lean for tick gating, simultaneous updates and visibility to guarded decisions. Exercise a live subscription, pinned reads, output withdrawal and review-case release. Then compare the two quality policies on future dispatches with the same labels. Keep raw counts of reviewed, unreviewed and uninspected cases. A selective inspection policy biases scores.

The research program retains strikes until clearance, incidents until release, and all forecasts for the trial. A real trial needs an explicit cohort close and a policy for late corrections. Retire frozen records only once the source cannot re-enroll that shipment and the correction window has closed. There is no recovery guarantee here. After a fresh start, a snapshot of open invoices cannot reconstruct earlier broken promises.

**Decision gate.** Proceed with the source-driven slice. Stop if inserting arbitrary empty worker epochs changes the result, or if consumers cannot read a consistent cut without a round trip through the mirror. For agents, advance only if the coverage questions and frozen counterexamples help a reviewer find real omissions. Measure false alarms, misses, coverage and model calls separately. A rule that flags everything can have perfect reachability.

## Reproduce the experiment

From this checkout, build the vendored server and use the export printed by the build script.

```sh
scripts/build_ddir.sh --release
export MZ_WORKFLOWS_DDIR_SERVER="$PWD/vendor/differential-dataflow/target/release/ddir_server"
uv run pytest -q research/ddir/state
uv run python -c 'from research.ddir.state.cases import trading; print(trading().compile())'
```

[Tests](../../research/ddir/state/test_state.py) use scripted replies for deterministic agent behavior. They run real DDIR programs on one and four workers. The trading comparison checks 100 seeded batches against an independent graph search. A tail check starts with 1,000 forecasts, removes a rule on which just one shipment depends exclusively and observes one live retraction and zero forecast edits. This measures visible deltas. It says nothing about internal work, latency or throughput.

For the live trial set `OPENAI_API_KEY` in a local `.env` file, then run the following command. It sends a synthetic notice and possibly one clarification to OpenAI. It requires no Materialize instance.

```sh
uv run --extra openai --env-file .env python -m research.ddir.state.demo
```

The trial uses the actual `run_agent` worker and evidence verifier with a local exchange. DDIR runs both directions of the rule graph and keeps the cohorts. Python moves the verified rules into the trial and supplies synthetic business changes. The production bridge, worker WebSocket, scoped multi-policy evaluation and automatic dispatch of repair questions remain integration work.
