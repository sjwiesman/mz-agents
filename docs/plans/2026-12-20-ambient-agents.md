# What should an ambient agent keep doing?

Research proposal for the DDIR branch, December 20, 2026. [Runnable experiments and recordings](../../research/agents/README.md) · [Earlier harness comparison](2026-12-20-agent-harness.md) · [Original loop proposal](2026-12-20-loop-api.md)

The [second round of experiments](../../research/agents/pressure.md) tests the limits of these recommendations. It adds behavior-based review of standing instructions, several alternatives per specialist and planning around uncertain receipts.

The [third study](2026-12-20-responsibilities.md) follows five applications for a simulated month and proposes separate lifetimes for goals, proposals and operations.

**Start with a promise to the user.** “Keep working on this until it is resolved. Ask me once when my decision matters. If something changes, show me what changed. If you already acted, tell me what actually happened.”

A concrete test is an assistant handling a delayed shipment. The customer asks to be notified when a replacement is available. An operator authorizes a temporary hold. A specialist checks a waiver for the assigned dock. The customer changes the address, a carrier withdraws an offer, and a second order competes for the same space. Someone clicks an approval in an old tab. The provider takes a booking but the response never arrives.

A useful harness has to remember **different things for different lengths of time**. The waiver interpretation might be reusable tomorrow. The approval might be worthless in a second. The booking might have to survive every subsequent correction. A transcript alone leaves the application to reconstruct all three.

I would start with **a support and operations desk that owns open cases**. Make a small, good model interface available everywhere. Put the distinctive work into keeping requests for action current across people, agents and changing evidence.

## Where demand and difficulty overlap

There is no single reliable ranking of ambient agents. These sources measure different populations and different units.

| Evidence | What it suggests | Limit |
| --- | --- | --- |
| [Anthropic's API study](https://www.anthropic.com/research/measuring-agent-autonomy) attributes nearly half its sampled tool calls to software engineering. It classifies only 0.8% of actions as apparently irreversible. | Take engineering seriously. Give agents useful reversible work such as preparing changes, opening reviews and maintaining temporary resources. | Tool-heavy sessions dominate the count. The sample does not measure customer demand or the safety of autonomous writes. |
| [LangChain's survey of 1,300+ professionals](https://www.langchain.com/resources/state-of-agent-engineering) reports customer service at 26.5%, research and analysis at 24.4%, and internal workflow automation at 18%. Quality is a leading barrier. | Treat support as a primary product, with analysis as one ingredient. Include both customers and internal reviewers in the workflow. | A vendor survey of practitioners, with one primary use case per response. |
| [Measuring Agents in Production](https://arxiv.org/abs/2512.04123) reports 20 case studies and a survey of 86 practitioners. 68% execute ten steps or fewer before human intervention. | Make short autonomous stretches, good intervention points and resumption easy. A job can stay open for weeks while each investigation takes two calls. | The results describe sampled deployments. Ten is no universal turn limit. |

To choose experiments, I would weigh **how often evidence changes while work is pending**, **how costly an obsolete action is**, and **whether we can tell from the resulting state that we did the right thing**. These criteria also tell us when an ordinary SDK is enough.

| Job people want done | What makes it hard | What I would offer | Evidence or example |
| --- | --- | --- | --- |
| Resolve a return or cancellation | Customer and company both act. A return scan, new message or existing refund can overtake a queued command. | One case per order, pending requests that can be withdrawn, one irreversible refund identity. | [Intercom](https://www.intercom.com/learning-center/ai-agents-that-take-action), [τ²-bench](https://arxiv.org/abs/2506.07982) |
| Handle an inbox or calendar in the background | Notifications become noise. “Cancel” could mean silence alerts or cancel a paid order. | Interpret intent once. Maintain a watch with a clear off switch, quiet periods and a reason for each interruption. | [LangChain email assistant](https://github.com/langchain-ai/agents-from-scratch), [per-user heartbeat](https://docs.langchain.com/langsmith/javascript/managed-agents-heartbeats) |
| Turn an issue into a reviewed release | The code, required checks and review basis keep changing. A green answer can describe the old head. | Let a coding harness own the sandbox. Own the cross-system release decision, including rollback readiness. | [GitHub Copilot tasks](https://docs.github.com/en/copilot/how-tos/copilot-on-github/use-copilot-agents/kick-off-a-task), [stale reviews on protected branches](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches) |
| Triage and contain an incident | One fault creates hundreds of cases. Recovery may arrive during diagnosis. Unneeded pages consume attention. | Share a scoped finding. Keep containment and team-specific authorization independent of slow inference. | [AWS DevOps Agent](https://docs.aws.amazon.com/devopsagent/latest/userguide/production-operations-autonomous-incident-response.html), [quality containment example](../../examples/agents/quality/app.py) |
| Process invoices, collections and cash | Payments, disputes and corrections arrive independently. Customers should never get a reminder for an already settled invoice. | Keep disputed actions out of the queue. Separate document understanding from balances, settlement and sending. | [Cash application](../../examples/agents/cash_application/app.py), [dunning](../../examples/workflows/dunning/app.py) |
| Secure a scarce slot, inventory or booking | Two agents want the last unit. A quote expires while somebody thinks. A reservation reveals new facts. | Approved standing limits and deterministic competition where we control inventory. Provider confirmations elsewhere. | [Standing decisions](2026-12-15-standing-decisions.md), [merchant checkout responsibilities](https://developers.openai.com/commerce/guides/accept-payments) |
| Handle employee access or vendor onboarding | A role change can invalidate a queued approval. A temporary grant must be withdrawn even if another step is blocked. | Separate owner for current entitlement, explicit expiry and revocation, review tied to the resource and approver. | [Thinkingbox business workflows](https://arxiv.org/abs/2608.19741), [Feldera permission views](https://docs.feldera.com/use_cases/agents/) |
| Investigate, research or prepare a briefing | Diverse sources benefit from parallel inquiry. Shared context and coordination are costly. | Bound independent research, publish findings with evidence and refresh just the affected ones. A one-off briefing may need no live owner. | [Anthropic's research system](https://www.anthropic.com/research/multi-agent-research-system), [multi-agent failures](https://arxiv.org/abs/2503.13657) |
| Operate a browser or desktop for hours | Partial progress, stale screens and lost acknowledgements are hard to distinguish. | Delegate a bounded task with checkpoints to a specialist. Require a business receipt for completion. | [Long-running harnesses](https://www.anthropic.com/research/effective-harnesses-for-long-running-agents), [TheAgentCompany](https://arxiv.org/abs/2412.14161) |
| Answer questions or analyze a static dataset | Correct sources, retrieval, context selection, reproducibility. | Support a typed call, tools and a short investigation. Add a watch only if the user wants an ongoing answer or an action. | [Deep Agents](https://docs.langchain.com/oss/javascript/deepagents/overview) |

The last column mixes deployed product patterns, research benchmarks and repository examples. It is evidence of a workflow or difficulty, not adoption data for each row. We have no measured market demand for autonomous freight booking. Freight is a particularly good test of competing claims, deadlines and irreversible effects.

## What is already good elsewhere?

I reviewed documentation, research and design notes. The experiments compare ways of structuring our own harness. They are not head-to-head benchmarks of the systems below.

| Design to borrow | Where I would use it directly | Where I would try to improve the experience |
| --- | --- | --- |
| [LangSmith heartbeats](https://docs.langchain.com/langsmith/javascript/managed-agents-heartbeats) and [Temporal ambient agents](https://temporal.io/blog/orchestrating-ambient-agents-with-temporal) | A personal assistant checks many loosely specified tasks periodically. A schedule is easy to explain and works without change feeds. | Make “this has stayed true for five minutes” and “the best eligible option changed” expressible without repeatedly asking a model. A heartbeat remains a useful fallback for incomplete sources. |
| [OpenAI tool approvals](https://developers.openai.com/api/docs/guides/agents/guardrails-approvals), [Pydantic AI deferred tools](https://pydantic.dev/docs/ai/tools-toolsets/deferred-tools/) and [Vercel step preparation](https://ai-sdk.dev/docs/agents/loop-control) | Let a model ask for a specific capability, gather typed arguments, limit its choices and pause for review. | Collapse repeated requests for the same live review. Remove the review when the facts change. Make the eventual send check the same evidence. |
| [LangGraph interrupts](https://docs.langchain.com/oss/python/langgraph/interrupts), [Trigger.dev waits](https://trigger.dev/human-in-the-loop-ai-agents) and [Restate workflows](https://docs.restate.dev/harness/workflows) | A long-running process needs durable waits, retries, crash recovery or explicit human callbacks. These are strong choices today. | Refresh affected work while the human is away. A workflow developer should be able to read a finding and have a changed dependency reopen exactly the relevant decision. Our branch needs a real recovery story before it can substitute for durable execution. |
| [Deep Agents planning and files](https://docs.langchain.com/oss/javascript/deepagents/overview) and [Restate delegation](https://docs.restate.dev/ai/patterns/multi-agent) | Open-ended tasks with large artifacts, isolated contexts or handoffs that must survive interruptions. | Publish one live finding for many independent teams. Changing one team's policy should not trigger another investigation. Transferring ownership of a case is a different operation from consulting a specialist. |
| [CocoIndex Agents](https://raw.githubusercontent.com/cocoindex-io/cocoindex/main/examples/cocoindex_agents/DESIGN.md) and [incremental dependencies](https://cocoindex.io/blogs/changelog-111-131/) | Reusable turns, handles for large results, subagents and updating derived artifacts. | Follow a derived answer through review, contention for a resource, authorization and a permanent receipt. Incremental inference on its own is already well explored. |
| [Feldera agent views](https://docs.feldera.com/use_cases/agents/) and [live model scoring](https://docs.feldera.com/use_cases/model_scoring/) | A model defines what to monitor. A maintained query emits changed work. A fingerprint identifies the features a returned score covers. | Track dynamic reads made through ordinary Python tools, including calls to other agents. Distinguish when a score can be reused from when a particular person may authorize a specific operation. |

**The strongest competitor is a good application assembled from these parts.** A durable actor, a SQL view and an idempotent provider can implement much of this. The opportunity is to make the relationship between a changing answer, an outstanding request and a settled effect understandable from local application code. That is a hypothesis about composition and usability. None of the individual mechanisms needs a claim of novelty.

## How much control should the model have?

Treat **who decides what to do next** and **what keeps the job alive** as independent choices. One model call can leave useful work running for months. A ten-turn investigation can be over in seconds. A service can have thousands of open cases and no pending inference.

| Controller | Good fit | What we learned by running it |
| --- | --- | --- |
| Typed model call | An ambiguous message or document, all relevant evidence cheap to supply | [One full question](../../research/agents/compare.py) matched 13 of 16 labels. Rechecking uncertainty reached 14, with a new mistaken denial. |
| Model chooses which evidence to fetch | Many expensive sources, sparse relevance, genuine uncertainty about the next question | In our small fixture the unrestricted investigator never read anything. Restricting the legal choices made its path valid, but it always stopped after one read. Keep this available. Require a reason to pay for it. |
| Independent specialists, deterministic join | Different permissions, expertise, latency or reusable terms | [The same cases](../../research/agents/judgments.py) yielded 12 of 16. A short circuit saved three logical calls. Splitting two cheap questions had little value. |
| Shared specialist | Many consumers depend on the same authorized interpretation | [Four teams](../../research/agents/shared.py) maintained the same ticket sets with 3 observable executions instead of 10 in the installed SDK. |
| Model chooses a standing watch | Language is varied and the set of permitted future triggers is small | [Support routing](../../research/agents/inbox.py) matched 20 of 20 labels versus 14 for a keyword baseline. Even those correct answers produced 12 wrong final watches in 24 races under last-completion-wins. |
| Model chooses actions and reacts to receipts | Open-ended paths where the next useful move depends on what the provider reveals | [Raw receipt operator](../../research/agents/desk.py) released every hold. A manager with a specialist and a revised prompt reached all nine expected outcomes, with seven redundant reviews. |
| Code chooses phases, model interprets observations | Familiar business process with ambiguous evidence | The same desk reached all nine outcomes with 14 logical questions versus the manager's 70. This is the baseline to beat when the workflow is known. |
| Model suggests bounded instructions, dataflow admits them | Short opportunities, competing agents, exact arithmetic | [Four approved requests](../../research/agents/mandates.py) competed for five slots. A single valid quote fit the first and third orders. No model had to win a timing race. |

The [lab report](../../research/agents/README.md) includes the failures, assumptions, recorded choices and reproduction commands. We sampled one small model on authored cases. Identical prompts shared answers. Some interventions were developed in response to failures. The strongest evidence here is the effect of changing a deterministic rule **under identical replies**. Model rankings and success percentages should be treated as prompts for further experiments.

### Three decisions I would build around

**1. A watch is useful even when the model is asleep.** A support assistant should be able to choose “watch for the refund to post” once. A maintained query handles subsequent payment updates. Start with registered watch types and typed parameters, an explicit owner, a cancellation path and an exclusive deadline. The application specifies whether it cares about current truth, a transition, continuous truth for a duration, or the first eligible opportunity.

| Job | Meaning of the trigger | If it becomes false before a worker wakes |
| --- | --- | --- |
| Keep a review ticket open | Current truth | Withdraw it |
| Page on a sustained outage | True continuously for five minutes | Cancel the timer on recovery. Start over for another outage. |
| Record a threshold crossing | First matching event in an interval | Retain the evidence. Check separately whether an alert is still wanted. |
| Take an authorized unit from our own inventory | First admitted allocation | Retain the receipt. Changing the request cannot give the unit back. |
| Reserve an external slot | Opportunity to ask the provider | Recheck at send, then rely on the provider's answer |

At a synthetic two-tick delay a five-tick heartbeat captured 60 of 100 opportunities, an eligibility trigger 80, and an already installed local matcher recorded all 100 even when the complete history arrived together. [Timing details](../../research/agents/timing.py) matter here. The matcher owns a local ledger. No harness can guarantee retroactive acceptance by a third party.

**2. Review belongs to the proposed business operation.** The model can request review twice, two specialists can agree, or the user can click twice. Give the reviewer one current request per business operation and opening. Reusing an active approval reduced the replayed manager's human requests from 16 to 9, with identical model choices. When the facts change we must know whether to refresh that item, replace it or permanently retire it.

The [standalone DDIR review](../../research/agents/review.ddp) has a deliberately strict rule. An approval covers the operation, terms, evidence revision and continuous period of eligibility. Withdrawal ends that period. Restoring the same terms opens a new one. The original click cannot authorize it. The current state's positive grant must still be present. This is useful for a release gate, a booking or a payment exception. A lower-risk task might allow an explicit standing mandate over a range instead.

**3. A receipt becomes an input to the next decision.** A hold can reveal the dock. The dock can invalidate the waiver. A release must complete before another hold if overlap is forbidden. A lost acknowledgement can require looking up the original operation even after permission for new work is gone. A pre-send refusal, a known provider rejection and an unknown outcome need different continuations. An ambiguous send freezes conflicting work until reconciled. An exception owner must remain able to read receipts and resolve the operation after the original case closes.

This is where the current branch has the most work to do. The [runtime](../../README.md#where-ddir-differs-from-sql) checks offers and tracks receipts, but requires an uninterrupted installation. The [desk](../../research/agents/desk.py) simulates recovery by lookup. It cannot establish a restart or exactly-once guarantee for external effects.

## A layered API to try

The smallest public interface I would test is a typed computation plus the existing workflow vocabulary. This is a design sketch. The lab programs run without these additions.

```python
# A model can choose a bounded subscription. The task binds the audience privately.
choose_watch = judgment(
    app, name="choose_watch", task=InboxTask, prompt=customer_request,
    model=small_model, output=WatchChoice,
)

# Optional investigation over ordinary read-only helpers.
investigate = agent(
    app, name="investigate", task=ReturnCase, prompt=describe_return,
    model=case_model, tools=[tool(carrier_scan), tool(interpret_policy)],
    output=Recommendation, limits=Limits(turns=5, calls=4),
)

# One application-specific helper projects a live finding to its consumers.
@app.compute(calls=[investigate])
async def assess(ctx: Ctx, case: ReturnCase) -> Finding:
    result = await ctx.compute(investigate, case)
    return finding_for_review(result)
```

Use the same invocation for both definitions. A caller can publish a result as a workflow when it has a shared audience and lifetime. A direct specialist gets its own narrower grants. A user can call it in isolation and test it with one recorded request. Keep the model adapter unaware of the workflow and keep the standard agent free of write authority.

The interesting new interface is for the author who needs approval. Give the request a typed basis and keep the inbox visible as data. For example, here is the design for a one-refund-per-return case.

```python
# Proposed registrations. A revision includes every term that matters to the approver.
refund_review = app.review(
    proposals=refund_proposals, grants=refund_grants, votes=refund_votes,
    key=lambda p: p.return_id, basis=lambda p: (p.revision, p.amount, p.currency),
)

@app.workflow(over=refund_review.approved, reads=[orders], commit=[issue_refund])
async def refund(ctx: Ctx, approval: ApprovedRefund) -> Status:
    order = ctx.rows(orders)[approval.return_id]
    if not approval.covers(order):
        return needs_new_review()
    return await ctx.commit(issue_refund, approval.request)
```

Here `approved` must be a **current** view, guarded through dispatch. The [research program](../../research/agents/review.ddp) tests a different endpoint, an irreversible local authorization. It cannot be wired directly to an external refund worker as proof of continuing authority. A production design needs to keep the open review, the revocable permission to send, the actual send decision and the resulting receipt distinguishable. The external provider should receive a stable business key. An attempt number or new review generation must never mint another refund.

| Layer | Contract | What stays out |
| --- | --- | --- |
| Model request | Projected input, bound scope, version, output schema, usage and explicit failure | Tool scheduling and application permissions |
| Helper or tool | Typed arguments, declared dependencies, authorized result projection | Parent write capabilities |
| Optional investigation | Choose a read, consume its result, stop with a typed finding or escalate on exhaustion | Sleep, business deadlines, writes and review history |
| Open case | Current inputs, timers, proposals, review, reversible targets and permanent commitments | Provider prompt formatting |
| Operation and settlement | Recheck authority, allocate or send, retain receipts, reconcile uncertainty | Model discretion about whether an ambiguous send succeeded |

**Implication for loops.** Retain the small `Continue[State] | Stop[Result]` abstraction for ordered computation and the internal investigation. Do not require agent users to register a loop for classification. A request pending review is a present workflow result other code can read. A missing model answer suspends the computation. A completed booking is a business fact. Turning all three into variants of “continue” would make it too easy to give them the same lifetime.

The first capability I would expose below the standard agent is **one typed model choice**. It lets a developer write a custom manager that sees an actual receipt, or switch to a deterministic policy for high-risk steps. Limit cost across the case as well as inside each investigation. A cheap agent restarted by a noisy source can be expensive. Record logical calls, cache hits, actual provider usage and human requests separately.

## What I would build first

1. **A support desk for one delayed order.** Let a customer change intent mid-investigation. Reuse evidence across a watch, a temporary hold and a proposed replacement. Give the operator one inbox with a concrete answer to “why did this disappear?” Measure stale requests, unnecessary contacts, missed deadlines, human minutes and unreconciled sends.
2. **An incident desk as the independent second application.** Many teams share one finding with different permission and response rules. Block inference, inject a recovery, withdraw one team and verify that containment and review follow their own evidence. Measure time to revoke, work amplification and whether any old action escaped.
3. **A release gate as a transfer test.** Consume the output of an existing coding agent. Replace the commit while CI and a human review are pending. Reuse an unchanged analysis when justified. Require fresh authority for the exact release. This tests the design in a high-usage domain without building an editor or sandbox.

Before committing to a public review or watch API, compare each application with a small durable event handler and a maintained SQL view. Count the explicit invalidation paths and independently maintained keys an author needs, then introduce delays, crashes, out-of-order completions, candidate insertions and duplicate commands. A successful design should let the author explain which decision changed, which judgment was reused and which action is already beyond recall.

For evaluation, combine [SentinelBench's attention to latency and resource use](https://arxiv.org/abs/2606.05342) with [Thinkingbox's checks of missing and extra effects](https://arxiv.org/abs/2608.19741). Add repeated independent samples, blinded cases from real operators, and a cold reference using the same replies. Compare at every externally visible transition. In these experiments, judging only final state would have rewarded a desk that abandoned every shipment and hidden seven unnecessary interruptions.
