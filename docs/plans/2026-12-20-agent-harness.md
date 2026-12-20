# What should an agent keep doing after it answers?

Design study for the DDIR branch, December 20, 2026. The experiments use the existing SDK. The proposed interfaces are sketches.

The [ambient agent study](2026-12-20-ambient-agents.md) takes this further with [runnable prototypes](../../research/agents/README.md), including a freight desk where the model can inspect a receipt before choosing its next action.

**Give the agent a job that stays open.** A dispatcher wants to recover a delayed shipment. While the shipment is open, keep a feasible alternative on hold, ask the right person to approve the current terms, and book once. If a carrier loses its certification during review, find another carrier. If the booking already went through, start from that fact and handle the exception.

That one job needs all three behaviors we care about. It keeps watching, it waits and acts, and it asks specialists for help. The interesting question is what survives a change. A specialist's conclusion can still be useful after an approval has become worthless.

I would make **a typed judgment that stays current** the unit of agent composition. Give the surrounding workflow responsibility for the case, the people involved and the consequences. Let the model choose which evidence to seek and which move to propose. Keep ordinary code in charge of what counts as permission to act.

## A small experiment that changes the API direction

The [gallery](../../tests/examples/answers.py) has four agent definitions. Freight screening, cash interpretation and quality intake each use one model call. The quality dispatcher can ask for one lab lookup. The interesting loop in freight is the Python search over ranked loads. If we designed for the gallery alone, a typed model call and ordinary helpers would go a long way.

I added a [scripted experiment](data/2026-12-20-agent-evidence.py) with a coordinator, a specialist and a human vote represented by an input row. The coordinator asks for certificate evidence. A helper calls a specialist on the document. The workflow separately reads the current certificate and checks the vote before a simulated dispatch. The certificate text stands in for a difficult judgment, and a simple deterministic check lets us know the expected outcome.

Run it twice. In one version the tool returns only `{ok}`. In the other it adds `revision`. The workflow sees the revision in both. The specialist receives the document in both. Each row below counts actual calls to the scripted model providers after the change.

| Input change | Workflow outcome | Coordinator sees only the finding | Coordinator also sees the revision |
| --- | --- | --- | --- |
| Valid certificate 1 | Review 1 | Coordinator 1, specialist, coordinator 2 | Same |
| Valid replacement 2 and approval of 1 in one transaction | Review 2, no dispatch | Specialist | Specialist, coordinator 2 |
| Expired certificate 3 | Ineligible | Specialist, coordinator 2 | Same |
| Original text returns as 4 | Review 4, no dispatch | No calls | Coordinator 2 |
| Approve 4 | Dispatch 4 once | No calls | No calls |
| Total provider calls | Same outcomes | **6** (3 specialist, 3 coordinator) | **8** (3 specialist, 5 coordinator) |

**The smallest useful interface between agents is also a reuse boundary.** The coordinator needs the conclusion. The reviewer needs to know exactly which document was checked. Restoring the original document can reuse both model answers without resurrecting approval 1. If revision itself matters to interpretation, include it and pay for the new question.

There are three independent choices behind that result.

| Choice | Example | What changes when it changes |
| --- | --- | --- |
| What the model can see | Finding, permitted excerpts, selected history | The model request |
| What the model is acting on | Bound shipment, tenant, authorized tools, policy version | Whether an old reply belongs to this task, even with identical visible text |
| What must still be true to execute | Exact load, quote, certificate revision, review generation and current approval | Whether the workflow can act, even with an identical model answer |

Today the [agent](../../src/mz_workflows/agents/__init__.py) puts the entire binding into request scope. The [runtime](../../src/mz_workflows/runtime/evidence.py) also scopes observations by build, owner, provider, version and arguments. Passing the whole live case as a binding can make an unrelated edit expensive. Bind a stable subject and its access scope. Read changing facts where they matter. A private binding can still affect reuse even when its fields never appear in a prompt.

## What to borrow from other harnesses

I compared documented behavior and design notes. The last column is the application work I would expect for this shipment. I did not run the competing frameworks.

| System | What works well | What happens when the certificate changes during review? |
| --- | --- | --- |
| OpenAI Agents SDK | A manager can [call a specialist or transfer control](https://openai.github.io/openai-agents-python/multi_agent/). Even [nested approvals](https://openai.github.io/openai-agents-python/human_in_the_loop/) surface at the outer run. | The default approval identifies a tool call. The application must relate that call to the certificate revision and the reviewer's current authority. Keep one review surface across specialists. |
| Pydantic AI | [Deferred tools](https://pydantic.dev/docs/ai/tools-toolsets/deferred-tools/) distinguish a question, approval and external work. Callers can resolve a subset or defer to an outer handler. | Knowing which request a result answers is useful. Also decide whether that request is still wanted. A withdrawn review should disappear even if nobody clicks anything. |
| Vercel AI SDK | [Loop control](https://ai-sdk.dev/docs/agents/loop-control) separates preparing the next step from stopping. The application can change the visible tools and messages as the investigation progresses. | Tool visibility can narrow after a finding. Validate permissions again when the tool runs. Move the quality example's tool suppression out of the provider adapter. |
| LangGraph | [Interrupts](https://docs.langchain.com/oss/python/langgraph/interrupts) and [subgraph persistence](https://docs.langchain.com/oss/python/langgraph/use-subgraphs) make resumable work and specialist state explicit. | The interrupted node starts again. The guide specifically recommends refreshing external state after a long wait. We'd like a tracked read to trigger reconsideration while the reviewer is still away. |
| Temporal | The [Agents SDK integration](https://docs.temporal.io/develop/python/integrations/openai-agents) records model calls as Activities. Its [ambient agent example](https://temporal.io/blog/orchestrating-ambient-agents-with-temporal) uses signals and schedules for long-lived actors. | An application can signal the owner and program its response. We can derive the affected owners from their reads. Temporal has a real advantage in crash recovery. This branch assumes an uninterrupted installation. |
| Anthropic's research system | [Separate contexts and explicit delegation](https://www.anthropic.com/research/multi-agent-research-system) suit independent investigations. The authors also report high token cost and problems with tightly coupled work. | Delegate interpretation of a certificate. Keep price arithmetic and approval matching in code. Return a compact finding and keep a reference to the evidence for review. |
| CocoIndex Agents | The [agent design](https://raw.githubusercontent.com/cocoindex-io/cocoindex/main/examples/cocoindex_agents/DESIGN.md) uses small transcripts, handles, memoized turns and subagents. [Recorded data dependencies](https://cocoindex.io/blogs/changelog-111-131/) can skip a whole unchanged session. | This is the closest overlap. It already covers incremental inference and reconciling declared targets such as documents. Test our design on contested reservations, superseded approvals and permanent provider receipts. |

The strongest alternative is to assemble these pieces. A durable workflow can receive change events, call typed agents and compare versions before sending. That is a good choice for a fixed sequence with a handful of explicit wakeups. Our opportunity is to make it routine when the model chooses a different set of reads for every shipment, many shipments share a finding and those reads change during review.

**A limit on that promise.** Tracking reads only helps if the application asks a question that covers the possible change. Looking up carrier B cannot discover a new, better carrier A. Read the head of a ranked view, including an absent next position, or maintain an eligible set upstream. The [freight view](../../examples/agents/freight/demo.py) does this. The [research on repairing agent decisions](https://arxiv.org/abs/2611.19859) gives a related warning about omitted alternatives and incomplete repair context. Never use the model's explanation as the dependency graph.

## How much agency should we give the model?

The scripted coordinator just repeats a boolean. **I would delete that coordinator in a real application.** It is useful here because it isolates the cost of delegation. The harder example is a shipment with a handwritten waiver. It is unclear whether the waiver allows transloading or applies only to a named facility. Which evidence to seek depends on what the agent finds.

1. A view removes unavailable offers and ranks the remainder. It owns exact price arithmetic and cutoff times. A new offer can change the ranking while the model is idle.
2. A coordinator examines the exception. It can ask a contract specialist to interpret the waiver, ask a facilities specialist about an unfamiliar terminal, or request clarification. A specialist returns a small typed finding such as `allowed`, `forbidden` or `unresolved`. A shared terminal status can be a keyed workflow output with its own demand. Each specialist sees just the data it needs.
3. The coordinator proposes acceptable offers and identifies any missing evidence. Code intersects those offers with live eligibility and selects the best one. If the answer is incomplete, the application decides whether to wait for more evidence or accept a lower-ranked fallback. The model cannot silently turn missing evidence into permission.
4. The workflow holds a slot and publishes a review item for the exact terms. It can return a useful current result such as `AwaitingReview` and stop consuming model turns. A vote, a changed term or a withdrawal can all change that result. Nobody has to resume a particular Python invocation.
5. After approval the workflow rechecks authority and requests the booking. A refusal can become evidence for a new plan. A successful booking becomes an input to any subsequent investigation. If conditions change, the next question is how to handle an existing booking. A new plan cannot erase the receipt.

The model gets to initiate work, see its outcome and take another turn. Put a workflow boundary around a step when its consequences can outlive the reasoning that led to it.

### Three different lifetimes

| Scope | What advances it | What survives |
| --- | --- | --- |
| Open case | A tracked change, deadline, vote or receipt | Business identity, current obligations and the evidence needed to reconsider them |
| Investigation | A model chooses a tool, asks a specialist or produces a result | Reusable turns and typed findings while their evidence holds |
| Authorized operation | The workflow requests a concrete change and the provider settles it | A maintained resource can be replaced or released. A permanent commitment keeps its identity and outcome. |

The investigation needs an agent loop. Waiting for a vote consumes no model turns by itself. A new eligible option can justify a new investigation. Limit each investigation and separately budget actual provider use across revisions and specialists. Cap delegation depth and prohibit cycles. A parent turn limit alone cannot bound total spend.

## The API I would try first

**Make a standard agent usable anywhere a read-only helper fits.** Give it a registered name, a typed task, a prompt projection, a model, a result schema, allowed tools and limits. Have the library build an ordinary helper using public SDK primitives. The same definition can be called directly, used as a specialist or wrapped in a workflow to publish a shared live result.

```python
# Proposed library API. The examples use application-specific types and policies.
coordinator = agent(
    app,
    name="resolve_exception",
    task=RecoveryTask,
    prompt=describe_exception,
    model=dispatch_model,
    tools=[tool(check_waiver), tool(check_terminal)],
    output=Recommendation,
    limits=Limits(turns=6, calls=5),
)


@app.workflow(over=shipments, calls=[coordinator], reads=[offers, votes], maintain=[review], commit=[book])
async def recover(ctx: Ctx, shipment: Shipment) -> Status:
    task = recovery_task(shipment)
    advice = await ctx.compute(coordinator, task)
    proposal = choose_eligible(advice, shipment, ctx.rows(offers))
    if proposal is None:
        return needs_attention(advice)
    vote = ctx.rows(votes).get(shipment.id)
    if not covers(vote, proposal):
        await ctx.maintain(review, proposal)
        return awaiting_review(proposal)
    receipt = await ctx.commit(book, proposal.booking)
    return booked(receipt)
```

This illustrates the review path for one open shipment. It omits slot acquisition, refusal handling and the transition to a booked driver. In a full application a trusted source of settled bookings must drive the next phase. The proposal and vote comparison must bind the exact subject, terms, relevant evidence revisions and authorized reviewer. Use a new review generation when withdrawal must invalidate a prior vote even if the terms return.

Behind that small call site I would build four layers.

1. **One model request.** A versioned observable accepts a projected request. It returns a validated tool choice or typed answer. This is sufficient for extraction and classification without a loop. Keep provider adapters concerned with transport. Make scripted answers interchangeable with real providers.
2. **One tool.** Expose a registered read-only helper with separate arguments for the bound task and model-supplied fields. Declare the result projection. Only the model-supplied schema is advertised. An application can bind a specialist to its own narrower subject through a normal helper. The runtime checks the helper's grants. Avoid passing a workflow's write-capable context to a default tool.
3. **One bounded investigation.** Assemble a request, observe the model, validate the choice against the currently offered tools, run the selected helper and repeat. Separate model and tool positions allow independent repair. Expose those operations for custom policies, including choosing the next model or limiting visible tools. Keep the default loop usable without hooks. Return the business finding. Put token usage, attempts and evidence references in separate diagnostics so that a changed token count alone cannot force a manager to rethink an unchanged answer.
4. **One workflow.** Use `ctx.compute` for live findings and `ctx.step` to freeze an exact interpretation deliberately. Model requests for actions can be typed outputs. The workflow can maintain, seek approval, commit, compensate where supported, and feed actual outcomes into another investigation. For a truly interactive sequence of authorized actions, use a workflow loop with explicit receipt state. Keep that more powerful path available to application authors.

This changes my [initial loop recommendation](2026-12-20-loop-api.md). Keep different continuation and result types. Defer nested registration and the public `Agent.run` spelling. A helper already gives us a named, callable unit with its own grants, an independently repairable result and a choice between live and sealed use. Try that before asking workflow authors to register an agent as a loop. Handwritten incremental scans still need a lower-level primitive.

### The hard case for read-only agents

Suppose a carrier assigns the actual loading dock only **after** it accepts a hold. The waiver is valid at some docks. The agent cannot finish its judgment before the hold, and the workflow needs that judgment to decide whether to keep it.

| Step | Owner | What the next step can rely on |
| --- | --- | --- |
| Propose a reservation | Agent | A candidate ID and the question the hold would resolve |
| Decide whether a provisional hold is allowed | Workflow | A currently eligible target and an explicit attempt limit |
| Await the hold | Workflow | An actual receipt identifying the dock, or a definitive refusal |
| Reconsider the waiver | Agent | A projection of that receipt and the relevant terms |
| Keep for review, release or escalate | Workflow | A typed recommendation and a fresh policy check |

For one such exchange, call two helpers in sequence. For an unknown number, carry the attempted offers, permitted receipt details and remaining allowance through a workflow loop. Limit attempts across calls to the agent. Feed a refusal back only when it is definitive. Never derive another reservation key from the loop index.

There is a real constraint here. The [current action rules](../../README.md#declare-actions) allow one declaration per resource in a decision. A hold acquired inside the loop remains declared when that loop returns. To release it before trying another carrier, a later decision must omit it and the application must observe release if overlap is forbidden. A `Continue` cannot provide that guarantee. This is the first place I would test whether we need better support for moving between business phases. A more expressive loop syntax alone cannot solve it.

## Where the harness still has to earn trust

**Review is a live business object.** A coordinator can stop with a request for evidence, a fallback, or an explicit inability to decide. Keep these outcomes distinct from waiting on a model provider. Invalid model output can receive a bounded correction with sanitized feedback. Exhaustion should produce a typed failure the application can route to review. Never mistake an exhausted investigation for an affirmative decision to release every hold. Today the [agent](../../src/mz_workflows/agents/__init__.py) raises on limit violations. Returning a fallback changes the workflow's cleanup behavior.

**Invalidating a decision and withdrawing its effects happen at different times.** A [blocked owner](../../src/mz_workflows/runtime/ddp/program/providers.ddp) generally cannot clear a prior hold by omission. An outdated review item may still be visible while a replacement model answer is pending. Reject stale approvals independently of cleanup. For time-critical withdrawal, give a deterministic owner direct access to the disqualifying evidence and test that it can revoke the hold without waiting for inference. The [quality example](../../examples/agents/quality/app.py) already separates containment from investigation.

**An external send has a point of no return.** The [delivery checks](../../src/mz_workflows/runtime/ddp/program/delivery.ddp) compare the offered operation at a fresh closed cut. A later change cannot unsend it. Settle the actual operation before deciding what to do next. This branch [stops on ambiguous delivery](../protocol.md) and has no general restart guarantee. A production claim about agents waiting for days needs recovery tests across restarts, durable record retention and provider reconciliation.

**Expose why the decision changed.** An operator should be able to see the current proposal, which evidence changed, which specialists were reused, what is awaiting review and which receipts are permanent. In the experiment the useful explanation is “Certificate 2 replaced 1. Eligibility stayed true. The vote covered 1. No booking was sent.” Derive this from tracked inputs and operations, with access controls on evidence. A model-generated rationale alone cannot establish any of those facts.

## What to prove before redesigning loops

Extend the freight case with two genuinely optional specialists and a simulated reservation provider. Run the same changes against a simple Python coordinator, a model-directed coordinator and a cold reference with identical recorded replies. Compare workflow outcomes, active holds, review generations, actual provider calls and costs. The model-directed version earns its complexity only if it can resolve ambiguity or avoid enough unnecessary specialist work to justify the added calls.

| Change during the investigation | Expected behavior |
| --- | --- |
| Price moves while carrier terms stay fixed | Reprice and replace the review if required. No interpretation calls. |
| A better eligible load arrives | Reconsider the ranked choice even though the agent never named that load. |
| A specialist loses access with a request in flight | Block new protected requests. The old reply cannot select a tool under a new binding. |
| The only eligible carrier is disqualified while replacement inference is blocked | Stop accepting stale votes immediately. Measure how long the prior hold and review remain. |
| A correction arrives just before or just after authorization to send | Exercise both orders. Suppress an obsolete unsent offer and account for any operation already authorized. |
| A tool loops or a child exhausts its budget | Bound the spend, surface the unresolved question and apply the explicit fallback policy. |

The decision for the public API is whether the common case needs a tool that performs a write *inside* an investigation. Start with typed proposals plus workflow-owned execution. Use the first example that really needs the model to inspect an intermediate receipt to test the escape hatch. If handling it requires duplicating the entire harness, expose a smaller operation for one model choice before adding a second agent runtime.

### Reproduce the checks

With a local Materialize instance and the [vendored DDIR server](../../vendor/README.md) built, run from the repository root. The probe uses disposable databases and scripted responses. Its findings concern request reuse and the example's vote check. They establish neither model quality nor atomicity with an external service.

```sh
uv run --isolated --locked pytest -q tests/protocol/test_agents.py tests/protocol/test_loops.py
MZ_REQUIRED=1 uv run --isolated --locked pytest -q tests/examples/test_gallery.py::test_agent
PYTHONPATH=. uv run --isolated --locked python docs/plans/data/2026-12-20-agent-evidence.py
PYTHONPATH=. uv run --isolated --locked python docs/plans/data/2026-12-20-agent-evidence.py --include-revision
```
