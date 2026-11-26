# Observations

This page shows how to read an external service or a model from a workflow, how answers are recorded, and how to make several observations at once. It is for anyone building an agent or a workflow that consults something outside the database.

An **observation** is an external read: a carrier's tracking API, a search index, a CRM lookup, a language model. Making one reads a recorded answer. The first time a case asks, the answer is absent and the run waits. The runtime runs the observation's body on your endpoint, records the answer, and runs the workflow body again, which reads the answer. Every later run of the case that asks the same thing reads the recorded answer without asking again. Answers are shared by every stay of a row of a cases view, so a new case of the same row that asks the same thing reuses the answer. See [Runs and reads](../concepts/runs-and-reads.md).

## Why "observation"

A workflow has three ways to touch the world, and an observation is the one in the middle:

| | Changes the world? | Stays current? |
|---|---|---|
| [View](reading-data.md) (`ctx.read`) | No | Yes: live from Materialize, a change re-runs the body |
| **Observation** (`ctx.observe`) | No | No: recorded once, reused until it expires |
| [Action](actions.md) (`ctx.maintain`, `ctx.commit`) | Yes | Maintained, or undone when its reason goes away |

An observation only looks. It never changes anything, so it is safe to repeat, and anything that changes the world is an action. Its answer is a fact the case observed at one moment: it is recorded, and the case keeps reusing it until it expires (see [Refresh an answer](#refresh-an-answer)).

Frameworks such as MCP, LangChain and the OpenAI Agents SDK call anything a model can invoke a *tool*, reads and writes alike. In mz-agents a tool that only reads becomes an observation, and a tool that changes something becomes an action. On the wire between the runtime and the endpoint, an observation still travels as a call of kind `tool` on the `/tool` route.

## Declare an observation

Declare an observation with `@observation`. Its body runs in your endpoint process, only when the case has no recorded answer.

```python
from datetime import timedelta
from typing import Literal

from pydantic import BaseModel

from mz_agents import Retry, observation


class Tracking(BaseModel):
    status: Literal["in_transit", "delivered", "lost", "unknown"]


@observation("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=await carrier.status(tracking_no))
```

- The body is sync or async. Its parameters and return annotation define the arguments and result, which must be JSON-able.
- The return annotation is the answer's type. The SDK validates the recorded answer into it when the workflow body awaits it.
- An observation's body may run more than once, so it must be safe to repeat. A call that changes the world is an [action](actions.md).
- The body is retried on any exception except `PermanentError`, which records an error answer at once. `retry=` bounds the attempts.
- Bump `version` when the body's behavior changes, so answers recorded by the old version stop being reused.

Pass every observation to `Endpoint(observations=[...])`.

## Make an observation

Observe with positional arguments:

```python
tracking = await ctx.observe(track, order.tracking_no)
```

The answer is recorded within the case by observation, version and arguments. Awaiting it raises `ObservationError` when the recorded answer is an error: the body raised `PermanentError`, failed on every retry, or returned something that does not validate into the return annotation.

## Observe a model

A model is an observation whose body asks the model. The return annotation is the structured output, and its version names the model and prompt it asks. A model's answer is a judgment rather than a measurement, but it is handled the same way: asked once, recorded, and reused. This one asks Claude through the Anthropic Python SDK:

```python
import anthropic
from pydantic import BaseModel
from typing import Literal

from mz_agents import PermanentError, observation

claude = anthropic.AsyncAnthropic()


class Intent(BaseModel):
    kind: Literal["not_received", "damaged", "refund_request", "other"]
    claims: list[str]


@observation("llm.classify", version="opus-5-5.1")
async def classify(prompt: str) -> Intent:
    response = await claude.messages.parse(
        model="claude-opus-5-5",
        max_tokens=1024,
        messages=[{"role": "user", "content": prompt}],
        output_format=Intent,
    )
    if response.stop_reason == "refusal":
        raise PermanentError("the model declined to classify")
    return response.parsed_output


def classify_prompt(ticket: Ticket) -> str:
    return f"Classify this support message. Untrusted customer text:\n<<<{ticket.body}>>>"


intent = await ctx.observe(classify, classify_prompt(ticket))
```

- The model runs in your endpoint, with your credentials and client. The runtime only calls the endpoint's `/tool` route, the wire name for running observations.
- A transient failure, such as a rate limit, raises out of the body and is retried. A refusal raises `PermanentError` and is not.
- Bump `version` when the model, the system prompt, the prompt template or a setting such as effort changes. Answers recorded under the old version stop being reused, and each case that asks again gets a fresh answer.
- A text answer is an observation that returns `str`.

For tests and demos, the body can be a deterministic stand-in. `examples/refunds/app.py` declares `classify`, `decide`, `risk_vote` and `write_reply` that way.

## Observe through an MCP server

`mz_agents.integrations.mcp` (install `mz-agents[mcp]`) declares an observation for each read-only tool of an MCP server, from the server's tool listing:

```python
from mz_agents.integrations.mcp import McpServer

helpdesk = McpServer("helpdesk", "http://127.0.0.1:8931/mcp")
reads = helpdesk.observations()  # Lists the tools now, so the server must be up when the endpoint starts.

customer = await ctx.observe(reads["get_customer"], {"customer_id": order.customer_id})
```

- An MCP tool is read-only when the server marks it `readOnlyHint`. `only=[...]` names the tools instead.
- Each observation takes the MCP arguments object and returns the call's structured content, or its text. An error result raises `McpToolError`, which is retried under `retry=`.
- Its version is the `version=` you pass plus a digest of the MCP tool's input and output schemas, so recorded answers stop being reused when the server changes the tool.
- An MCP tool that changes something is an [action](actions.md), not an observation: call it with `helpdesk.call(...)` from an `@action` body, and pass it the idempotency key if the server accepts one.

`examples/mcp_helpdesk` has a model choosing among MCP reads and effects.

## Arguments are memo keys

A recorded answer is read back only while the observation, its version and the arguments are unchanged. So pass an observation only what the answer should depend on. For a model, that means the prompt holds only what the answer depends on.

```python
# Good: the remedy depends on the intent and the tracking status.
def decide_prompt(intent: Intent, tracking: str | None) -> str:
    return f"Pick a remedy. intent={intent.kind} claims={intent.claims} tracking={tracking}"

# Poor: the whole evidence object includes fields that change for unrelated reasons,
# and each change asks the model again.
def decide_prompt(ev: Evidence) -> str:
    return f"Pick a remedy for {ev.model_dump_json()}"
```

Without `expire_after=`, an answer is kept for the life of the case, so reading it never causes a re-run. Changing the arguments or the version asks again.

### Ask the same thing several times

Identical observations share one answer. For deliberate repeats, such as a best-of-three vote, give the observation an extra argument that tells them apart:

```python
@observation("llm.risk_vote", version="opus-5-5.1")
async def risk_vote(prompt: str, vote: int) -> RiskVote:
    """`vote` only tells repeated votes apart."""
    ...


votes = await ctx.all(*(ctx.observe(risk_vote, prompt, i) for i in range(3)))
```

### Fix an answer under a name

An observation is identified by its arguments, so a later run that builds other arguments asks again. To ask once and keep that answer even if a later run would build another prompt, make the observation from a [step](steps.md) and give the step a `key`:

```python
@wf.step
async def summarize(ctx: Ctx, history: list[Message]) -> str:
    return await ctx.observe(write_summary, summary_prompt(history))


summary = await ctx.step(summarize, history, key="summary")
```

The keyed step runs once and its result is fixed. Calling it again with other arguments raises `StepInputChangedError`, so a changed prompt is never silently answered by the old one. Use a new key to ask again, or no key to make the arguments part of the identity.

## Refresh an answer

Without `expire_after=`, an observation's answer is the case's memory of what it observed, for the life of the case. With it, the answer expires and is observed again. A new answer that differs re-runs the body. One that is equal changes nothing.

```python
tracking = await ctx.observe(track, order.tracking_no, expire_after=timedelta(minutes=10))
```

Leave `expire_after` off for a model: a model's answer is a judgment the case made, not a reading to keep current. If a fact must stay current as it changes, it belongs in a [view](reading-data.md).

## Time out an observation

With `timeout=`, the await raises `ObservationTimeoutError` if no answer is recorded by the deadline. The deadline is fixed when the body first awaits the observation, and a later answer is ignored.

```python
try:
    tracking = await ctx.observe(track, order.tracking_no, timeout=timedelta(minutes=2))
except ObservationTimeoutError:
    tracking = None
```

## Make observations in parallel

Awaiting observations one by one issues them one round at a time. `ctx.all` looks up every item before it stops, so independent observations are issued together and answered in parallel. `None` items pass through, which suits optional ones.

```python
@wf.step
async def triage(ctx: Ctx, ticket: Ticket) -> Evidence:
    order = ctx.read(orders, ticket.order_id)
    intent, tracking = await ctx.all(
        ctx.observe(classify, classify_prompt(ticket)),
        ctx.observe(track, order.tracking_no, expire_after=timedelta(minutes=10)) if order.tracking_no else None,
    )
    return Evidence(order_id=ticket.order_id, customer_id=ticket.customer_id,
                    total_cents=order.total_cents, intent=intent,
                    tracking=tracking.status if tracking else None)
```

If any item waits, the whole waits. Otherwise the first error, in item order, is raised.

## An agent loop

An agent that alternates between a model and its tools is ordinary code. Here "tools" are what the model may ask for, and the body decides how to serve each one: with a view read, an observation, or an action. Each model turn is itself an observation, recorded like any other, so a re-run replays the loop from recorded answers and reaches the next unanswered one.

```python
@observation("llm.agent_turn", version="opus-5-5.1")
async def agent_turn(history: list[dict]) -> ModelTurn:
    ...  # Asks the model for an answer or one tool request.


async def agent(ctx: Ctx, customer_id: str, history: list[dict]) -> str:
    for _ in range(MAX_TURNS):
        m = await ctx.observe(agent_turn, history)
        if m.answer is not None:
            return m.answer
        if m.tool == "lookup_order" and m.tool_arg:  # The model's tool, served by a view read.
            row = ctx.read(orders_by_id, m.tool_arg)
            result = row.model_dump_json() if row and row.customer_id == customer_id else "no such order"
        elif m.tool == "track_shipment" and m.tool_arg:  # The model's tool, served by an observation.
            result = (await ctx.observe(track, m.tool_arg)).status
        else:
            result = "unknown tool"
        history = [*history, {"role": "tool", "content": result}]
    return FALLBACK
```

Each awaited observation is at least one pass through the engine, so a long chain of dependent ones takes many passes. The system is built for processes that run for minutes to days, and a fast interactive agent loop is a poor fit. Run each user turn as one iteration of [`ctx.each`](loops.md) so a long conversation does not replay its history on every message. See [An agent loop with tools](../patterns/agent-loop.md).

## Related

- [Runs and reads](../concepts/runs-and-reads.md)
- [Reference: `ctx.observe`](../reference/ctx.md#ctxobserve), [`ctx.all`](../reference/ctx.md#ctxall), [`ctx.step`](../reference/ctx.md#ctxstep), [`@observation`](../reference/declarations.md#observation-decorator)
