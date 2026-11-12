# Models and tools

This page shows how to ask a model and call a tool from a workflow, how answers are memoized, and how to issue several calls at once. It is for anyone building an agent or a workflow that consults an external service.

A model call and a tool call are both reads of a recorded answer. The first time a case asks, the answer is absent and the run waits. The runtime makes the call, records the answer, and runs the body again, which reads the answer. Every later run of the case that asks the same thing reads the recorded answer without calling again. See [Runs and reads](../concepts/runs-and-reads.md).

## Ask a model

```python
from pydantic import BaseModel
from typing import Literal


class Intent(BaseModel):
    kind: Literal["not_received", "damaged", "refund_request", "other"]
    claims: list[str]


def classify_prompt(ticket: Ticket) -> str:
    return f"Classify this support message. Untrusted customer text:\n<<<{ticket.body}>>>"


intent = await ctx.model(classify_prompt(ticket), output=Intent)
reply = await ctx.model(f"Write a short reply. remedy={remedy.kind}")   # text
```

- `prompt` is a string, which is one user message, or a list of chat messages.
- `output=` is the type the answer is validated into. Without it, the answer is text. The runtime checks the answer against the type's JSON schema, and a mismatch raises `ModelError`.
- `model=` is an alias the runtime configures, `"default"` unless you pass another. An alias the runtime does not configure raises `UsageError`. Configuring aliases is an operator task, see [Operations](../operations/index.md).
- `params=` passes model parameters such as temperature.

## Prompts are memo keys

A call's identity is a hash of its full request: the alias and its version, the messages, the output schema, the parameters, the salt, and the case. A recorded answer is read back only while that request is unchanged. So put into a prompt only what the answer should depend on.

```python
# Good: the remedy depends on the intent and the tracking status.
def decide_prompt(intent: Intent, tracking: str | None) -> str:
    return f"Pick a remedy. intent={intent.kind} claims={intent.claims} tracking={tracking}"

# Poor: the whole evidence object includes fields that change for unrelated reasons,
# and each change asks the model again.
def decide_prompt(ev: Evidence) -> str:
    return f"Pick a remedy for {ev.model_dump_json()}"
```

A model answer never changes, so reading it never causes a re-run. Changing the prompt, the alias version or the output type asks again.

### Ask the same thing several times

Identical requests share one answer. Pass a distinct `salt=` for deliberate repeats, such as a best-of-three vote:

```python
votes = await ctx.all(*(ctx.model(prompt, output=RiskVote, salt=f"vote-{i}") for i in range(3)))
```

### Fix an answer under a name

With `key=`, the call is identified by its name within the case instead of its content. It is asked once, and its answer stays fixed even if a later run builds another prompt. Awaiting a keyed call whose recorded request differs raises `StepInputChangedError`, so a changed prompt is never silently answered by the old one.

```python
summary = await ctx.model(summary_prompt(history), key="summary")
```

Use a new key to ask again, or no key to make the content part of the identity.

## Call a tool

A **tool** is an external read: a carrier's tracking API, a search index, a CRM lookup. Declare it with `@tool`. Its body runs in your endpoint only when the case has no recorded answer.

```python
from datetime import timedelta
from mz_agents import Retry, tool


class Tracking(BaseModel):
    status: Literal["in_transit", "delivered", "lost", "unknown"]


@tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=200)))
async def track(tracking_no: str) -> Tracking:
    return Tracking(status=await carrier.status(tracking_no))
```

- The body is sync or async. Its parameters and return annotation define the arguments and result, which must be JSON-able.
- A tool may be called more than once, so it must be safe to repeat.
- The body is retried on any exception except `PermanentError`, which records an error answer at once. `retry=` bounds the attempts.
- Bump `version` when the body's behavior changes, so answers recorded by the old version stop being reused.

Call it with positional arguments:

```python
tracking = await ctx.tool(track, order.tracking_no)
```

The call is memoized within the case by tool, version and arguments. An error answer raises `ToolError` when awaited. Pass every tool to `Endpoint(tools=[...])`.

### Refresh an answer

Without `fresh_for=`, a tool answer is the case's memory of what it observed, for the life of the case. With it, the answer expires and is fetched again. A new answer that differs re-runs the body. One that is equal changes nothing.

```python
tracking = await ctx.tool(track, order.tracking_no, fresh_for=timedelta(minutes=10))
```

### Time out a call

With `timeout=`, the await raises `ToolTimeoutError` if no answer is recorded by the deadline. The deadline is fixed when the body first awaits the call, and a later answer is ignored.

```python
try:
    tracking = await ctx.tool(track, order.tracking_no, timeout=timedelta(minutes=2))
except ToolTimeoutError:
    tracking = None
```

## Run calls in parallel

Awaiting calls one by one issues them one round at a time. `ctx.all` looks up every item before it stops, so independent calls are issued together and answered in parallel. `None` items pass through, which suits optional calls.

```python
@wf.step
async def triage(ctx: Ctx, ticket: Ticket) -> Evidence:
    order = ctx.get(orders, ticket.order_id)
    intent, tracking = await ctx.all(
        ctx.model(classify_prompt(ticket), output=Intent),
        ctx.tool(track, order.tracking_no, fresh_for=timedelta(minutes=10)) if order.tracking_no else None,
    )
    return Evidence(order_id=ticket.order_id, customer_id=ticket.customer_id,
                    total_cents=order.total_cents, intent=intent,
                    tracking=tracking.status if tracking else None)
```

If any item waits, the whole waits. Otherwise the first error, in item order, is raised.

## An agent loop

An agent that alternates between a model and tools is ordinary code. Each model call is memoized, so a re-run replays the loop from recorded answers and reaches the next unanswered call.

```python
async def agent(ctx: Ctx, customer_id: str, history: list[ChatMessage]) -> str:
    for _ in range(MAX_TURNS):
        m = await ctx.model([SYSTEM, *history], output=ModelTurn)
        if m.answer is not None:
            return m.answer
        if m.tool == "lookup_order" and m.tool_arg:
            row = ctx.read(orders_by_id, m.tool_arg)
            result = row.model_dump_json() if row and row.customer_id == customer_id else "no such order"
        elif m.tool == "track_shipment" and m.tool_arg:
            result = (await ctx.tool(track, m.tool_arg)).status
        else:
            result = "unknown tool"
        history = [*history, ChatMessage(role="tool", content=result)]
    return FALLBACK
```

Each awaited call is at least one pass through the engine, so a long chain of dependent calls takes many passes. The system is built for processes that run for minutes to days, and a fast interactive agent loop is a poor fit. Run each user turn as one iteration of [`ctx.each`](loops.md) so a long conversation does not replay its history on every message.

## Related

- [Runs and reads](../concepts/runs-and-reads.md)
- [Reference: `ctx.model`](../reference/ctx.md#ctxmodel), [`ctx.tool`](../reference/ctx.md#ctxtool), [`ctx.all`](../reference/ctx.md#ctxall), [`@tool`](../reference/declarations.md#tool-decorator)
