# An agent loop with tools

This recipe runs a support chat assistant: one case per conversation, one sealed iteration per user message, a model that may call tools before it answers, and each reply sent once. It is for developers building agents, and it starts with when not to build them on mz-agents.

## Is this a good fit?

Often it is not. Each model turn and each tool call is at least one pass through the engine: the run records that it is waiting, the runtime answers the call, and the body runs again from the top. A replay-based engine or a plain in-process agent loop does a local write per turn. An interactive chat with several fast tool hops per message feels slow on mz-agents, and reacting to data buys a chat turn nothing, because the data it reads is incidental to the conversation.

Use mz-agents for an agent when at least one of these holds:

- The agent's actions are effects that need the gate: refunds, bookings, mail, with idempotency keys, settle windows, budgets and undo.
- The agent is one part of a longer case, such as a step that drafts a remedy inside a ticket that lives for weeks.
- A person must approve some of its actions, or the conversation waits for days between messages.

For a chat that only answers questions, a plain agent loop is the better tool.

## The problem

A customer chats with the store's assistant. Each message gets one reply. The assistant may look up the customer's own orders and track shipments before answering, with at most eight model turns per message. Replies go out by mail, each exactly once. The conversation ends with a `closed` event or after 30 idle days.

## The code

```python
from datetime import timedelta

from pydantic import BaseModel

import anthropic

from mz_agents.sdk import Ctx, Endpoint, Retry, Workflow, tool
from support.clients import carrier
from support.common import Email, orders, send_mail

MAX_TURNS = 8
IDLE = timedelta(days=30)
FALLBACK = "Sorry, I could not work that out. A person will follow up."
SYSTEM = (
    "You are a store's support assistant. Tools: lookup_order(order_id), "
    "track_shipment(tracking_no). Answer, or ask for one tool."
)


class Conversation(BaseModel):
    customer_id: str


class ModelTurn(BaseModel):
    answer: str | None = None
    tool: str | None = None
    tool_arg: str | None = None


claude = anthropic.AsyncAnthropic()


@tool("llm.agent_turn", version="opus-5-5.1")
async def agent_turn(history: list[dict]) -> ModelTurn:
    response = await claude.messages.parse(
        model="claude-opus-5-5", max_tokens=2048, system=SYSTEM, messages=history, output_format=ModelTurn
    )
    return response.parsed_output


@tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=500)))
async def track_shipment(tracking_no: str) -> str:
    return await carrier.track(tracking_no)


async def agent(ctx: Ctx, customer_id: str, history: list[dict]) -> str:
    for _ in range(MAX_TURNS):
        m = await ctx.tool(agent_turn, history)
        if m.answer is not None:
            return m.answer
        if m.tool == "lookup_order" and m.tool_arg:
            row = ctx.read(orders, m.tool_arg)
            # Only the customer's own orders. Any other reads as not found.
            result = row.model_dump_json() if row and row.customer_id == customer_id else "no such order"
        elif m.tool == "track_shipment" and m.tool_arg:
            result = await ctx.tool(track_shipment, m.tool_arg)
        else:
            result = "unknown tool"
        history = [*history, {"role": "user", "content": f"Tool result: {result}"}]
    return FALLBACK


chat = Workflow("support_chat")


@chat.run
async def converse(ctx: Ctx, c: Conversation) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=[])
    async for turn in turns:
        history = [*turn.state, {"role": "user", "content": turn.item["text"]}]
        reply = await agent(ctx, c.customer_id, history)
        ctx.act(send_mail, Email(
            ref=ctx.key,
            purpose=f"reply:{turn.index}",
            customer_id=c.customer_id,
            subject="Re: your question",
            body=reply,
        ))
        turn.state = [*history, {"role": "assistant", "content": reply}]
    if not ctx.events("closed"):
        ctx.keep_open(IDLE)  # Stay open for the next message.
    return len(turns.state) // 2


ENDPOINT = Endpoint([chat], actions=[send_mail], tools=[agent_turn, track_shipment], views=[orders],
                    code_version="chat-1")
```

Your application drives the conversation:

```python
handle = client.start("support_chat", conversation_id, {"customer_id": "cust-1"})
handle.send("message", {"text": "Where is order o-17?"})
handle.send("closed")
```

How it works:

- **`ctx.each("turns", ctx.events("message"), init=[])`** runs one iteration per message event, oldest first. Each iteration is a sealed scope of the case: live while it runs, fixed once it ends. Iteration *i* starts from the state iteration *i - 1* left, here the history so far. A run reads only the newest sealed iteration and the messages after it, so a long conversation does not make each run read all of it. See [Acceptance and seals](../concepts/acceptance-and-seals.md).
- **Model turns and tool calls are reads.** The model is called through the `agent_turn` tool, and a tool call is identified by the tool, its version and its arguments. A later run that asks the same thing reads the recorded answer instead of calling again, so a restart asks the model nothing it already answered. Pass the tool only what the answer should depend on, and bump its `version` when the model or the system prompt changes.
- **The order lookup is a view read, not a tool.** It reads committed data at the run's snapshot and is restricted to the customer's orders in code, which the model cannot talk its way around.
- **The reply is an effect keyed by `(conversation, reply:<index>)`,** so each turn's reply is sent at most once.

## When the data changes

| Situation | What happens |
|---|---|
| A second message arrives while the first turn is running | It waits. Iterations run one at a time, and the second starts from the state the first leaves. |
| An order changes after its turn's reply was sent | Nothing. The iteration is sealed, and its reads stop counting. |
| An order changes while its turn is still running | The iteration runs again. Model turns whose history is unchanged replay their answers. From the lookup on, the model sees the new row and is asked again. |
| The runtime restarts in the middle of a turn | The turn resumes. No answered model turn or tool call is made again, and no reply is sent twice. |
| The `closed` event arrives | The body stops calling `keep_open`, returns, and the case is sealed. |
| No message for 30 days | The `keep_open` timer fires, the body runs once more and the case is sealed. |

## Pitfalls

- **Every hop is an engine pass.** Keep the hop limit small, run independent calls together with `ctx.all(...)` so they cost one pass, and do not use this shape for latency-sensitive chat.
- **Tool arguments are memo keys.** A history or prompt that includes something volatile, such as the current time or a row that changes often, misses the recorded answer and calls the model again on every run.
- **Feed `ctx.each` append-only items.** An iteration is reused only while the items up to it are unchanged. Events are append-only. A list built from a view that changes would raise `StepInputChangedError`.
- **Code before the loop runs on every pass.** Keep it cheap, and make sure every run reaches the loop.
- **Tools may run more than once.** A tool is a read. If calling it twice is unsafe, it is an action, and it belongs behind the gate with `ctx.act`.

## See also

- [Runs and reads](../concepts/runs-and-reads.md), [Acceptance and seals](../concepts/acceptance-and-seals.md)
- [Page through results with a loop](paging.md), for `ctx.loop`
- [Reference](../reference/index.md) for `ctx.each`, `ctx.events`, `ctx.tool` and `@tool`
