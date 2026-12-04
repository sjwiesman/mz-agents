# An agent loop with tools

This recipe runs a support chat assistant: one case per conversation, one sealed iteration per user message, a model that may call tools before it answers, and each reply committed, so it is sent once. It is for developers building agents, and it starts with when not to build them on mz-workflows.

## Is this a good fit?

Often it is not. Each model turn and each tool call is at least one pass through the engine: the run records that it is waiting, the runtime answers the call, and the body runs again from the top. A replay-based engine or a plain in-process agent loop does a local write per turn. An interactive chat with several fast tool hops per message feels slow on mz-workflows, and reacting to data buys a chat turn nothing, because the data it reads is incidental to the conversation.

Use mz-workflows for an agent when at least one of these holds:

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

from mz_workflows.agents import Read, model, run_agent
from mz_workflows.agents.anthropic import anthropic
from mz_workflows import Ctx, Endpoint, Retry, Workflow, observable
from support.clients import carrier
from support.common import Email, orders, send_mail

MAX_TURNS = 8
IDLE = timedelta(days=30)
FALLBACK = "Sorry, I could not work that out. A person will follow up."


class Conversation(BaseModel):
    customer_id: str


# One model turn is one observation: recorded by its request, replayed on every later run.
claude = model("llm.support", anthropic("claude-opus-5-5"), version="1")


@observable(
    "carrier.track",
    version="1",
    retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=500)),
    description="Where a parcel is, by tracking number.",
)
async def track_shipment(tracking_no: str) -> str:
    return await carrier.track(tracking_no)


chat = Workflow("support_chat")


@chat.run
async def converse(ctx: Ctx, c: Conversation) -> int:
    turns = ctx.each("turns", ctx.events("message"), init=[])
    async for turn in turns:
        result = await run_agent(
            ctx,
            claude,
            [*turn.state, {"role": "user", "content": turn.item["text"]}],
            instructions="You are a store's support assistant. Look an order up before you talk about it.",
            max_turns=MAX_TURNS,
            on_limit=FALLBACK,
            tools=[
                # Only this customer's orders: any other reads as "no such row".
                Read(orders, where={"customer_id": c.customer_id}, fields=("status", "tracking_no"),
                     description="One of this customer's orders."),
                track_shipment,
            ],
        )
        ctx.commit(send_mail, Email(
            ref=ctx.key,
            purpose=f"reply:{turn.index}",
            customer_id=c.customer_id,
            subject="Re: your question",
            body=result.output,
        ))
        cut_off = [] if result.completed else [{"role": "assistant", "content": result.output}]
        turn.state = [*result.messages, *cut_off]
    replies = sum(1 for m in turns.state if m["role"] == "user" and isinstance(m["content"], str))
    if not ctx.events("closed"):
        await ctx.sleep(IDLE, name=f"idle:{replies}")  # A new message runs the next turn first.
    return ctx.end(replies)


ENDPOINT = Endpoint([chat], actions=[send_mail], observables=[claude, track_shipment], views=[orders],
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
- **`run_agent` runs the model loop.** Each model turn is a call of the `model()` observable, identified by its request: the instructions, the messages and the tool specs. A later run that asks the same thing reads the recorded answer instead of calling again, so a restart asks the model nothing it already answered, and a run whose inputs changed asks again only from the turn that saw the change. `run_agent` declares the effects the model asked for once it answers. See [Agents](../programming/agents.md).
- **The order lookup is a view read, not an observable.** The `Read` entry reads committed data at the run's snapshot, and `where=` restricts it to the customer's orders in code, which the model cannot talk its way around.
- **A prompt change reaches live cases.** The model's requests carry the instructions and the tool specs, so a new prompt is a new request: the next run of a live case asks the model again from the first turn whose request changed. Roll it out like a code change. See [Agents](../programming/agents.md).
- **Each reply is committed.** A reply is a decision at a moment, not a picture of current data: once sent it is a fact, and nothing a later run does takes it back. It is keyed by `(conversation, reply:<index>)` and is sent at most once. See [Choosing maintain or commit](../programming/maintain-or-commit.md).
- **The case ends with `ctx.end`.** A conversation started with `client.start` has no cases view, so it lives until the body returns `ctx.end(...)` or `client.stop` ends it. The idle sleep is named after the number of replies, so each new message starts a fresh 30-day wait.

## When the data changes

| Situation | What happens |
|---|---|
| A second message arrives while the first turn is running | It waits. Iterations run one at a time, and the second starts from the state the first leaves. |
| An order changes after its turn's reply was sent | Nothing. The iteration is sealed, and its reads stop counting. |
| An order changes while its turn is still running | The iteration runs again. Model turns whose history is unchanged replay their answers. From the lookup on, the model sees the new row and is asked again. |
| The runtime restarts in the middle of a turn | The turn resumes. No answered model turn or tool call is made again, and no reply is sent twice. |
| The `closed` event arrives | The body skips the idle sleep and returns `ctx.end(replies)`. The case is over. |
| No message for 30 days | The idle sleep ends and the body returns `ctx.end(replies)`. |
| `client.stop` is called | The case ends. Replies already sent stay sent, and a reply not yet sent is withdrawn. |

## Pitfalls

- **Every hop is an engine pass.** Keep the hop limit small, run independent calls together with `ctx.all(...)` so they cost one pass, and do not use this shape for latency-sensitive chat.
- **Requests are memo keys.** Instructions or messages that include something volatile, such as the current time or a row that changes often, miss the recorded answer and call the model again on every run.
- **Feed `ctx.each` append-only items.** An iteration is reused only while the items up to it are unchanged. Events are append-only. A list built from a view that changes would raise `StepInputChangedError`.
- **Code before the loop runs on every pass.** Keep it cheap, and make sure every run reaches the loop.
- **Observables may run more than once.** An observable is a read. If calling it twice is unsafe, it is an action, and it belongs behind the gate with `ctx.commit`.

## See also

- [Runs and reads](../concepts/runs-and-reads.md), [Acceptance and seals](../concepts/acceptance-and-seals.md)
- [Page through results with a loop](paging.md), for `ctx.loop`
- [Reference](../reference/index.md) for `ctx.each`, `ctx.events`, `ctx.observe` and `@observable`
