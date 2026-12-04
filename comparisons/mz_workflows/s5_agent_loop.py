"""S5. A chat assistant: an agent loop with tools, one case per conversation.

Start a conversation with `client.start("s5_chat", conversation_id,
{"customer_id": ...})`, send each user message with
`client.send("s5_chat", conversation_id, "message", {"text": ...})`, and end it
with a `closed` event.

Each user message is one iteration of `ctx.each`: the agent loop for that
message, which runs as a sealed scope of the conversation's case. An iteration
is fixed once it ends, so a new message runs only its own turn, and an order
that changes later never re-derives a reply already sent. Each reply is
committed: once sent, it is a fact.

The conversation ends on a `closed` event, or after `IDLE` without a new
message: each reply starts a timer of its own.
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from comparisons.common.services import ChatMessage, ModelTurn, carrier, llm
from comparisons.mz_workflows.s1_refund import Email, orders, send_mail
from mz_workflows import Ctx, Retry, Workflow, observable

MAX_TURNS = 8
IDLE = timedelta(days=30)  # How long a conversation without a new message or a `closed` event stays live.
FALLBACK = "Sorry, I could not work that out. A person will follow up."
SYSTEM = ChatMessage(
    role="user",
    content="You are a store's support assistant. Tools: lookup_order(order_id), "
    "track_shipment(tracking_no). Answer, or ask for one tool.",
)


class Conversation(BaseModel):
    customer_id: str


@observable("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=500)))
async def track_shipment(tracking_no: str) -> str:
    return await carrier.track(tracking_no)


@observable("llm.chat", version="1")
async def chat_turn(history: list[ChatMessage]) -> ModelTurn:
    """The model, called through an observable: a turn is recorded per case and reused for the same history."""
    return await llm.chat(history)


async def agent(ctx: Ctx, customer_id: str, history: list) -> str:
    for _ in range(MAX_TURNS):
        m = await ctx.observe(chat_turn, [SYSTEM, *history])
        if m.answer is not None:
            return m.answer
        if m.tool == "lookup_order" and m.tool_arg:
            row = ctx.rows(orders).get(m.tool_arg)
            # Only the customer's own orders. Other rows read as not found.
            result = row.model_dump_json() if row and row.customer_id == customer_id else "no such order"
        elif m.tool == "track_shipment" and m.tool_arg:
            result = await ctx.observe(track_shipment, m.tool_arg)
        else:
            result = "unknown tool"
        history = [*history, ChatMessage(role="tool", content=result)]
    return FALLBACK


chat = Workflow("s5_chat")


@chat.run
async def converse(ctx: Ctx, c: Conversation) -> int:
    conversation = ctx.key
    turns = ctx.each("turns", ctx.events("message"), init=[])
    async for turn in turns:
        history = [*turn.state, ChatMessage(role="user", content=turn.item["text"])]
        reply = await agent(ctx, c.customer_id, history)
        ctx.commit(
            send_mail,
            Email(
                ref=conversation,
                purpose=f"reply:{turn.index}",
                customer_id=c.customer_id,
                subject="Re: your question",
                body=reply,
            ),
        )
        turn.state = [*history, ChatMessage(role="assistant", content=reply)]
    replies = len(turns.state) // 2
    if not ctx.events("closed"):
        await ctx.sleep(IDLE, name=f"idle:{replies}")  # A new message runs the next turn instead.
    return ctx.end(replies)
