"""S5. A chat assistant: an agent loop with tools, one case per conversation.

    converse (one case per conversation, user messages are events)
       |
       +-- child: s5_turn, one case per user message, runs the agent loop

Start a conversation with `client.start("s5_chat", conversation_id,
{"customer_id": ...})` and send each user message with
`client.send("s5_chat", conversation_id, "message", {"text": ...})`.

A new event re-runs `converse` from the top over every message. Earlier turns
cost nothing: each is a finished child whose result is recorded.

Each turn is a child case rather than a loop inside `converse` because
`lookup_order` reads `support.orders`, a live view. Inside one long-lived step,
an order changing between messages would re-derive every earlier turn with the
new row, ask the model new questions, and try to send different replies for
turns already answered. A finished child no longer re-runs, so the turn's
reads, model calls and reply are fixed once it finishes.
"""

from __future__ import annotations

from datetime import timedelta

from pydantic import BaseModel

from comparisons.common.services import ChatMessage, ModelTurn, carrier
from comparisons.mz_agents.s1_refund import Email, send_mail
from mz_agents.sdk import Ctx, Retry, Workflow, tool

MAX_TURNS = 8

turn = Workflow("s5_turn")
orders = turn.view("support.orders", key="order_id", columns=("customer_id", "total_cents", "tracking_no"))
chat = Workflow("s5_chat", children=[turn])


class Conversation(BaseModel):
    customer_id: str


class TurnInput(BaseModel):
    conversation: str
    customer_id: str
    index: int
    history: list[ChatMessage]


class TurnResult(BaseModel):
    reply: str


class OrderSummary(BaseModel):
    customer_id: str
    total_cents: int
    tracking_no: str | None


@tool("carrier.track", version="1", retry=Retry(max_attempts=3, backoff=timedelta(milliseconds=500)))
async def track_shipment(tracking_no: str) -> str:
    return await carrier.track(tracking_no)


SYSTEM = ChatMessage(role="user", content="You are a store's support assistant. Tools: lookup_order(order_id), "
                                          "track_shipment(tracking_no). Answer, or ask for one tool.")


@chat.step
async def converse(ctx: Ctx, convo: Conversation) -> int:
    history: list[ChatMessage] = []
    for i, message in enumerate(ctx.events("message")):
        history.append(ChatMessage(role="user", content=message["text"]))
        # Turns run one at a time: the next starts once this one has its result.
        result = await ctx.child(turn, f"{ctx.key}#{i}", TurnInput(conversation=ctx.key, customer_id=convo.customer_id,
                                                                    index=i, history=list(history)), output=TurnResult)
        history.append(ChatMessage(role="assistant", content=result.reply))
    return len(history) // 2


@turn.step
async def answer(ctx: Ctx, t: TurnInput) -> TurnResult:
    history = [SYSTEM, *t.history]
    reply = "Sorry, I could not work that out. A person will follow up."
    for _ in range(MAX_TURNS):
        # The transcript is the memo key: on a replay each model call returns its
        # recorded answer, and so does each tool call.
        step = await ctx.model(history, output=ModelTurn)
        if step.answer is not None:
            reply = step.answer
            break
        if step.tool == "lookup_order" and step.tool_arg:
            row = ctx.read(orders, step.tool_arg, into=OrderSummary)
            # Only the customer's own orders. Other rows read as not found.
            mine = row is not None and row.customer_id == t.customer_id
            result = row.model_dump_json() if mine else "no such order"  # type: ignore[union-attr]
        elif step.tool == "track_shipment" and step.tool_arg:
            result = await ctx.tool(track_shipment, step.tool_arg)
        else:
            result = "unknown tool"
        history.append(ChatMessage(role="tool", content=result))
    ctx.act(send_mail, Email(ref=t.conversation, purpose=f"reply:{t.index}", customer_id=t.customer_id,
                             subject="Re: your question", body=reply))
    ctx.finish()
    return TurnResult(reply=reply)
