"""S5. Agent loop with tools, one virtual object per conversation.

The conversation key serializes messages: a second message waits in the
object's queue until the first one's loop finishes, so the history in K/V
state never sees two writers. Every model call and tool call is a ctx.run, so
after a crash the loop replays them from the journal instead of repeating them.
Producers should send each message with an idempotency key (the message id)
so a redelivered event does not start a second loop.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

import restate
from restate import ObjectContext, ObjectSharedContext

from comparisons.common.services import ChatMessage, carrier, db, llm, mail

MAX_TURNS = 8


@dataclass
class UserMessage:
    customer_id: str
    text: str


async def lookup_order(order_id: str) -> str:
    order = await db.order(order_id)
    return "no such order" if order is None else repr(order)


TOOLS = {"lookup_order": lookup_order, "track_shipment": carrier.track}

conversation = restate.VirtualObject("Conversation")


@conversation.handler()
async def on_message(ctx: ObjectContext, msg: UserMessage) -> str:
    stored = await ctx.get("history", type_hint=list) or []
    history = [ChatMessage(**m) for m in stored]
    history.append(ChatMessage("user", msg.text))

    reply = "Sorry, I could not finish working on that. A person will follow up."
    for turn in range(MAX_TURNS):
        step = await ctx.run_typed(f"model turn {turn}", llm.chat, history=history)
        if step.answer is not None:
            reply = step.answer
            break
        tool = TOOLS.get(step.tool or "")
        if tool is None:
            history.append(ChatMessage("tool", f"unknown tool {step.tool}"))
            continue
        result = await ctx.run_typed(f"tool {step.tool} {turn}", tool, restate.RunOptions(type_hint=str), step.tool_arg)
        history.append(ChatMessage("tool", f"{step.tool}({step.tool_arg}) = {result}"))

    history.append(ChatMessage("assistant", reply))
    ctx.set("history", [asdict(m) for m in history])
    await ctx.run_typed(
        "email reply", mail.send, to_customer_id=msg.customer_id, subject="Re: your question", body=reply
    )
    return reply


@conversation.handler(kind="shared")
async def transcript(ctx: ObjectSharedContext) -> list[dict]:
    return await ctx.get("history", type_hint=list) or []
