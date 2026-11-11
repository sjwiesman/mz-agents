"""S5. Agent loop with tools, one workflow per user message.

Each message is enqueued on the `chat` queue, partitioned by conversation with
a partition concurrency of one, so messages of one conversation run in order.
The conversation history is the output of the conversation's latest finished
message workflow, read back from the system database. Every model call and
tool call is a step, so recovery replays them from checkpoints.
"""

from __future__ import annotations

from dbos import DBOS, SetEnqueueOptions, SetWorkflowAttributes, SetWorkflowID

from comparisons.common.services import ChatMessage, ModelTurn, carrier, db, llm
from comparisons.dbos.s1_refund import send_mail

MAX_TURNS = 8


@DBOS.step(name="s5.chat", retries_allowed=True, max_attempts=5)
async def chat(history: list[ChatMessage]) -> ModelTurn:
    return await llm.chat(history)


@DBOS.step(name="s5.run_tool", retries_allowed=True)
async def run_tool(tool: str, arg: str) -> str:
    if tool == "lookup_order":
        return repr(await db.order(arg))
    return await carrier.track(arg)


async def load_history(conversation_id: str) -> list[ChatMessage]:
    rows = await DBOS.list_workflows_async(
        name="s5.answer_message",
        status="SUCCESS",
        attributes={"conversation_id": conversation_id},
        sort_desc=True,
        limit=1,
        load_input=False,
    )
    return list(rows[0].output) if rows else []


@DBOS.workflow(name="s5.answer_message")
async def answer_message(conversation_id: str, customer_id: str, text: str) -> list[ChatMessage]:
    history = await load_history(conversation_id)
    history.append(ChatMessage("user", text))
    answer = "Sorry, I could not work that out. A person will follow up."
    for _ in range(MAX_TURNS):
        turn = await chat(history)
        if turn.answer is not None:
            answer = turn.answer
            break
        assert turn.tool is not None and turn.tool_arg is not None
        history.append(ChatMessage("assistant", f"{turn.tool}({turn.tool_arg})"))
        history.append(ChatMessage("tool", await run_tool(turn.tool, turn.tool_arg)))
    history.append(ChatMessage("assistant", answer))
    await send_mail(customer_id, "Re: your question", answer)
    return history


async def on_user_message(conversation_id: str, message_id: str, customer_id: str, text: str) -> None:
    """The event handler. A redelivered message attaches to the existing run."""
    with (
        SetWorkflowID(f"chat-{conversation_id}-{message_id}"),
        SetEnqueueOptions(queue_partition_key=conversation_id),
        SetWorkflowAttributes({"conversation_id": conversation_id}),
    ):
        await DBOS.enqueue_workflow_async("chat", answer_message, conversation_id, customer_id, text)
