"""S5. An agent loop with tools. The process is `s5_agent_loop.bpmn`.

Every model call and tool call is a job. Its result is stored as a variable
when the job completes, so after a crash the process continues from the
first job that had not completed, and nothing completed runs again.
"""

from __future__ import annotations

from typing import Any

from camunda_orchestration_sdk import (
    CamundaAsyncClient,
    ConnectedJobContext,
    MessagePublicationRequest,
    MessagePublicationRequestVariables as Variables,
)
from camunda_orchestration_sdk.errors import UnexpectedStatus

from comparisons.camunda.jobs import job
from comparisons.common.services import ChatMessage, carrier, db, llm

DAY_MS = 24 * 60 * 60 * 1000


@job("chat", timeout_ms=120_000)
async def chat(job: ConnectedJobContext) -> dict[str, Any]:
    history = [ChatMessage(**m) for m in job.variables.to_dict()["history"]]
    turn = await llm.chat(history)
    return {"turn": {"answer": turn.answer, "tool": turn.tool, "tool_arg": turn.tool_arg}}


@job("run-tool")
async def run_tool(job: ConnectedJobContext) -> dict[str, Any]:
    v = job.variables.to_dict()
    tool, arg = v["turn"]["tool"], v["turn"]["tool_arg"]
    result = repr(await db.order(arg)) if tool == "lookup_order" else await carrier.track(arg)
    calls = [{"role": "assistant", "content": f"{tool}({arg})"}, {"role": "tool", "content": result}]
    return {"history": v["history"] + calls, "turns": v["turns"] + 1}


async def on_user_message(
    client: CamundaAsyncClient, conversation_id: str, message_id: str, customer_id: str, text: str
) -> None:
    """The event handler. While the first copy is buffered (one day), Zeebe
    rejects a redelivery with the same message ID as ALREADY_EXISTS."""
    variables = {"conversation_id": conversation_id, "customer_id": customer_id, "text": text}
    try:
        await client.publish_message(
            data=MessagePublicationRequest(
                name="user_message",
                correlation_key=conversation_id,
                message_id=message_id,
                time_to_live=DAY_MS,
                variables=Variables.from_dict(variables),
            )
        )
    except UnexpectedStatus as err:
        if err.status_code != 409:
            raise
