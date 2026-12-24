"""Let a model play the people an agent writes to."""

from pydantic import BaseModel

from mz_workflows.agents import Adapter, Request
from mz_workflows.sdk.policy import Measured


class Letter(BaseModel):
    text: str


async def speak(adapter: Adapter, name: str, instructions: str, thread: str) -> str:
    """What this person answers. It happens outside the engine, like any reply from the world."""
    request = Request(
        agent=name,
        account=name,
        instructions=instructions,
        prompt=thread,
        history=[],
        tools=[],
        output=Letter.model_json_schema(),
    )
    reply = await adapter.turn(request)
    if isinstance(reply, Measured):
        reply = reply.value
    return Letter.model_validate(reply.output).text
