"""Run an agent without a provider.

    model = app.model("model", Scripted([call("hold_dock", dock="A"), answer(summary="Held A")]))

The agent, its tools, the ledger and the engine are real. Only the answers are fixed.
"""

from collections.abc import Callable, Sequence
from typing import Any

from mz_workflows.agents.model import Adapter, Call, Reply, Request


def call(tool: str, **arguments: Any) -> Reply:
    """A turn that calls one tool."""
    return calls((tool, arguments))


def calls(*requests: tuple[str, dict[str, Any]]) -> Reply:
    """A turn that calls several tools."""
    return Reply(calls=[Call(id=f"call-{i}", tool=tool, arguments=args) for i, (tool, args) in enumerate(requests)])


def answer(**output: Any) -> Reply:
    """A turn that ends the run."""
    return Reply(output=output)


class Scripted(Adapter):
    """Give each turn of a run its reply from a list, or compute it from the request.

    A list suits an agent with one row. Use a function when several rows share the model, or
    when the reply depends on what a tool said. requests keeps what was asked.
    """

    def __init__(self, replies: Sequence[Reply] | Callable[[Request], Reply]):
        self.replies = replies
        self.requests: list[Request] = []

    @property
    def version(self) -> str:
        return "scripted"

    async def turn(self, request: Request) -> Reply:
        self.requests.append(request)
        if isinstance(self.replies, Sequence):
            return self.replies[len(request.history)]
        return self.replies(request)
