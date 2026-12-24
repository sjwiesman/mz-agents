"""Test an agent without a provider.

    def script(request: Request) -> Reply:
        if not request.history:
            return call("hold_dock", dock="A")
        refused = request.history[-1].results[0].error
        return answer(dock=None if refused else "A")

    model = app.model("model", Scripted(script))

Only the answers of the model are fixed. The agent, its tools, the rules and the engine are real,
so a test needs a runtime and a database.
"""

from collections.abc import Callable, Sequence
from typing import Any

from mz_workflows.agents.model import Adapter, Call, Reply, Request
from mz_workflows.sdk.policy import Measured


def call(tool: str, **arguments: Any) -> Reply:
    """A turn that calls one tool, as in call("hold_dock", dock="A")."""
    return calls((tool, arguments))


def calls(*requests: tuple[str, dict[str, Any]]) -> Reply:
    """A turn that calls several tools, as in calls(("hold_dock", {"dock": "A"}), ("free_docks", {}))."""
    return Reply(calls=[Call(id=f"call-{i}", tool=tool, arguments=args) for i, (tool, args) in enumerate(requests)])


def answer(**output: Any) -> Reply:
    """A turn that ends the run with this output, as in answer(dock="A")."""
    return Reply(output=output)


class Scripted(Adapter):
    """A model that plays fixed answers.

    Give it a list with one Reply for each turn, or a function from the Request to a Reply. A list
    suits one row. Use a function if several rows share the model, or if the reply depends on what a
    tool said. requests keeps every Request it got.

    A Reply reports no usage, so a token budget keeps the whole estimate. Give Measured(reply, tokens)
    to report some.
    """

    def __init__(self, replies: Sequence[Reply | Measured[Reply]] | Callable[[Request], Reply | Measured[Reply]]):
        self.replies = replies
        self.requests: list[Request] = []

    @property
    def version(self) -> str:
        """The same for every script."""
        return "scripted"

    async def turn(self, request: Request) -> Reply | Measured[Reply]:
        """Play the next answer."""
        self.requests.append(request)
        if isinstance(self.replies, Sequence):
            return self.replies[len(request.history)]
        return self.replies(request)
