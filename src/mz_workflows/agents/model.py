"""What an agent asks a model, and what a provider's adapter has to answer."""

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Literal, cast

from pydantic import BaseModel, Field, JsonValue

from mz_workflows.sdk.policy import Measured, Observable, Place
from mz_workflows.sdk.rules import Rule

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App

# Reasoning models can think for a while before they answer.
MODEL_TIMEOUT = timedelta(minutes=2)
# Room for what a provider adds to a request, such as its own instructions for using tools.
OVERHEAD = 2_000

type Stopped = Literal["limit", "refused", "truncated", "schema", "failed"]


class Call(BaseModel):
    """One tool the model wants to use. The arguments are whatever it wrote."""

    id: str
    tool: str
    arguments: JsonValue


class Result(BaseModel):
    """What the model is told about one of its calls."""

    id: str
    tool: str
    content: JsonValue
    error: bool = False


class Reply(BaseModel):
    """One turn of a model. It has calls, or an output, or a reason it stopped.

    raw is the provider's own form of the turn. The adapter gets it back unchanged with the
    next request, which a provider needs to continue its own reasoning.
    """

    calls: list[Call] = Field(default_factory=list)
    output: JsonValue = None
    stopped: Literal["refused", "truncated", "schema"] | None = None
    detail: str = ""
    raw: JsonValue = None


class Exchange(BaseModel):
    """A past turn with the results of its calls. note corrects a turn that had no usable answer."""

    reply: Reply
    results: list[Result] = Field(default_factory=list)
    note: str = ""


class ToolSpec(BaseModel):
    name: str
    description: str
    parameters: dict[str, JsonValue]


class Request(BaseModel):
    """Everything a model gets to see, and nothing else.

    The question is new only if one of these fields changes. An edit to a part of the case that
    no prompt or tool result shows therefore asks nothing again. account and agent are for the
    rules. An adapter does not send them.
    """

    agent: str
    account: str
    instructions: str
    prompt: str
    history: list[Exchange]
    tools: list[ToolSpec]
    output: dict[str, JsonValue]


@dataclass(frozen=True)
class Turn:
    """What the rules of a model know about one call to it."""

    account: str
    agent: str
    bound: int


class Adapter(ABC):
    """Connect a provider. An instance holds settings and never a conversation."""

    max_tokens: int = 0

    @property
    @abstractmethod
    def version(self) -> str:
        """Name every setting that changes answers. A new version asks every question again."""

    @abstractmethod
    async def turn(self, request: Request) -> Reply | Measured[Reply]:
        """Ask the provider once. Report the tokens it used with Measured.

        Raise ObservationFailed if asking again cannot help.
        """

    def bound(self, request: Request) -> int:
        """The most tokens this turn can use. A token is at least one byte of the request."""
        return len(request.model_dump_json().encode()) + self.max_tokens + OVERHEAD

    def start(self) -> None:  # noqa: B027
        """Build the client. Only a worker calls this, before it connects."""


type Model = Observable[[Request], Reply]


def register_model(
    app: "App",
    name: str,
    adapter: Adapter,
    rules: Callable[[Turn], Iterable[Rule]] | None,
    timeout: timedelta,
    place: Place | None,
) -> Model:
    async def ask(request: Request) -> Measured[Reply]:
        reply = await adapter.turn(request)
        return reply if isinstance(reply, Measured) else Measured(reply, 1)

    ask.__name__ = name
    limit = None
    if rules is not None:

        def limit(request: Request) -> Iterable[Rule]:
            return rules(Turn(request.account, request.agent, adapter.bound(request)))

        limit.__qualname__ = getattr(rules, "__qualname__", name)
    model = app.observable(version=adapter.version, timeout=timeout, rules=limit, place=place)(ask)
    model.start = adapter.start
    return cast(Model, model)
