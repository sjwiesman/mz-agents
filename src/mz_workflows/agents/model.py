"""What an agent asks a model, and what a provider's adapter has to answer."""

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Literal, cast

from pydantic import BaseModel, Field, JsonValue

from mz_workflows.sdk.policy import Measured, Observable, Place
from mz_workflows.sdk.rules import Rule
from mz_workflows_contracts import ContractError, dumps
from mz_workflows_host.planning import advance

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App

# Reasoning models can think for a while before they answer.
MODEL_TIMEOUT = timedelta(minutes=2)

type Stopped = Literal["limit", "refused", "truncated", "schema", "failed"]


class Call(BaseModel):
    """One tool the model wants to use. The arguments are whatever it wrote, not checked yet."""

    id: str
    tool: str
    arguments: JsonValue


class Result(BaseModel):
    """What the model is told about one of its calls. error is set if the call failed."""

    id: str
    tool: str
    content: JsonValue
    error: bool = False


class Reply(BaseModel):
    """One turn of a model, as an Adapter returns it. It has calls, or output, or stopped.

    raw is the provider's own form of the turn. The adapter gets it back unchanged with the next
    request, which a provider needs to continue its own reasoning.
    """

    calls: list[Call] = Field(default_factory=list)
    output: JsonValue = None
    stopped: Literal["refused", "truncated", "schema"] | None = None
    detail: str = ""
    raw: JsonValue = None


class Exchange(BaseModel):
    """A past turn with the results of its calls. note says what was wrong with a turn without a usable
    answer.
    """

    reply: Reply
    results: list[Result] = Field(default_factory=list)
    note: str = ""


class ToolSpec(BaseModel):
    name: str
    description: str
    parameters: dict[str, JsonValue]


class Request(BaseModel):
    """Everything a model gets to see in one turn, for an Adapter to send.

    The model is asked again only if one of these fields changes. An edit to the row that no prompt or
    tool result shows asks nothing. account and agent are for the rules, and an adapter does not send
    them.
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
    """What the rules of a model know about one call to it.

        def turn_rules(turn: Turn):
            yield tokens.take(turn.account, turn.bound, estimate=True)

    It has three fields:

        account    who pays, from account= of the agent, or else the agent's name
        agent      the name of the agent
        bound      the most tokens the call can use, far more than it usually does

    Take bound as an estimate. The usage that the adapter reports then replaces it. If it reports none,
    the estimate stays spent.
    """

    account: str
    agent: str
    bound: int


class Adapter(ABC):
    """Connect a model provider. Implement version and turn.

        class Local(Adapter):
            version = "local-1"

            async def turn(self, request: Request) -> Reply:
                ...

    An instance holds settings and never a conversation, because any worker can take the next turn.
    Claude and OpenAI are ready to use.
    """

    max_tokens: int = 0

    @property
    @abstractmethod
    def version(self) -> str:
        """Names every setting that changes answers. A new version asks every question again."""

    @abstractmethod
    async def turn(self, request: Request) -> Reply | Measured[Reply]:
        """Ask the provider once. Return Measured(reply, tokens) to report the usage.

        Report only what the provider counted, at most bound. A plain Reply reports nothing, and the
        whole estimate stays spent. Measured(reply, 0) gives all of it back.

        Raise ObservationFailed if asking again cannot help. The run then stops with failed. After any
        other exception the engine asks again a few times, and mw.failures then lists the question.
        """

    def bound(self, request: Request) -> int:
        """The most tokens this turn can use, for Turn.bound. A token is at least one byte of the request.

        The core adds room for what a provider puts around a request, such as its own instructions for
        using tools.
        """
        size = {"request": request.model_dump(mode="json"), "max_tokens": self.max_tokens}
        _, found = advance("model", None, "bound", size)
        return found["bound"]["units"]

    def start(self) -> None:  # noqa: B027
        """Build the client. Every worker calls this before it connects, and nobody else, so the runtime needs no key.

        Keep the client in mz_workflows.per_worker, because each worker has its own event loop."""


type Model = Observable[[Request], Reply]


def register_model(
    app: "App",
    name: str,
    adapter: Adapter,
    rules: Callable[[Turn], Iterable[Rule]] | None,
    timeout: timedelta,
    place: Place | None,
) -> Model:
    # The annotation is the type on the wire. A Measured around the reply never gets there.
    async def ask(request: Request) -> Reply:
        found = await adapter.turn(request)
        reply = found.value if isinstance(found, Measured) else found
        try:
            dumps(reply.model_dump(mode="json"))
        except ContractError as exc:
            # The model wrote it, so an integer that is too long must not stop the other workflows.
            reply = Reply(stopped="schema", detail=str(exc))
        # Without a report the whole estimate stands, so a missing one must not turn into a number.
        return cast(Reply, Measured(reply, found.units)) if isinstance(found, Measured) else reply

    ask.__name__ = name
    limit = None
    if rules is not None:

        def limit(request: Request) -> Iterable[Rule]:
            return rules(Turn(request.account, request.agent, adapter.bound(request)))

    model = cast(Model, app.observable(version=adapter.version, timeout=timeout, rules=limit, place=place)(ask))
    model.start = adapter.start
    app.models[name] = model
    return model
