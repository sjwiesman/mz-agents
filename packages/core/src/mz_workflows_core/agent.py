"""Run an agent as a state machine that a binding drives with plain data.

A turn of the model and each of its tool calls take one step apiece. A changed result then repeats its
own call and the turns after it, and leaves everything before it alone.

    run = Conversation(limits, state)
    run.next(tools)                 Prepare(), because the model has to be asked
    run.request(task)               Ask(request), to send to the model
    run.replied(reply)              Stepped(stop=False), because the reply has calls

    run.next(tools)                 Use(call), to run a tool
    run.used(left, content=3)       Stepped(stop=False)

    run.next(tools)                 Prepare()
    run.request(task)               Ask(request) with the result in its history
    run.replied(reply)              Check(output), because only the binding knows the output model
    run.accepted(output)            Stepped(stop=True)

Each step ends with Stepped. The binding saves the state and starts the next step from it, unless the
run is over.
"""

from collections.abc import Collection
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

from mz_workflows_contracts import dumps, loads
from mz_workflows_contracts.schema_pb2 import Identity
from mz_workflows_core.events import Left
from mz_workflows_core.tools import Declined, Effect, identity

PROPOSED = "Proposed. Not carried out."
UNKNOWN = (
    "Nobody knows yet whether this happened. Do not repeat it or do something else in its place. "
    "Say in your answer that somebody has to check it."
)

type Stopped = Literal["limit", "refused", "truncated", "schema", "failed"]


@dataclass(frozen=True)
class Limits:
    """When to stop a run.

    Args:
        turns: How often the model is asked. The run then stops with limit.
        calls: How many tool calls it can make. After that the model is told to answer.
        proposals: How many targets it can propose.
        request_bytes: The size of one request as canonical JSON. A larger one stops the run with limit.
    """

    turns: int = 12
    calls: int = 24
    proposals: int = 4
    request_bytes: int = 262_144

    def __post_init__(self):
        for name, n in asdict(self).items():
            if type(n) is not int or n < (name in ("turns", "request_bytes")):
                raise ValueError(f"invalid agent limit for {name}")


# The state of a run. Values of the type Any are plain JSON.


@dataclass
class Call:
    id: str
    tool: str
    arguments: Any


@dataclass
class Result:
    id: str
    tool: str
    content: Any
    error: bool = False


@dataclass
class Reply:
    calls: list[Call] = field(default_factory=list)
    output: Any = None
    stopped: Stopped | None = None
    detail: str = ""
    raw: Any = None


@dataclass
class Exchange:
    reply: Reply
    results: list[Result] = field(default_factory=list)
    note: str = ""


@dataclass
class Proposed:
    action: str
    target: Any


@dataclass
class State:
    """What one step hands to the next. Two equal states continue in the same way."""

    history: list[Exchange] = field(default_factory=list)
    calls: int = 0
    effects: dict[str, Effect] = field(default_factory=dict)
    proposals: dict[str, Proposed] = field(default_factory=dict)
    output: Any = None
    stopped: Stopped | None = None
    detail: str = ""


@dataclass(frozen=True)
class Task:
    """The part of a request that is the same in every turn. tools and output are JSON schemas."""

    agent: str
    account: str
    instructions: str
    prompt: str
    tools: list[dict[str, Any]]
    output: dict[str, Any]


# What the binding does next.


@dataclass(frozen=True)
class Prepare:
    """Work out the task, which can take user code. Go on with `request`."""


@dataclass(frozen=True)
class Ask:
    """Send this canonical JSON to the model. Go on with `replied` or `unanswered`."""

    request: str


@dataclass(frozen=True)
class Use:
    """Run the tool of this call. Go on with `used`."""

    call: Call


@dataclass(frozen=True)
class Check:
    """Check the answer against the output model. Go on with `accepted` or `rejected`."""

    output: Any


@dataclass(frozen=True)
class Stepped:
    """The step is over. stop says whether the run is too."""

    stop: bool = False


class Conversation:
    """One step of a run. It changes the state that it gets."""

    def __init__(self, limits: Limits, state: State):
        self.limits, self.state = limits, state

    def next(self, tools: Collection[str]) -> Prepare | Use | Stepped:
        """Run the next call of the last turn, or ask for another turn. tools has the name of each tool."""
        state, limits = self.state, self.limits
        if call := self._pending():
            if call.tool not in tools:
                return self._told(f"There is no tool {call.tool}.", error=True)
            if state.calls >= limits.calls:
                return self._told("The limit on tool calls is reached. Give the final answer.", error=True)
            return Use(call)
        if len(state.history) >= limits.turns:
            note = state.history[-1].note
            return self._stop("schema" if note else "limit", note or f"no answer in {limits.turns} turns")
        return Prepare()

    def request(self, task: Task) -> Ask | Stepped:
        """Write the request for another turn."""
        request = dumps({**vars(task), "history": [asdict(past) for past in self.state.history]})
        if (size := len(request.encode())) > self.limits.request_bytes:
            return self._stop("limit", f"the request reached {size} bytes")
        return Ask(request)

    def replied(self, reply: Reply) -> Check | Stepped:
        """Take the turn of the model."""
        if reply.stopped:
            return self._stop(reply.stopped, reply.detail)
        self.state.history.append(Exchange(reply))
        return Stepped() if reply.calls else Check(reply.output)

    def unanswered(self, reason: str) -> Stepped:
        """The model has no turn to give, and asking again does not help."""
        return self._stop("failed", reason)

    def accepted(self, output: Any) -> Stepped:
        """End the run with this answer."""
        self.state.output = output
        return Stepped(stop=True)

    def rejected(self, reason: str) -> Stepped:
        """Let the model correct its answer."""
        self.state.history[-1].note = f"That is not a valid answer. {reason}"
        return Stepped()

    def propose(self, action: str, by: Identity, payload: str) -> str:
        """Record a target for the workflow, and return what the model hears. The last one for a key counts."""
        key, target = identity(action, by, payload), Proposed(action, loads(payload))
        proposals = self.state.proposals
        earlier = proposals.get(key)
        if earlier is None and len(proposals) >= self.limits.proposals:
            raise Declined(f"A run can make {self.limits.proposals} proposals.")
        proposals[key] = target
        if earlier is None or earlier == target:
            return PROPOSED
        return f"{PROPOSED} It replaces the earlier proposal for {key}."

    def used(self, left: Left, content: Any = None, failure: str | None = None) -> Stepped:
        """Take what a tool returned, or why it failed.

        The model also hears of an action that failed without the tool looking at it. It always hears
        of an unknown outcome, because it must not try something else in its place.
        """
        self.state.effects = left.effects
        if left.unknown is not None:
            doubt = f"{UNKNOWN} ({left.unknown})"
            failure = doubt if failure is None else f"{failure} {doubt}"
        elif failure is None and left.refusal is not None:
            failure = left.refusal or "The action was refused."
        return self._told(content if failure is None else failure, error=failure is not None)

    def _pending(self) -> Call | None:
        """The next call of the last turn without a result."""
        if not self.state.history:
            return None
        last = self.state.history[-1]
        return last.reply.calls[len(last.results)] if len(last.results) < len(last.reply.calls) else None

    def _told(self, content: Any, *, error: bool) -> Stepped:
        call = self._pending()
        assert call is not None, "a result answers a call"
        self.state.history[-1].results.append(Result(call.id, call.tool, content, error))
        self.state.calls += 1
        return Stepped()

    def _stop(self, reason: Stopped, detail: str) -> Stepped:
        self.state.stopped, self.state.detail = reason, detail
        return Stepped(stop=True)
