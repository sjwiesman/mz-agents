"""Model observations and bound tools as ordinary incremental transitions."""

from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass
from functools import cached_property
from hashlib import sha256
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter

from mz_workflows import Continue, Ctx, Observable, Stop

__all__ = [
    "Agent",
    "Call",
    "Decision",
    "Exchange",
    "Final",
    "Limits",
    "Proposal",
    "Reply",
    "Request",
    "Tool",
    "run_agent",
]


class Call(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tool: str
    arguments: dict[str, JsonValue]


class Final(BaseModel):
    model_config = ConfigDict(extra="forbid")
    output: dict[str, JsonValue]


class Reply(BaseModel):
    model_config = ConfigDict(extra="forbid")
    answer: Call | Final
    units: int = Field(default=1, ge=0, strict=True)


class Exchange(BaseModel):
    call: Call
    result: JsonValue


class Request(BaseModel):
    """Only this projection crosses the model provider boundary."""

    scope: str
    instructions: str
    prompt: str
    turn: int
    history: list[Exchange]
    tools: dict[str, JsonValue]
    output: dict[str, JsonValue]


@dataclass(frozen=True)
class Limits:
    turns: int = 12
    calls: int = 10
    proposals: int = 4
    request_bytes: int = 65536
    history: int | None = None

    def __post_init__(self):
        for field, n in asdict(self).items():
            if field == "history" and n is None:
                continue
            if type(n) is not int or n < 0:
                raise ValueError(f"invalid agent limit for {field}")
        if not self.turns or not self.request_bytes:
            raise ValueError("expected positive turn and request limits")


@dataclass(frozen=True)
class Tool:
    """An absent handler stages validated arguments for the workflow to review."""

    name: str
    arguments: type[BaseModel]
    handler: Callable[..., Awaitable[Any]] | None = None
    description: str = ""


@dataclass(frozen=True)
class Proposal:
    tool: str
    arguments: BaseModel


@dataclass(frozen=True)
class Decision[T]:
    output: T
    proposals: tuple[Proposal, ...]
    turns: int
    units: int


class _Inputs(BaseModel):
    prompt: str
    bindings: str
    scope: str


class _State(BaseModel):
    turns: int = 0
    units: int = 0
    calls: int = 0
    history: list[Exchange] = Field(default_factory=list)
    proposals: list[Call] = Field(default_factory=list)
    pending: Call | None = None
    final: Final | None = None


_JSON = TypeAdapter(JsonValue)


@dataclass(frozen=True)
class Agent[B: BaseModel, T: BaseModel]:
    """Register the agent in loops to include its model observation."""

    name: str
    model: Observable[Reply]
    bindings: type[B]
    output: type[T]
    instructions: str
    tools: tuple[Tool, ...] = ()
    limits: Limits = Limits()

    def __post_init__(self):
        if len(self._tools) != len(self.tools) or any(not n.isidentifier() for n in self._tools):
            raise ValueError("tool names must be unique identifiers")

    @property
    def __name__(self) -> str:
        return self.name

    @property
    def observes(self) -> tuple[Observable[Reply], ...]:
        return (self.model,)

    @cached_property
    def _tools(self) -> dict[str, Tool]:
        return {tool.name: tool for tool in self.tools}

    @cached_property
    def _schemas(self) -> dict[str, JsonValue]:
        return {
            t.name: {
                "arguments": t.arguments.model_json_schema(),
                "description": t.description,
                "staged": t.handler is None,
            }
            for t in self.tools
        }

    @cached_property
    def _output(self) -> dict[str, JsonValue]:
        return self.output.model_json_schema()

    @cached_property
    def _policy(self) -> str:
        # Code changes also require a fresh application build.
        identity = [
            self.name,
            self.model.name,
            self.model.version,
            self.instructions,
            self._schemas,
            self._output,
            self.bindings.model_json_schema(),
            asdict(self.limits),
        ]
        return sha256(_JSON.dump_json(identity)).hexdigest()

    def _parse(self, call: Call) -> tuple[Tool, BaseModel]:
        if call.tool not in self._tools:
            raise ValueError("unknown tool")
        tool = self._tools[call.tool]
        return tool, tool.arguments.model_validate(call.arguments, strict=True, extra="forbid")

    async def __call__(self, ctx: Ctx, i: int, state: _State, inputs: _Inputs) -> Continue[_State] | Stop[_State]:
        # A tool has a separate position so a changed read can leave the
        # preceding model request and every earlier tool untouched.
        if call := state.pending:
            tool, args = self._parse(call)
            if tool.handler is None:
                if len(state.proposals) >= self.limits.proposals:
                    raise ValueError("proposal limit exceeded")
                state.proposals.append(call)
                result = {"staged": True}
            else:
                bound = self.bindings.model_validate_json(inputs.bindings, strict=True)
                value = await tool.handler(ctx, bound, args)
                if isinstance(value, BaseModel):
                    value = value.model_dump(mode="json")
                result = _JSON.validate_python(value, strict=True)
            state.history.append(Exchange(call=call, result=result))
            window = self.limits.history
            if window is not None:
                state.history = state.history[-window:] if window else []
            state.calls += 1
            state.pending = None
            return Continue(state)

        request = Request(
            scope=inputs.scope,
            instructions=self.instructions,
            prompt=inputs.prompt,
            turn=state.turns + 1,
            history=state.history,
            tools=self._schemas,
            output=self._output,
        )
        if len(request.model_dump_json().encode()) > self.limits.request_bytes:
            raise ValueError("model request byte limit exceeded")
        reply = await ctx.observe(self.model, request)
        state.turns += 1
        state.units += reply.units
        if isinstance(reply.answer, Final):
            self.output.model_validate(reply.answer.output, strict=True, extra="forbid")
            state.final = reply.answer
            return Stop(state)
        # A tool cannot earn a final answer without another model turn.
        if state.turns >= self.limits.turns or state.calls >= self.limits.calls:
            raise ValueError("agent turn or tool call limit exceeded")
        state.pending = reply.answer
        return Continue(state)


async def run_agent[B: BaseModel, T: BaseModel](
    ctx: Ctx, agent: Agent[B, T], prompt: str, *, bindings: B, name: str | None = None
) -> Decision[T]:
    """Return a typed decision. The caller owns authorization of staged proposals."""
    raw = agent.bindings.model_validate(bindings, strict=True).model_dump_json()
    scope = sha256((agent._policy + raw).encode()).hexdigest()
    inputs = _Inputs(prompt=prompt, bindings=raw, scope=scope)
    state: _State = await ctx.loop(agent.name if name is None else name, init=_State(), inputs=inputs, transition=agent)
    if state.final is None:
        raise ValueError("missing final answer")
    answer = agent.output.model_validate(state.final.output, strict=True, extra="forbid")
    proposals = tuple(Proposal(p.tool, agent._parse(p)[1]) for p in state.proposals)
    return Decision(answer, proposals, state.turns, state.units)
