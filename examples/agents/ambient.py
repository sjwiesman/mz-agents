"""An experimental agent interface. The model reads through lookups and answers with a typed value.

An agent registers as an ordinary read-only helper. It has no action grants, so the workflow that
calls it decides what the answer causes. The model is asked again only when something it saw changes.
"""

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field, JsonValue, TypeAdapter, ValidationError

from mz_workflows import App, Continue, Ctx, Function, Observable, ObservationFailed, Stop, View
from mz_workflows.agents import Call, Exchange, Final, Reply, Request

FOREVER = datetime(2100, 1, 1, tzinfo=UTC)


class Undecided(BaseModel):
    """The model gave no usable answer. The caller chooses what that means."""

    undecided: str


@dataclass(frozen=True)
class Look:
    """The model fills in `asks`. Trusted code combines it with the bound value to form the key."""

    source: View | Function
    description: str
    key: Callable[[Any, Any], str]
    asks: type[BaseModel] | None = None


class _Inputs(BaseModel):
    prompt: str
    bound: str


class _State(BaseModel):
    turns: int = 0
    history: list[Exchange] = Field(default_factory=list)
    pending: Call | None = None
    output: dict[str, JsonValue] | None = None
    failed: str | None = None


_NOTHING: dict[str, JsonValue] = {"type": "object", "properties": {}, "additionalProperties": False}


@dataclass(frozen=True)
class _Turn:
    name: str
    model: Observable[Reply]
    instructions: str
    gives: TypeAdapter[Any]
    binds: TypeAdapter[Any]
    turns: int
    looks: dict[str, Look] = field(default_factory=dict)

    @property
    def __name__(self) -> str:
        return f"{self.name}_turn"

    @property
    def observes(self) -> tuple[Observable[Reply], ...]:
        return (self.model,)

    async def __call__(self, ctx: Ctx, i: int, state: _State, inputs: _Inputs) -> Continue[_State] | Stop[_State]:
        # A lookup has its own position. When its row changes, the turns before it stay reusable.
        if call := state.pending:
            look = self.looks.get(call.tool)
            if look is None:
                return self._fail(state, f"unknown lookup {call.tool}")
            try:
                asked = look.asks.model_validate(call.arguments, strict=True, extra="forbid") if look.asks else None
            except ValidationError:
                return self._fail(state, f"invalid arguments for {call.tool}")
            row = ctx.rows(look.source).get(look.key(self.binds.validate_json(inputs.bound), asked))
            result = row.model_dump(mode="json") if isinstance(row, BaseModel) else row
            state.history.append(Exchange(call=call, result=result))
            state.pending = None
            return Continue(state)

        if state.turns >= self.turns:
            return self._fail(state, "turn limit")
        tools: dict[str, JsonValue] = {
            name: {
                "arguments": look.asks.model_json_schema() if look.asks else _NOTHING,
                "description": look.description,
                "staged": False,
            }
            for name, look in self.looks.items()
        }
        # The bound value stays out of the request. Its changes cost nothing unless a lookup moves.
        request = Request(
            scope=self.name,
            instructions=self.instructions,
            prompt=inputs.prompt,
            turn=state.turns + 1,
            history=state.history,
            tools=tools,
            output=self.gives.json_schema(),
        )
        try:
            reply = await ctx.observe(self.model, request)
        except ObservationFailed as exc:
            return self._fail(state, str(exc))
        state.turns += 1
        if isinstance(reply.answer, Call):
            state.pending = reply.answer
            return Continue(state)
        assert isinstance(reply.answer, Final)
        try:
            self.gives.validate_python(reply.answer.output, strict=True)
        except ValidationError as exc:
            return self._fail(state, f"invalid answer with {exc.error_count()} errors")
        state.output = reply.answer.output
        return Stop(state)

    @staticmethod
    def _fail(state: _State, reason: str) -> Stop[_State]:
        # An exception here would stop the runtime. A bad answer is an ordinary value instead.
        state.failed = reason
        return Stop(state)


def agent(
    app: App,
    name: str,
    *,
    shows: type[BaseModel],
    gives: type[BaseModel],
    model: Observable[Reply],
    instructions: str,
    binds: type[BaseModel] | None = None,
    looks: dict[str, Look] | None = None,
    turns: int = 4,
) -> Function:
    """Register a helper. Call it with the shown value, followed by the bound value if there is one."""
    looks = looks or {}
    turn = _Turn(name, model, instructions, TypeAdapter(gives), TypeAdapter(binds or type(None)), turns, looks)

    async def ask(ctx: Ctx, shown: BaseModel, bound: BaseModel | None) -> Any:
        inputs = _Inputs(prompt=shown.model_dump_json(), bound=turn.binds.dump_json(bound).decode())
        state: _State = await ctx.loop(name, init=_State(), inputs=inputs, transition=turn)
        if state.failed is not None:
            return Undecided(undecided=state.failed)
        return gives.model_validate(state.output, strict=True)

    async def alone(ctx: Ctx, shown: Any) -> Any:
        return await ask(ctx, shown, None)

    async def bound(ctx: Ctx, shown: Any, bound: Any) -> Any:
        return await ask(ctx, shown, bound)

    body = bound if binds else alone
    body.__name__ = name
    body.__annotations__ = {"shown": shows, "return": gives | Undecided} | ({"bound": binds} if binds else {})
    return app.compute(reads=[look.source for look in looks.values()], loops=[turn])(body)


async def keep_standing(ctx: Ctx) -> None:
    """Leave the last decision's actions in place until something this run read changes.

    A run that returns without declaring a hold releases it. A suspended run has no such authority.
    """
    await ctx.sleep_until(FOREVER)
