"""Run a loop as calls that the engine keeps one by one.

The core plans the calls. The function of a loop runs its body once, and NAME$range runs a stretch of
steps. State and inputs travel as JSON text, which only the steps read.
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pydantic import TypeAdapter

from mz_workflows_contracts import dumps, loads

from .actions import require_plain
from .codec import encode
from .declarations import Loop
from .planning import Plan, advance

if TYPE_CHECKING:
    from .worker import Context


@dataclass(frozen=True)
class Continue[S]:
    """Return this from a loop step to pass the state to the next step."""

    state: S


@dataclass(frozen=True)
class Stop[S]:
    """Return this from a loop step to end the loop. ctx.loop returns the state."""

    state: S


type Body[S, I] = Callable[["Context", int, S, I], Continue[S] | Stop[S]]
# Takes the state and the inputs as text, and returns whether the loop stops and the next state.
type RawBody = Callable[["Context", int, str, str], tuple[bool, str]]


def typed[S, I](loop: Loop[S, I], body: Body[S, I]) -> RawBody:
    """Convert the values of a body."""
    require_plain(body)
    states: TypeAdapter[S] = TypeAdapter(loop.state)
    given: TypeAdapter[I] = TypeAdapter(loop.inputs)

    def run(ctx: "Context", position: int, state: str, inputs: str) -> tuple[bool, str]:
        control = body(
            ctx, position, states.validate_json(state, strict=True), given.validate_json(inputs, strict=True)
        )
        if not isinstance(control, Continue | Stop):
            raise TypeError(f"loop {loop.name} must return Continue or Stop")
        return isinstance(control, Stop), encode(states, control.state)

    return run


@dataclass(frozen=True)
class Step:
    """The function that runs the body once."""

    body: RawBody

    def run(self, ctx: "Context", raw: str) -> str:
        position, state, inputs = loads(raw)
        stopped, state = self.body(ctx, position, state, inputs)
        _, found = advance("loop", None, "after", {"position": position, "stopped": stopped, "state": state})
        return _reached(found["reached"])


@dataclass(frozen=True)
class Range:
    """The function that runs a stretch of steps."""

    name: str

    def run(self, ctx: "Context", raw: str) -> str:
        first, width, state, inputs = loads(raw)
        return _reached(walk(ctx, self.name, state=state, inputs=inputs, first=first, width=width))


def walk(ctx: "Context", name: str, **start: Any) -> dict[str, Any]:
    """Make the calls of a whole loop, or of one range, and return where it ended."""
    plan = Plan("loop", **start)
    while "reached" not in plan.next:
        if part := plan.next.get("step"):
            fn, args = name, [part["position"], part["state"], part["inputs"]]
        else:
            part = plan.next["range"]
            fn, args = f"{name}$range", [part["first"], part["width"], part["state"], part["inputs"]]
        stopped, position, state = loads(ctx._call_raw(fn, dumps(args)))
        plan.send("resume", reached={"stopped": stopped, "position": position, "state": state})
    return plan.next["reached"]


def _reached(found: dict[str, Any]) -> str:
    return dumps([found["stopped"], found["position"], found["state"]])
