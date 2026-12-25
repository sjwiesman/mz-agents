"""Loops, built from two computes. The engine sees only calls.

The step runs the body once. The range splits a stretch of steps in half and hands the state of
the left half to the right half. Every call is saved under its position and incoming state, so a
change reruns the steps that read it, and later ones only if their state differs.

    [4,8) calls [4,6), which calls steps 4 and 5
          calls [6,8), which calls steps 6 and 7

A flat list would make the caller look up every step again. Here a change passes through one range
of each width. State and inputs travel as JSON text, so only the steps parse them. The core plans the
calls. This module makes them, runs the body and converts its values.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, NamedTuple, get_type_hints

from pydantic import TypeAdapter

from mz_workflows.sdk.app import Action, Compute, encode
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_host.planning import Plan, PlanError, advance

if TYPE_CHECKING:
    from mz_workflows.sdk.app import App, Use
    from mz_workflows.sdk.worker import Ctx


class CallPlan(Plan):
    """A plan whose events come from other calls. One that does not fit is a protocol error."""

    def send(self, event: str, **fields: Any) -> Any:
        try:
            return super().send(event, **fields)
        except PlanError as exc:
            raise ProtocolError(str(exc)) from exc


class Reached(NamedTuple):
    """Whether the loop stopped, the next position and the state there. Steps and ranges return this."""

    stopped: bool
    position: int
    state: str


@dataclass(frozen=True)
class Continue[T]:
    """Return this from a loop step to pass state on to the next step."""

    state: T


@dataclass(frozen=True)
class Stop[T]:
    """Return this from a loop step to end the loop. ctx.loop returns the state."""

    state: T


type Iteration[S] = Continue[S] | Stop[S]
"""What one step of a loop returns.

`Continue(state)` passes the state to the next step. `Stop(state)` ends the loop, and `ctx.loop` returns the state.
"""


def signature(body: Callable) -> tuple[TypeAdapter, TypeAdapter]:
    """The state and input schemas of a loop step."""
    # A frozen callable can package a static policy with a named step. Per-call bindings
    # still travel as explicit inputs.
    target = body
    params_type = getattr(type(body), "__dataclass_params__", None)
    if params_type and params_type.frozen:
        target = type(body).__call__
    params = list(inspect.signature(body).parameters.values())
    if (
        not inspect.iscoroutinefunction(target)
        or not inspect.isfunction(target)
        or not getattr(body, "__name__", "").isidentifier()
        or target.__closure__
        or len(params) != 4
        or any(p.kind != p.POSITIONAL_OR_KEYWORD or p.default is not p.empty for p in params)
    ):
        raise ValueError("expected a named async loop(ctx, i, state, inputs) without captured variables")
    hints = get_type_hints(target, include_extras=True)
    return TypeAdapter(hints[params[2].name]), TypeAdapter(hints[params[3].name])


@dataclass(eq=False)
class Loop[S, I]:
    """What app.loop returns. Run it with ctx.loop."""

    name: str
    body: Callable
    state: TypeAdapter[S]
    inputs: TypeAdapter[I]
    step: Compute
    split: Compute

    async def run(self, ctx: Ctx, state: str, inputs: str, first: int = 0, width: int | None = None) -> Reached:
        """Make the calls of the whole loop, or of one range if there is a width. The engine uses this."""
        plan = CallPlan("loop", state=state, inputs=inputs, first=first, width=width)
        while "reached" not in plan.next:
            if part := plan.next.get("step"):
                found = await ctx.call(self.step, part["position"], part["state"], part["inputs"])
            else:
                part = plan.next["range"]
                found = await ctx.call(self.split, part["first"], part["width"], part["state"], part["inputs"])
            plan.send("resume", reached=Reached(*found)._asdict())
        return Reached(**plan.next["reached"])


def build(
    app: App,
    name: str,
    body: Callable,
    uses: Iterable[Use],
    maintain: tuple[Action, ...],
    commit: tuple[Action, ...],
    step_name: str | None = None,
) -> Loop:
    """Register the computes of a loop."""
    if name in app.loops:
        raise ValueError(f"duplicate loop: {name}")
    states, given = signature(body)

    async def step(ctx, i: int, state: str, inputs: str) -> tuple[bool, int, str]:
        control = await body(ctx, i, states.validate_json(state, strict=True), given.validate_json(inputs, strict=True))
        if type(control) not in (Continue, Stop):
            raise ValueError("a loop must return Continue or Stop")
        ended = {"position": i, "stopped": isinstance(control, Stop), "state": encode(states, control.state)}
        _, found = advance("loop", None, "after", ended)
        return Reached(**found["reached"])

    async def split(ctx, lo: int, width: int, state: str, inputs: str) -> tuple[bool, int, str]:
        return await loop.run(ctx, state, inputs, lo, width)

    step.__name__ = step_name or name
    split.__name__ = f"{step.__name__}$range"
    first = app._register(Compute, None, uses, maintain, commit)(step)
    rest = app._register(Compute, None, [first], maintain, commit, recursive=True)(split)
    loop = app.loops[name] = Loop(name, body, states, given, first, rest)
    return loop
