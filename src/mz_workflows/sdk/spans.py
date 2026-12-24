"""Typed transition boundaries and the exact range questions shared by both peers."""

from __future__ import annotations

import inspect
import json
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import NamedTuple, get_type_hints

from pydantic import TypeAdapter

from mz_workflows.protocol.framed import digest
from mz_workflows.protocol.session import ProtocolError

SPAN = "$span"
MAX_END = 1 << 30
MAX_DEPTH = 16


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
    hints = get_type_hints(target)
    return TypeAdapter(hints[params[2].name]), TypeAdapter(hints[params[3].name])


def pack(values: tuple) -> str:
    return json.dumps(values, separators=(",", ":"), ensure_ascii=False)


class Boundary(NamedTuple):
    stopped: bool
    end: int
    state: str

    def encode(self) -> str:
        return pack(self)

    @classmethod
    def decode(cls, raw: str) -> Boundary:
        boundary = cls(*json.loads(raw))
        if (
            type(boundary.stopped) is not bool
            or type(boundary.end) is not int
            or not isinstance(boundary.state, str)
            or boundary.encode() != raw
        ):
            raise ProtocolError("invalid span answer")
        return boundary


@dataclass(frozen=True)
class Span:
    base: str
    transition: str
    path: str
    name: str
    initial: str
    inputs: str
    depth: int
    lo: int
    width: int
    state: str

    @property
    def seed(self) -> str:
        # Driver fields enter the seed only through explicit state and inputs.
        return digest("loop", [self.base, self.transition, self.path, self.name, self.initial, self.inputs, self.depth])

    def encode(self) -> str:
        return pack(
            (
                self.base,
                self.transition,
                self.path,
                self.name,
                self.initial,
                self.inputs,
                self.depth,
                self.lo,
                self.width,
                self.state,
            )
        )

    @classmethod
    def decode(cls, raw: str) -> Span:
        s = cls(*json.loads(raw))
        if (
            not all(isinstance(v, str) for v in (s.base, s.transition, s.path, s.name, s.initial, s.inputs, s.state))
            or not s.name
            or any(type(v) is not int for v in (s.depth, s.lo, s.width))
            or not 1 <= s.depth <= MAX_DEPTH
            or s.width < 1
            or s.width & (s.width - 1)
            or s.lo < 0
            or s.lo % s.width
            or s.lo + s.width > MAX_END
            or s.encode() != raw
        ):
            raise ProtocolError("invalid span descriptor")
        return s

    def scope(self) -> tuple[str, int]:
        return digest("nested", [self.seed, self.lo]), self.depth + 1

    def half(self, left: Boundary | None = None) -> Span:
        if self.width <= 1 or (left and left.stopped):
            raise ProtocolError("invalid span descent")
        width = self.width // 2
        return replace(
            self, lo=self.lo + width if left else self.lo, width=width, state=left.state if left else self.state
        )

    def following(self, result: Boundary) -> Span:
        if result.stopped or result.end >= MAX_END:
            raise ProtocolError("loop position limit exceeded")
        return replace(self, lo=result.end, width=result.end, state=result.state)


def scope(fn: str, args: str, driver: bool) -> tuple[str, int]:
    if fn == SPAN:
        return Span.decode(args).scope()
    return digest("call", [fn, None if driver else args]), 1
