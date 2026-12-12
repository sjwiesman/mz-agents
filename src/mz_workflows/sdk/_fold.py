"""`ctx.fold`: a state folded through a pure transition, inside the scope that calls it."""

from __future__ import annotations

import inspect
import os
from collections.abc import Callable, Coroutine, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Generic, TypeVar, overload

from pydantic import BaseModel

from mz_workflows.sdk._pending import Pending, drive
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.jsonable import fields_of, from_json, to_json

if TYPE_CHECKING:
    from mz_workflows.sdk._pending import Decision
    from mz_workflows.sdk.ctx import Ctx, Rows
    from mz_workflows.sdk.declarations import Observable, View, Workflow

S = TypeVar("S")
I = TypeVar("I")  # noqa: E741
M = TypeVar("M", bound=BaseModel)
T = TypeVar("T")
T1 = TypeVar("T1")
T2 = TypeVar("T2")
T3 = TypeVar("T3")

# Runs every transition twice and fails the run when the two disagree, to find a transition that is not a
# function of its arguments and its reads. `mz_workflows.testing_local` turns it on; a worker turns it on
# with MZ_WORKFLOWS_CHECK_FOLDS=1.
CHECK_FOLDS: ContextVar[bool] = ContextVar("check_folds", default=os.environ.get("MZ_WORKFLOWS_CHECK_FOLDS") == "1")


@dataclass(frozen=True)
class Continue(Generic[S]):
    """What a `ctx.fold` transition returns to run the next one with `state`."""

    state: S


@dataclass(frozen=True)
class Stop(Generic[S]):
    """What a `ctx.fold` transition returns to end the fold with `state`."""

    state: S


# A transition: `async def step(r, index, state, inputs) -> Continue[S] | Stop[S]`.
Transition = Callable[["ReplayCtx", int, S, I], Coroutine[Any, Any, Continue[S] | Stop[S]]]


class ReplayCtx:
    """What a `ctx.fold` transition may use: the case's identity, reads, observations, approvals, `all`,
    nested folds and logs. Each behaves as on `Ctx`. A transition declares nothing: it returns state, and
    the code that awaits the fold declares from it. The `Ctx` of the body refuses everything else while a
    transition runs, so a transition that captured it cannot reach past these."""

    def __init__(self, ctx: Ctx) -> None:
        self._ctx = ctx

    @property
    def workflow(self) -> Workflow:
        return self._ctx.workflow

    @property
    def key(self) -> str:
        return self._ctx.key

    @property
    def stay(self) -> int:
        return self._ctx.stay

    @property
    def case_id(self) -> str:
        return self._ctx.case_id

    def rows(self, view: View[M], *, fields: Sequence[str] | None = None) -> Rows[M]:
        """As `Ctx.rows`."""
        return self._ctx.rows(view, fields=fields)

    def observe(
        self, observable: Observable[..., T], /, *args: Any, timeout: timedelta | None = None, **kwargs: Any
    ) -> Pending[T]:
        """As `Ctx.observe`."""
        return self._ctx.observe(observable, *args, timeout=timeout, **kwargs)

    def approval(self, name: str, *, show: Any, timeout: timedelta | None = None) -> Pending[Decision]:
        """As `Ctx.approval`."""
        return self._ctx.approval(name, show=show, timeout=timeout)

    @overload
    def all(self, a: Pending[T1], /) -> Pending[tuple[T1]]: ...
    @overload
    def all(self, a: Pending[T1], b: Pending[T2], /) -> Pending[tuple[T1, T2]]: ...
    @overload
    def all(self, a: Pending[T1], b: Pending[T2], c: Pending[T3], /) -> Pending[tuple[T1, T2, T3]]: ...
    @overload
    def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]: ...

    def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]:
        """As `Ctx.all`."""
        return self._ctx.all(*items)

    def fold(self, name: str, *, init: S, step: Transition[S, Any], inputs: Any = None) -> Pending[S]:
        """As `Ctx.fold`, nested in this transition."""
        return self._ctx.fold(name, init=init, step=step, inputs=inputs)

    def log(self, msg: str, **fields: Any) -> None:
        """As `Ctx.log`."""
        self._ctx.log(msg, **fields)


def transition_id(step: Callable[..., Any]) -> str:
    """The stable identity of a transition, `module:qualname`. Raises UsageError for anything but a function
    defined at the top level of a module or as a static method of a class defined there: a lambda, a
    closure, a bound method or another callable has no identity that survives a restart."""
    if inspect.ismethod(step) or not inspect.isfunction(step):
        raise UsageError(f"ctx.fold takes a function defined at module level as its step, not {step!r}")
    if step.__name__ == "<lambda>" or "<locals>" in step.__qualname__ or step.__closure__:
        raise UsageError(
            f"ctx.fold takes a function defined at module level as its step; {step.__qualname__} is a lambda "
            f"or closure: pass what it captures in `inputs`"
        )
    if not inspect.iscoroutinefunction(step):
        raise UsageError(f"ctx.fold's step {step.__qualname__} must be an async function")
    return f"{step.__module__}:{step.__qualname__}"


def _copy_like(example: Any, value: Any) -> Any:
    """A fresh copy of the JSON of `value`, validated into the type of `example` when that is a model or a
    dataclass, so a transition never shares an object with its caller or with another transition."""
    data = to_json(value)
    tp = type(example)
    return from_json(tp, data) if fields_of(tp) is not None else from_json(Any, data)


class _Fold(Pending[S]):
    """A fold: transitions run in order, from `init`, until one returns Stop."""

    def __init__(self, ctx: Ctx, name: str, init: S, step: Transition[S, Any], inputs: Any) -> None:
        super().__init__(ctx, "ctx.fold")
        self.name, self._init, self._step, self._inputs = name, init, step, inputs
        self._type = type(init)

    def _resolve(self) -> S:
        rnd, check = self._round, CHECK_FOLDS.get()
        state: Any = _copy_like(self._init, self._init)
        index = 0
        while True:
            result = self._run(index, state)
            if check:
                logs = len(rnd.logs)
                again = self._run(index, _copy_like(self._init, state))
                del rnd.logs[logs:]
                if type(again) is not type(result) or to_json(again.state) != to_json(result.state):
                    raise UsageError(
                        f"ctx.fold({self.name!r}): transition {index} returned {result!r} once and {again!r} "
                        f"on the same arguments and reads; a transition must be a function of them"
                    )
            state = _copy_like(self._init, result.state)
            if isinstance(result, Stop):
                return state
            index += 1

    def _run(self, index: int, state: Any) -> Continue[Any] | Stop[Any]:
        rnd = self._round
        inputs = _copy_like(self._inputs, self._inputs)
        rnd.replay.append((self.name, index))
        try:
            result = drive(self._step(ReplayCtx(self._ctx), index, state, inputs))
        finally:
            rnd.replay.pop()
        if not isinstance(result, Continue | Stop):
            raise UsageError(
                f"ctx.fold({self.name!r}): transition {index} returned {type(result).__name__}; it must return "
                f"Continue(state) or Stop(state)"
            )
        return result
