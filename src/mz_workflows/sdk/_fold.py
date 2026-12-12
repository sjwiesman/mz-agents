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

from mz_workflows.protocol.canonical import canonical
from mz_workflows.protocol.models import LogEntry
from mz_workflows.protocol.objects import from_wire, object_id
from mz_workflows.sdk._pending import Pending, drive
from mz_workflows.sdk._round import TransitionLog
from mz_workflows.sdk.errors import NeedKeys, Suspend, UsageError
from mz_workflows.sdk.history import History
from mz_workflows.sdk.jsonable import fields_of, from_json, to_json

if TYPE_CHECKING:
    from mz_workflows.sdk._pending import PendingApproval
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

    @property
    def views(self) -> tuple[View[Any], ...]:
        """As `Ctx.views`."""
        return self._ctx.views

    def rows(self, view: View[M], *, fields: Sequence[str] | None = None) -> Rows[M]:
        """As `Ctx.rows`."""
        return self._ctx.rows(view, fields=fields)

    def observe(
        self, observable: Observable[..., T], /, *args: Any, timeout: timedelta | None = None, **kwargs: Any
    ) -> Pending[T]:
        """As `Ctx.observe`."""
        return self._ctx.observe(observable, *args, timeout=timeout, **kwargs)

    def approval(
        self,
        name: str,
        *,
        show: Any,
        material: Sequence[str] | None = None,
        queue: str = "default",
        timeout: timedelta | None = None,
    ) -> PendingApproval:
        """As `Ctx.approval`. A transition that asks is never replaced by its record."""
        self._ctx._round.force_folds()
        return self._ctx.approval(name, show=show, material=material, queue=queue, timeout=timeout)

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
    """A fresh copy of the JSON of `value`, validated into the type of `example` when that is a model, a
    dataclass or a History, so a transition never shares an object with its caller or with another."""
    return _decode_like_init(example, to_json(value))


def _decode_like_init(example: Any, data: Any) -> Any:
    """JSON `data` validated into the type of `example` when that is a model, a dataclass or a History."""
    tp = type(example)
    return from_json(tp, data) if tp is History or fields_of(tp) is not None else from_json(Any, data)


def fold_id(scope: str | None, replay: Sequence[tuple[str, int]], name: str) -> str:
    """The identity of a fold within a run: the scope that awaits it, the transitions it runs in, and its
    name, as canonical JSON."""
    return canonical([scope, [list(r) for r in replay], name])


class _Fold(Pending[S]):
    """A fold: transitions run in order, from `init`, until one returns Stop.

    Each transition leaves a record: the step and code version, the content IDs of its incoming state and
    of `inputs`, the state it returned and whether it stopped, every key it read with the content ID of the
    value it saw, the records of the folds nested in it, and what it logged.

    A record of the case's latest run is reused in place of its transition when all of that matches now: the
    incoming state, `inputs`, the step, the code version, and the value of every key it read. It brings the
    records nested in it, so a later run can reuse inside a transition this one did not run. Its reads and
    logs are then reported as the transition would report them, so the run records what a run that ran every
    transition records. A transition that peeked or asked for an approval is never reused. Once a transition
    runs again and returns the state it returned before, the records after it match again."""

    def __init__(self, ctx: Ctx, name: str, init: S, step: Transition[S, Any], inputs: Any, fid: str) -> None:
        super().__init__(ctx, "ctx.fold")
        self.name, self._init, self._step, self._inputs, self._fid = name, init, step, inputs, fid
        self._type = type(init)

    def _resolve(self) -> S:
        rnd, check = self._round, CHECK_FOLDS.get()
        step, build = transition_id(self._step), rnd.code_version
        inputs_id = object_id(from_wire(to_json(self._inputs)))
        ref = rnd.fold_records_in.get(self._fid)
        previous: History = from_json(History, ref) if ref is not None else History()
        count = len(previous)
        records: list[Any] = []  # In wire form, as a History gives its values back.
        try:
            state = self._fold(previous, count, records, step, build, inputs_id, check)
        except Suspend:
            # A transition waits: the records of those before it stand, for the run after the answer.
            self._keep(self._fid, self._records(previous, count, records))
            raise
        self._keep(self._fid, self._records(previous, count, records))
        return state

    def _records(self, previous: History, count: int, records: list[Any]) -> History:
        """`records` as a History that shares with `previous` the records, from the first, they agree on."""
        shared = 0
        while shared < min(count, len(records)) and records[shared] == previous[shared]:
            shared += 1
        return previous.take(shared).extend(from_wire(r) for r in records[shared:])

    def _fold(
        self, previous: History, count: int, records: list[Any], step: str, build: str, inputs_id: str, check: bool
    ) -> Any:
        """Runs or reuses the transitions in order, appending each one's record to `records`, and returns
        the state the one that stopped returned."""
        rnd = self._round
        state: Any = _copy_like(self._init, self._init)
        index = 0
        while True:
            in_id = object_id(from_wire(to_json(state)))
            rec = previous[index] if index < count else None
            result = None if rec is None else self._reuse(rec, step, build, in_id, inputs_id)
            if result is None:
                log = TransitionLog()
                rnd.fold_logs.append(log)
                places, logged = set(rnd.folds), len(rnd.logs)
                try:
                    result = self._run(index, state)
                    if check:
                        rnd.folds = set(places)  # The second run reaches the same nested folds again.
                        self._check(index, state, result)
                finally:
                    rnd.fold_logs.pop()
                rec = {
                    "step": step,
                    "build": build,
                    "in": in_id,
                    "inputs": inputs_id,
                    "out": to_json(result.state),
                    "stop": isinstance(result, Stop),
                    "forced": log.forced,
                    "reads": [[k, sc, fa, rf, rnd.digest(k)] for k, (sc, fa, rf) in log.reads.items()],
                    "folds": {fid: to_json(h) for fid, h in sorted(log.folds.items())},
                    "logs": [e.model_dump(mode="json") for e in rnd.logs[logged:]],
                }
            records.append(rec)
            state = _copy_like(self._init, result.state)
            if isinstance(result, Stop):
                return state
            index += 1

    def _keep(self, fid: str, records: History) -> None:
        """Reports `records` as fold `fid`'s, and to every transition running, whose records name them."""
        rnd = self._round
        rnd.fold_records[fid] = records
        for log in rnd.fold_logs:
            log.folds[fid] = records

    def _reuse(self, rec: Any, step: str, build: str, in_id: str, inputs_id: str) -> Continue[Any] | Stop[Any] | None:
        """The result `rec` records, its reads reported, when it may stand for the transition: same step,
        code version, incoming state and inputs, nothing forced, and every key it read holding the value it
        saw. None otherwise. Raises NeedKeys for the keys it read that the snapshot does not know."""
        rnd = self._round
        if (rec.get("step"), rec.get("build"), rec.get("in"), rec.get("inputs")) != (step, build, in_id, inputs_id):
            return None
        if rec.get("forced"):
            return None
        reads = rec.get("reads") or []
        if unknown := [r[0] for r in reads if not rnd.knows(r[0])]:
            raise NeedKeys(unknown)
        if any(rnd.digest(key) != digest for key, _, _, _, digest in reads):
            return None
        for key, scope, fire_at, ref, _ in reads:
            rnd.get(key, fire_at=fire_at, ref=ref, scope=scope)
        for fid, nested in (rec.get("folds") or {}).items():
            self._keep(fid, from_json(History, nested))
        rnd.logs += [LogEntry.model_validate(e) for e in rec.get("logs") or []]
        state = _decode_like_init(self._init, rec["out"])
        return Stop(state) if rec.get("stop") else Continue(state)

    def _check(self, index: int, state: Any, result: Continue[Any] | Stop[Any]) -> None:
        rnd = self._round
        logs = len(rnd.logs)
        again = self._run(index, _copy_like(self._init, state))
        del rnd.logs[logs:]
        if type(again) is not type(result) or to_json(again.state) != to_json(result.state):
            raise UsageError(
                f"ctx.fold({self.name!r}): transition {index} returned {result!r} once and {again!r} "
                f"on the same arguments and reads; a transition must be a function of them"
            )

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
