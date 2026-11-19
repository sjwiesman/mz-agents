"""Awaitable operations: resolve a snapshot value or suspend the current round."""

from __future__ import annotations

import os
import sys
from collections.abc import Generator, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar

from mz_agents.protocol.identity import (
    approval_fingerprint,
    call_fingerprint,
    material_of,
)
from mz_agents.protocol.keys import (
    after_key,
    child_race_name,
    child_result_key,
    confirm_race_name,
    events_key,
    outcome_key,
    result_key,
    row_id_text,
    sealed_key,
    undoable_key,
)
from mz_agents.protocol.models import (
    Approval,
    Call,
    Child,
    ScopeDone,
    ToolCallRequest,
)
from mz_agents.sdk._replay import _ABSENT, _drive, first_scope, ms_of, step_scope
from mz_agents.sdk.errors import (
    ChildFailedError,
    ChildInputMismatchError,
    ChildTimeoutError,
    EffectFailedError,
    EffectSupersededError,
    EffectTimeoutError,
    EffectUndoneError,
    EffectUnknownError,
    NeedKeys,
    SignalTimeoutError,
    StepInputChangedError,
    Suspend,
    ToolTimeoutError,
    UsageError,
)
from mz_agents.sdk.jsonable import from_json, to_identity_json, to_json
from mz_agents.sdk.timescale import ms

if TYPE_CHECKING:
    from mz_agents.sdk.ctx import Ctx
    from mz_agents.sdk.declarations import StepFn, View

R = TypeVar("R")
T = TypeVar("T")

ApprovalOutcome = Literal["approved", "rejected", "edited", "timed_out"]


@dataclass(frozen=True)
class Decision:
    """A person's answer to `ctx.approval`.

    outcome   "approved", "rejected", "edited", or "timed_out" when the approval's
              timeout won. A timed-out Decision carries no other field.
    note      the reviewer's free-text note, if any.
    approver  who answered.
    edited    the reviewer's replacement for `show` when outcome is "edited",
              as raw JSON. Validate it before acting on it.
    """

    outcome: ApprovalOutcome
    note: str | None = None
    approver: str | None = None
    edited: Any = None


class Pending(Generic[T]):
    """Something a body awaits, as `ctx.tool`, `ctx.approval`,
    `ctx.child`, `ctx.sleep`, `ctx.first` and `ctx.act` return it. Creating one does
    nothing, except for `ctx.act`, which declares its effect at once. Awaiting it
    records its emission and looks its key up: it returns the value, or ends the
    round.

    A body must await every Pending it creates, directly or through `ctx.all`.
    One that is never awaited would silently do nothing, so the run fails with
    UsageError naming where it was created. The exception is an EffectHandle:
    left unawaited, its effect is fire and forget."""

    _must_await = True
    # The type its value is validated into, for `ctx.first` answering from its seal.
    _type: Any = Any

    def __init__(self, ctx: Ctx, what: str) -> None:
        self._ctx = ctx
        self._awaited = False
        self._what = what
        # Where user code created it, for the "never awaited" error.
        frame = sys._getframe(3)  # Pending <- subclass <- the Ctx method <- user code
        self._where = f"{os.path.basename(frame.f_code.co_filename)}:{frame.f_lineno}"
        ctx._pending.append(self)

    def _resolve(self, ctx: Ctx) -> T:
        raise NotImplementedError

    def __await__(self) -> Generator[Any, None, T]:
        self._awaited = True
        return self._resolve(self._ctx)
        yield  # pragma: no cover - makes this a generator, though nothing ever yields


def _timed_out(val: Any) -> bool:
    """Whether a race key resolved by its deadline rather than by the awaited key."""
    return isinstance(val, dict) and bool(val.get("timed_out"))


class _Call(Pending[Any]):
    def __init__(
        self,
        ctx: Ctx,
        what: str,
        request: ToolCallRequest,
        output: Any,
        error: type[Exception],
        timeout: timedelta | None = None,
    ) -> None:
        super().__init__(ctx, what)
        self.request = request
        self.output = output
        self._type = output
        self.error = error
        self.timeout = timeout

    def _resolve(self, ctx: Ctx) -> Any:
        fp = call_fingerprint(ctx.workflow.name, ctx.key, self.request, ctx._scope)
        awaited, val = ctx._lookup_result(result_key(fp), self.timeout, race=f"call:{fp}")
        if self.timeout is not None and _timed_out(val):
            raise ToolTimeoutError(f"{self._what} got no answer in {self.timeout}")
        if val is _ABSENT:
            # Only an unanswered call is emitted: an answered one is already in the ledger.
            ctx._calls.setdefault(
                fp,
                Call(
                    fingerprint=fp,
                    kind=self.request.kind,
                    request=self.request,
                    scope=ctx._scope,
                ),
            )
            raise Suspend([awaited])
        if val.get("error") is not None:
            raise self.error(val["error"])
        return from_json(self.output, val.get("result"))


class _Approval(Pending[Decision]):
    def __init__(
        self, ctx: Ctx, name: str, show: Any, material: Sequence[str] | None, queue: str, timeout: timedelta | None
    ) -> None:
        super().__init__(ctx, "ctx.approval")
        self.name, self.show, self.material, self.queue, self.timeout = name, show, material, queue, timeout
        self._type = Decision

    def _resolve(self, ctx: Ctx) -> Decision:
        show = to_identity_json(self.show)
        material = material_of(show, self.material)
        fp = approval_fingerprint(ctx.workflow.name, ctx.key, self.name, material, ctx._scope)
        prior = ctx._approvals.get((ctx._scope, self.name))
        if prior is not None and prior.fingerprint != fp:
            raise UsageError(
                f"approval {self.name!r} asked twice in one run with different material; use distinct names"
            )
        ctx._approvals[(ctx._scope, self.name)] = Approval(
            fingerprint=fp, name=self.name, queue=self.queue, show=show, material=material, scope=ctx._scope
        )
        awaited, val = ctx._lookup_result(result_key(fp), self.timeout, race=ctx._scoped(self.name))
        if self.timeout is not None and _timed_out(val):
            return Decision(outcome="timed_out")
        if val is _ABSENT:
            raise Suspend([awaited])
        r = val.get("result") or {}
        outcome: Any = r.get("outcome")  # One of ApprovalOutcome, written by the runtime.
        return Decision(outcome=outcome, note=r.get("note"), approver=r.get("approver"), edited=r.get("edited"))


class EffectHandle(Pending[R]):
    """One declared effect, as `ctx.act` returns it. `effect_id`, `action` and
    `issue` name it. Await it for what the action body returned, or leave it
    unawaited to fire and forget."""

    _must_await = False

    def __init__(
        self, ctx: Ctx, effect_id: str, action: str, issue: int, result_type: Any, timeout: timedelta | None
    ) -> None:
        super().__init__(ctx, "ctx.act")
        self.effect_id, self.action, self.issue = effect_id, action, issue
        self.result_type, self.timeout = result_type, timeout
        self._type = result_type

    def _resolve(self, ctx: Ctx) -> R:
        eid = self.effect_id
        key = outcome_key(eid)
        awaited, val = ctx._lookup_result(key, self.timeout, race=confirm_race_name(eid))
        if self.timeout is not None and _timed_out(val):
            raise EffectTimeoutError(
                eid, "timed_out", f"effect {eid} not confirmed in {self.timeout}", issue=self.issue
            )
        if val is _ABSENT:
            raise Suspend([awaited])
        state = val.get("state")
        if state == "confirmed":
            return from_json(self.result_type, val.get("result"))
        if state == "compensated":
            raise EffectUndoneError(
                eid,
                state,
                f"effect {eid} was undone",
                issue=self.issue,
                result=from_json(self.result_type, val.get("result")),
            )
        cls = {"unknown": EffectUnknownError, "superseded": EffectSupersededError}.get(state, EffectFailedError)
        error = val.get("error")
        raise cls(eid, state, None if error is None else f"effect {eid} is {state}: {error}", issue=self.issue)


class _Sleep(Pending[None]):
    def __init__(self, ctx: Ctx, name: str, until: datetime | None, duration: timedelta | None) -> None:
        super().__init__(ctx, "ctx.sleep")
        self.name, self.until, self.duration = name, until, duration
        self._type = None

    def _resolve(self, ctx: Ctx) -> None:
        key = after_key(ctx.workflow.name, ctx.key, ctx._scoped(self.name))
        if self.until is not None:
            fire_at = ms_of(self.until)
        else:
            assert self.duration is not None
            fire_at = ctx._timers.get(key, ctx._read_at + ms(self.duration))
        if ctx._get(key, fire_at=fire_at) is _ABSENT:
            raise Suspend([key])


class _Until(Pending[Any]):
    def __init__(
        self, ctx: Ctx, view: View[Any], key: Any, predicate: Any, timeout: timedelta | None, name: str | None
    ) -> None:
        super().__init__(ctx, "ctx.until")
        self.view, self.key, self.predicate, self.timeout = view, key, predicate, timeout
        self._type = view.row | None
        self.name = name if name is not None else f"{view.relation}:{row_id_text(key)}"

    def _resolve(self, ctx: Ctx) -> Any:
        row = ctx.read(self.view, self.key)
        if row is not None and self.predicate(row):
            return row
        rows = ctx._row_keys(self.view, self.key, self.view.columns)
        if self.timeout is None:
            raise Suspend(rows)
        key = after_key(ctx.workflow.name, ctx.key, ctx._scoped(f"until:{self.name}"))
        if ctx._get(key, fire_at=ctx._timers.get(key, ctx._read_at + ms(self.timeout))) is _ABSENT:
            raise Suspend([key, *rows])
        return None


class _Signal(Pending[Any]):
    def __init__(self, ctx: Ctx, name: str, timeout: timedelta | None) -> None:
        super().__init__(ctx, "ctx.signal")
        self.name, self.timeout = name, timeout

    def _resolve(self, ctx: Ctx) -> Any:
        key = events_key(ctx.workflow.name, ctx.key, self.name)
        awaited, val = ctx._lookup_result(key, self.timeout, race=ctx._scoped(f"signal:{self.name}"))
        if self.timeout is not None and _timed_out(val):
            raise SignalTimeoutError(self.name, self.timeout)
        if val is _ABSENT:
            raise Suspend([awaited])
        return val[0]


class _Undo(Pending[None]):
    def __init__(self, ctx: Ctx) -> None:
        super().__init__(ctx, "ctx.undo")
        self._type = None

    def _resolve(self, ctx: Ctx) -> None:
        val = ctx._get(undoable_key(ctx.workflow.name, ctx.key))
        for e in [] if val is _ABSENT else val:  # Newest confirmed first.
            action = ctx._actions.get(e["action"])
            if action is None or action.undo is None:
                raise UsageError(
                    f"effect {e['effect_id']} of {e['action']} has an undo, but this endpoint does "
                    f"not serve {e['action']} with undo="
                )
            handle = ctx.act(action.undo, action.undo_of(e["args"], e["result"]), compensates=e["effect_id"])
            handle._awaited = True
            handle._resolve(ctx)  # One at a time: waits here until this undo confirms.


class _Child(Pending[Any]):
    def __init__(
        self,
        ctx: Ctx,
        workflow: str,
        case_id: str,
        input: Any,
        output: Any,
        timeout: timedelta | None,
        retain: timedelta | None,
    ) -> None:
        super().__init__(ctx, "ctx.child")
        self.workflow, self.case_id, self.input, self.output = workflow, case_id, input, output
        self.timeout, self.retain = timeout, retain
        self._type = output

    def _resolve(self, ctx: Ctx) -> Any:
        """Declares the child with its input, and returns what it returned. Declared twice in one run,
        the child keeps the longer retention, and no expiry when either has none."""
        wf, case_id = self.workflow, self.case_id
        if wf not in ctx._allowed_children:
            raise UsageError(f"{ctx.workflow.name} may not start {wf}; add it to Workflow(children=...)")
        inp = to_json(self.input)
        retain_ms = None if self.retain is None else ms(self.retain)
        prior = ctx._children.get((wf, case_id))
        if prior is None:
            child = Child(workflow=wf, case_id=case_id, input=inp, retain_ms=retain_ms, scope=ctx._scope)
        elif prior.input != inp:
            raise UsageError(f"child {wf}/{case_id} started twice with different input")
        else:
            child = ctx._tagged(prior, ctx._scope)
            kept = None if prior.retain_ms is None or retain_ms is None else max(prior.retain_ms, retain_ms)
            if kept != child.retain_ms:
                child = child.model_copy(update={"retain_ms": kept})
        ctx._children[(wf, case_id)] = child
        key = child_result_key(wf, case_id)
        awaited, val = ctx._lookup_result(key, self.timeout, race=ctx._scoped(child_race_name(wf, case_id)))
        if self.timeout is not None and _timed_out(val):
            raise ChildTimeoutError(wf, case_id, self.timeout)
        if val is _ABSENT:
            raise Suspend([awaited])
        if val.get("input") != inp:
            raise ChildInputMismatchError(self.workflow, self.case_id, inp, val.get("input"))
        if val.get("status") == "failed":
            raise ChildFailedError(self.workflow, self.case_id, val.get("error"))
        return from_json(self.output, val.get("output"))


class _Step(Pending[Any]):
    def __init__(self, ctx: Ctx, step: StepFn[Any], args: tuple[Any, ...], key: Any, timeout: timedelta | None) -> None:
        super().__init__(ctx, "ctx.step")
        self.step, self.args, self.key, self.timeout = step, args, key, timeout

    @property
    def _type(self) -> Any:  # type: ignore[override]
        return self.step.result_type

    def _resolve(self, ctx: Ctx) -> Any:
        fn = self.step
        if fn.workflow is not ctx.workflow.origin:
            raise UsageError(f"{fn!r} is a step of {fn.workflow.name}, not of {ctx.workflow.origin.name}")
        if len(self.args) != len(fn.param_types):
            raise UsageError(f"{fn!r} takes {len(fn.param_types)} args, not {len(self.args)}")
        inp = {"args": to_identity_json(list(self.args))}
        scope, generation, val = self._seal(ctx)
        if val is not _ABSENT:
            return self._sealed_output(val, inp)
        output = self._run(ctx, scope, generation)
        out = to_json(output)
        ctx._scopes_done[scope] = ScopeDone(scope=scope, output=out, input=inp)
        return from_json(fn.result_type, out)

    def _seal(self, ctx: Ctx) -> tuple[str, int, Any]:
        """Find the first seal that automatic undo has not voided."""
        generation = 0
        while True:
            scope = ctx._scoped(step_scope(self.step, self.args, self.key, generation))
            val = ctx._get(sealed_key(ctx.workflow.name, ctx.key, scope), scope=scope)
            if val is _ABSENT or val.get("status") != "voided":
                return scope, generation, val
            generation += 1

    def _sealed_output(self, val: Any, inp: dict[str, Any]) -> Any:
        if val.get("input") != inp:
            got = val.get("input")
            raise StepInputChangedError(
                f"step {self.step.name} with key {self.key!r}",
                inp["args"],
                got.get("args") if isinstance(got, dict) else got,
            )
        return from_json(self.step.result_type, val.get("output"))

    def _run(self, ctx: Ctx, scope: str, generation: int) -> Any:
        fn = self.step
        args = [from_json(t, to_json(a)) for t, a in zip(fn.param_types, self.args, strict=False)]
        try:
            return ctx._in_scope(scope, generation, lambda: _drive(fn._fn(ctx, *args)))
        except Suspend as e:
            if self.timeout is None:
                raise
            timer = after_key(ctx.workflow.name, ctx.key, f"{scope}/timeout")
            fired = ctx._get(timer, fire_at=ctx._timers.get(timer, ctx._read_at + ms(self.timeout)))
            if fired is _ABSENT:
                raise Suspend([*e.keys, timer]) from None
            raise ChildTimeoutError(ctx.workflow.name, f"{ctx.key}/{scope}", self.timeout) from None


class _All(Pending[tuple[Any, ...]]):
    def __init__(self, ctx: Ctx, items: Sequence[Pending[Any] | None]) -> None:
        super().__init__(ctx, "ctx.all")
        self.items = items
        for item in items:
            if item is not None:
                item._awaited = True  # Awaited through this.

    @property
    def _type(self) -> Any:  # type: ignore[override]
        return tuple[tuple(Any if item is None else item._type for item in self.items)] if self.items else tuple[()]

    def _resolve(self, ctx: Ctx) -> tuple[Any, ...]:
        # Every item is looked up even after one waits or fails, so a single round
        # collects every unknown key. Precedence: needs, then waiting, then the
        # first error.
        values: list[Any] = []
        missing: list[str] = []
        waiting: list[str] = []
        errors: list[Exception] = []
        for item in self.items:
            if item is None:
                values.append(None)
                continue
            try:
                values.append(item._resolve(ctx))
            except NeedKeys as e:
                missing += [k for k in e.keys if k not in missing]
                values.append(None)
            except Suspend as e:
                waiting += [k for k in e.keys if k not in waiting]
                values.append(None)
            except Exception as e:  # noqa: BLE001 - re-raised once every item has been looked up
                errors.append(e)
                values.append(None)
        if missing:
            raise NeedKeys(missing)
        if waiting:
            raise Suspend(waiting)
        if errors:
            raise errors[0]
        return tuple(values)


class _First(Pending[tuple[int, Any]]):
    def __init__(self, ctx: Ctx, waits: Sequence[Pending[Any]], name: str) -> None:
        super().__init__(ctx, "ctx.first")
        self.waits, self.name = waits, name
        for wait in waits:
            wait._awaited = True  # Awaited through this.

    def _resolve(self, ctx: Ctx) -> tuple[int, Any]:
        generation = 0
        while True:  # Past every seal of it an automatic undo voided.
            scope = ctx._scoped(first_scope(self.name, generation))
            val = ctx._get(sealed_key(ctx.workflow.name, ctx.key, scope), scope=scope)
            if val is _ABSENT:
                break
            if val.get("status") != "voided":
                out = val.get("output") or {}
                index = out.get("index")
                if not isinstance(index, int) or not 0 <= index < len(self.waits):
                    raise UsageError(
                        f"ctx.first({self.name!r}) was sealed with wait {index}, and this run "
                        f"passes {len(self.waits)} waits"
                    )
                return index, from_json(self.waits[index]._type, out.get("value"))
            generation += 1
        if scope in ctx._firsts:
            raise UsageError(f"ctx.first(name={self.name!r}) reached twice in one run; give each its own name")
        ctx._firsts.add(scope)
        return ctx._in_scope(scope, generation, lambda: self._race(ctx, scope))

    def _race(self, ctx: Ctx, scope: str) -> tuple[int, Any]:
        # The earliest wait in argument order that resolves wins. A wait whose keys this round does not
        # know yet comes before every later one, so the round learns them first.
        missing: list[str] = []
        waiting: list[str] = []
        for index, wait in enumerate(self.waits):
            try:
                value = wait._resolve(ctx)
            except NeedKeys as e:
                missing += [k for k in e.keys if k not in missing]
                continue
            except Suspend as e:
                waiting += [k for k in e.keys if k not in waiting]
                continue
            except Exception:
                if missing:
                    break
                raise
            if missing:
                break
            ctx._scopes_done[scope] = ScopeDone(scope=scope, output={"index": index, "value": to_json(value)})
            return index, value
        if missing:
            raise NeedKeys(missing)
        raise Suspend(waiting)
