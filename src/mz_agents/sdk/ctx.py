"""The `ctx` API: everything a step can do, each a lookup in its snapshot.

A step runs from the top every round. Each read and each await looks its key up
in the snapshot the runtime shipped (protocol §5):

- present: the value is returned at once;
- absent:  the step waits (`Suspend`, status pending);
- unknown: the round ends so the runtime can fetch the key (`NeedKeys`, status needs).

Everything the step reads or declares is recorded as its emission.
"""

from __future__ import annotations

import inspect
import math
import os
import sys
from collections.abc import Generator, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, overload

from mz_agents.protocol.identity import (
    approval_fingerprint,
    call_fingerprint,
    effect_id,
    effect_key,
    material_of,
)
from mz_agents.protocol.keys import (
    after_key,
    child_result_key,
    confirm_race_name,
    events_key,
    outcome_key,
    race_key,
    result_key,
    row_id_text,
    row_key,
)
from mz_agents.protocol.models import (
    Approval,
    Call,
    Child,
    Effect,
    InvokeRequest,
    LogEntry,
    ModelCallRequest,
    Read,
    ToolCallRequest,
    Write,
)
from mz_agents.sdk.errors import (
    EffectFailedError,
    EffectSupersededError,
    EffectTimeoutError,
    EffectUnknownError,
    ModelError,
    NeedKeys,
    Suspend,
    ToolError,
    UsageError,
)
from mz_agents.sdk.jsonable import fields_of, from_json, json_schema, normalize_world, to_identity_json, to_json
from mz_agents.sdk.timescale import ms

if TYPE_CHECKING:
    from mz_agents.sdk.declarations import Action, FailedEffect, Step, Tool, View, Workflow

A = TypeVar("A")
T = TypeVar("T")
T1 = TypeVar("T1")
T2 = TypeVar("T2")
T3 = TypeVar("T3")
T4 = TypeVar("T4")

ApprovalOutcome = Literal["approved", "rejected", "edited", "timed_out"]
LogLevel = Literal["debug", "info", "warning", "error"]

_ABSENT = object()
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def ms_of(t: datetime) -> int:
    """Unix milliseconds of an aware datetime. A naive one would be read in the
    host's timezone, so the same request would get different deadlines on
    different hosts."""
    if t.tzinfo is None or t.utcoffset() is None:
        raise UsageError(f"sleep_until needs a timezone-aware datetime, not {t!r} (for example, tzinfo=UTC)")
    return (t - _EPOCH) // timedelta(milliseconds=1)


def model_request(
    prompt: str | list[Any],
    *,
    output: Any = None,
    model: str = "default",
    model_version: str,
    params: dict[str, Any] | None = None,
    salt: str | None = None,
) -> ModelCallRequest:
    """The request `ctx.model` records. A string prompt is one user message."""
    messages: list[Any] = [{"role": "user", "content": prompt}] if isinstance(prompt, str) else to_identity_json(prompt)
    return ModelCallRequest(
        kind="model",
        model=model,
        model_version=model_version,
        messages=messages,
        output_schema=json_schema(output) or None,
        params=to_identity_json(params or {}),
        salt=salt,
    )


class Row(Mapping[str, Any]):
    """A read-only projection of one row: exactly the fields that were read, by
    attribute (`row.total_cents`) or by key (`row["total_cents"]`)."""

    __slots__ = ("_fields",)

    def __init__(self, fields: dict[str, Any]) -> None:
        object.__setattr__(self, "_fields", fields)

    def __getitem__(self, name: str) -> Any:
        try:
            return self._fields[name]
        except KeyError:
            raise KeyError(f"{name!r} was not read; add it to fields=") from None

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as e:
            raise AttributeError(*e.args) from None

    def __iter__(self) -> Iterator[str]:
        return iter(self._fields)

    def __len__(self) -> int:
        return len(self._fields)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("rows are read-only")

    def __repr__(self) -> str:
        return f"Row({self._fields!r})"


@dataclass(frozen=True)
class Decision:
    """A person's answer to `ctx.approval`."""

    outcome: ApprovalOutcome
    note: str | None = None
    approver: str | None = None
    edited: Any = None


@dataclass(frozen=True)
class EffectHandle:
    effect_id: str
    action: str
    issue: int = 0


# --- Awaitables ----------------------------------------------------------------


class Pending(Generic[T]):
    """Something a step awaits. Awaiting it registers its emission and looks its
    key up: it returns the value, or ends the round.

    A step must await every Pending it creates (directly or through ctx.all):
    one that is never awaited would silently do nothing, so the run fails."""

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
        yield  # pragma: no cover - makes this a generator; nothing ever yields


def _timed_out(val: Any) -> bool:
    """Whether a race resolved by its deadline (§6.3)."""
    return isinstance(val, dict) and bool(val.get("timed_out"))


class _Call(Pending[Any]):
    def __init__(self, ctx: Ctx, what: str, request: ModelCallRequest | ToolCallRequest, output: Any,
                 error: type[Exception]) -> None:
        super().__init__(ctx, what)
        self.request = request
        self.output = output
        self.error = error

    def _resolve(self, ctx: Ctx) -> Any:
        fp = call_fingerprint(ctx.workflow.name, ctx.key, self.request)
        val = ctx._get(result_key(fp))
        if val is _ABSENT:
            # Only an unanswered call is emitted: an answered one is already in the ledger.
            ctx._calls.setdefault(fp, Call(fingerprint=fp, kind=self.request.kind, request=self.request))
            raise Suspend()
        if val.get("error") is not None:
            raise self.error(val["error"])
        return from_json(self.output, val.get("result"))


class _Approval(Pending[Decision]):
    def __init__(self, ctx: Ctx, name: str, show: Any, material: Sequence[str] | None, queue: str,
                 timeout: timedelta | None) -> None:
        super().__init__(ctx, "ctx.approval")
        self.name, self.show, self.material, self.queue, self.timeout = name, show, material, queue, timeout

    def _resolve(self, ctx: Ctx) -> Decision:
        show = to_identity_json(self.show)
        material = material_of(show, self.material)
        fp = approval_fingerprint(ctx.workflow.name, ctx.key, ctx.step.name, self.name, material)
        prior = ctx._approvals.get(self.name)
        if prior is not None and prior.fingerprint != fp:
            raise UsageError(f"approval {self.name!r} asked twice in one step with different material; "
                             f"use distinct names")
        ctx._approvals[self.name] = Approval(fingerprint=fp, name=self.name, queue=self.queue, show=show,
                                             material=material)
        if self.timeout is None:
            val = ctx._get(result_key(fp))
        else:
            val = ctx._get_race(self.name, result_key(fp), self.timeout)
            if _timed_out(val):
                return Decision(outcome="timed_out")
        if val is _ABSENT:
            raise Suspend()
        r = val.get("result") or {}
        outcome: Any = r.get("outcome")  # One of ApprovalOutcome, written by the runtime.
        return Decision(outcome=outcome, note=r.get("note"), approver=r.get("approver"), edited=r.get("edited"))


class _Confirm(Pending[EffectHandle]):
    def __init__(self, ctx: Ctx, handle: EffectHandle, timeout: timedelta | None) -> None:
        super().__init__(ctx, "ctx.confirmed")
        self.handle, self.timeout = handle, timeout

    def _resolve(self, ctx: Ctx) -> EffectHandle:
        eid = self.handle.effect_id
        key = outcome_key(eid)
        if self.timeout is None:
            val = ctx._get(key)
        else:
            val = ctx._get_race(confirm_race_name(eid), key, self.timeout)
            if _timed_out(val):
                raise EffectTimeoutError(eid, "timed_out", f"effect {eid} not confirmed in {self.timeout}")
        if val is _ABSENT:
            raise Suspend()
        if val == "confirmed":
            return self.handle
        cls = {"unknown": EffectUnknownError, "superseded": EffectSupersededError}.get(val, EffectFailedError)
        raise cls(eid, val)


class _Sleep(Pending[None]):
    def __init__(self, ctx: Ctx, name: str, until: datetime | None, duration: timedelta | None) -> None:
        super().__init__(ctx, "ctx.sleep")
        self.name, self.until, self.duration = name, until, duration

    def _resolve(self, ctx: Ctx) -> None:
        key = after_key(ctx.workflow.name, ctx.key, ctx.step.name, self.name)
        if self.until is not None:
            fire_at = ms_of(self.until)
        else:
            assert self.duration is not None
            fire_at = ctx._timers.get(key, ctx._read_at + ms(self.duration))
        if ctx._get(key, fire_at=fire_at) is _ABSENT:
            raise Suspend()


class _Child(Pending[Any]):
    def __init__(self, ctx: Ctx, workflow: str, case_id: str, input: Any, output: Any) -> None:
        super().__init__(ctx, "ctx.child")
        self.workflow, self.case_id, self.input, self.output = workflow, case_id, input, output

    def _resolve(self, ctx: Ctx) -> Any:
        if self.workflow not in ctx._allowed_children:
            raise UsageError(f"{ctx.workflow.name} may not start {self.workflow}; add it to Workflow(children=...)")
        inp = to_json(self.input)
        prior = ctx._children.get((self.workflow, self.case_id))
        if prior is not None and prior.input != inp:
            raise UsageError(f"child {self.workflow}/{self.case_id} started twice with different input")
        ctx._children[(self.workflow, self.case_id)] = Child(workflow=self.workflow, case_id=self.case_id, input=inp)
        val = ctx._get(child_result_key(self.workflow, self.case_id))
        if val is _ABSENT:
            raise Suspend()
        return from_json(self.output, val)


class _All(Pending[tuple[Any, ...]]):
    def __init__(self, ctx: Ctx, items: Sequence[Pending[Any] | None]) -> None:
        super().__init__(ctx, "ctx.all")
        self.items = items
        for item in items:
            if item is not None:
                item._awaited = True  # Awaited through this.

    def _resolve(self, ctx: Ctx) -> tuple[Any, ...]:
        values: list[Any] = []
        missing: list[str] = []
        waiting = False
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
            except Suspend:
                waiting = True
                values.append(None)
            except Exception as e:  # noqa: BLE001 - re-raised once every item has been looked up
                errors.append(e)
                values.append(None)
        if missing:
            raise NeedKeys(missing)
        if waiting:
            raise Suspend()
        if errors:
            raise errors[0]
        return tuple(values)


# --- The context ---------------------------------------------------------------------


class Ctx:
    """What a step can do. Every method is a lookup in the invocation's snapshot."""

    def __init__(self, workflow: Workflow, step: Step, request: InvokeRequest, allowed_children: Sequence[str]) -> None:
        self.workflow = workflow
        self.step = step
        self.key: str = request.case_id
        self.reason: str = request.reason
        self.now: datetime = datetime.fromtimestamp(request.read_at / 1000, tz=UTC)
        self._read_at = request.read_at
        self._values = request.snapshot.values
        self._absent = set(request.snapshot.absent)
        self._timers = request.timers
        self._models = request.models
        self._allowed_children = set(allowed_children)
        self._reads: dict[str, Read] = {}
        self._calls: dict[str, Call] = {}
        self._approvals: dict[str, Approval] = {}
        self._effects: dict[str, Effect] = {}
        self._writes: dict[tuple[str, str], Write] = {}
        self._children: dict[tuple[str, str], Child] = {}
        self._logs: list[LogEntry] = []
        self._pending: list[Pending[Any]] = []
        self._finished = False

    # -- snapshot -------------------------------------------------------------

    def _probe(self, keys: Sequence[str]) -> list[Any]:
        """Values of `keys` (or _ABSENT), recording each read. Raises NeedKeys
        naming every key the snapshot does not know."""
        unknown = [k for k in keys if k not in self._values and k not in self._absent]
        if unknown:
            raise NeedKeys(unknown)
        for k in keys:
            self._reads.setdefault(k, Read(key=k))
        return [self._values[k] if k in self._values else _ABSENT for k in keys]

    def _get(self, key: str, *, fire_at: int | None = None, ref: str | None = None) -> Any:
        if key not in self._values and key not in self._absent:
            raise NeedKeys([key])
        self._reads.setdefault(key, Read(key=key, fire_at=fire_at, ref=ref))
        return self._values.get(key, _ABSENT)

    def _get_race(self, name: str, ref: str, timeout: timedelta) -> Any:
        key = race_key(self.workflow.name, self.key, self.step.name, name)
        fire_at = self._timers.get(key, self._read_at + ms(timeout))
        return self._get(key, fire_at=fire_at, ref=ref)

    def _row(self, relation: str, row_id: str | None, columns: Sequence[str], fields: Sequence[str] | None,
             into: Any) -> Any:
        if into is not None:
            if fields is not None:
                raise UsageError("pass fields= or into=, not both")
            fields = fields_of(into)
            if fields is None:
                raise UsageError(f"into={into!r} must be a pydantic model or dataclass type")
        fields = tuple(columns) if fields is None else tuple(fields)
        undeclared = [f for f in fields if f not in columns]
        if undeclared:
            raise UsageError(f"{relation}: {undeclared} are not declared columns {list(columns)}")
        vals = self._probe([row_key(relation, row_id, f) for f in fields])
        if all(v is _ABSENT for v in vals):
            return None
        row = {f: (None if v is _ABSENT else normalize_world(v)) for f, v in zip(fields, vals)}
        return Row(row) if into is None else from_json(into, row)

    def _unawaited(self) -> list[Pending[Any]]:
        return [p for p in self._pending if not p._awaited]

    # -- reads ------------------------------------------------------------------

    @overload
    def read(self, view: View, key: Any = None, *, fields: Sequence[str] | None = None) -> Row | None: ...
    @overload
    def read(self, view: View, key: Any = None, *, into: type[T]) -> T | None: ...

    def read(self, view: View, key: Any = None, *, fields: Sequence[str] | None = None, into: Any = None) -> Any:
        """Reads one row at ctx.now and records a premise over the fields read.
        Returns None if there is no such row.

        By default the row is a Row of `fields` (default: the view's columns).
        With `into=Model` it is validated into `Model`, reading Model's fields.

        A read is allowed by relation and column, not by View object: a check or
        handler reads through views merged from several workflows (merge_views),
        so the caller's View may name fewer columns than the declaration."""
        declared = self.workflow.view_of(view.relation)
        if declared is None:
            raise UsageError(f"{view.relation} is not a view of {self.workflow.name}")
        if view.key != declared.key:
            raise UsageError(f"{view.relation} is keyed by {declared.key!r} in {self.workflow.name}, not {view.key!r}")
        if view.key is None:
            if key is not None:
                raise UsageError(f"{view.relation} is a single-row view; read it without a key")
            row_id = None
        else:
            if key is None:
                raise UsageError(f"{view.relation} is keyed by {view.key}; pass a key")
            row_id = row_id_text(key)
        if fields is None and into is None:
            fields = view.columns
        return self._row(view.relation, row_id, declared.columns, fields, into)

    @overload
    def case(self, *, fields: Sequence[str] | None = None) -> Row | None: ...
    @overload
    def case(self, *, into: type[T]) -> T | None: ...

    def case(self, *, fields: Sequence[str] | None = None, into: Any = None) -> Any:
        """The case row, read like any view."""
        src = self.workflow.case_source
        if src is None:
            raise UsageError(f"{self.workflow.name} has no case relation; its input is ctx's step input")
        return self._row(src.relation, self.key, self.workflow.case_columns(), fields, into)

    def events(self, name: str) -> list[Any]:
        """Every event of this name sent to the case, oldest first."""
        val = self._get(events_key(self.workflow.name, self.key, name))
        return [] if val is _ABSENT else list(val)

    def _no_check(self, what: str) -> None:
        if self.workflow.is_check:
            raise UsageError(f"a check may only read; it cannot {what}")

    # -- calls --------------------------------------------------------------------

    @overload
    def model(self, prompt: str | list[Any], *, output: None = None, model: str = "default",
              params: dict[str, Any] | None = None, salt: str | None = None) -> Pending[str]: ...
    @overload
    def model(self, prompt: str | list[Any], *, output: type[T], model: str = "default",
              params: dict[str, Any] | None = None, salt: str | None = None) -> Pending[T]: ...
    @overload
    def model(self, prompt: str | list[Any], *, output: Any, model: str = "default",
              params: dict[str, Any] | None = None, salt: str | None = None) -> Pending[Any]: ...

    def model(self, prompt: str | list[Any], *, output: Any = None, model: str = "default",
              params: dict[str, Any] | None = None, salt: str | None = None) -> Pending[Any]:
        """A model call, memoized by its full content. The answer is text, or
        parsed into `output`; `salt` marks deliberate repeats as distinct calls."""
        self._no_check("call a model")
        version = self._models.get(model)
        if version is None:
            raise UsageError(f"model alias {model!r} is not configured on the runtime (have {sorted(self._models)})")
        req = model_request(prompt, output=output, model=model, model_version=version, params=params, salt=salt)
        return _Call(self, "ctx.model", req, output, ModelError)

    def tool(self, tool: Tool[..., T], *args: Any, fresh_for: timedelta | None = None) -> Pending[T]:
        """A tool call, memoized by (tool, version, args). With fresh_for, the answer
        is fetched again once it expires; a different answer re-runs the step."""
        self._no_check("call a tool")
        req = ToolCallRequest(kind="tool", tool=tool.name, version=tool.version, args=[to_identity_json(a) for a in args],
                              fresh_for_ms=None if fresh_for is None else ms(fresh_for))
        return _Call(self, "ctx.tool", req, tool.result_type, ToolError)

    def approval(self, name: str, *, show: Any, material: Sequence[str] | None = None, queue: str = "default",
                 timeout: timedelta | None = None) -> Pending[Decision]:
        """Asks a person. The answer binds to the `material` fields of `show` (default:
        all of it). With a timeout, the outcome is timed_out if the deadline wins."""
        self._no_check("ask for approval")
        return _Approval(self, name, show, material, queue, timeout)

    @overload
    def child(self, workflow: Workflow | str, key: Any, input: Any = None, *, output: None = None) -> Pending[Any]: ...
    @overload
    def child(self, workflow: Workflow | str, key: Any, input: Any = None, *, output: type[T]) -> Pending[T]: ...

    def child(self, workflow: Workflow | str, key: Any, input: Any = None, *, output: Any = None) -> Pending[Any]:
        """Starts (or joins) a case of another workflow and waits for its result,
        parsed into `output`."""
        self._no_check("start a child")
        name = workflow if isinstance(workflow, str) else workflow.name
        return _Child(self, name, row_id_text(key), input, output)

    @overload
    def all(self, a: Pending[T1], /) -> Pending[tuple[T1]]: ...
    @overload
    def all(self, a: Pending[T1], b: Pending[T2], /) -> Pending[tuple[T1, T2]]: ...
    @overload
    def all(self, a: Pending[T1], b: Pending[T2], c: Pending[T3], /) -> Pending[tuple[T1, T2, T3]]: ...
    @overload
    def all(self, a: Pending[T1], b: Pending[T2], c: Pending[T3], d: Pending[T4], /
            ) -> Pending[tuple[T1, T2, T3, T4]]: ...
    @overload
    def all(self, *items: Pending[T]) -> Pending[tuple[T, ...]]: ...
    @overload
    def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]: ...

    def all(self, *items: Pending[Any] | None) -> Pending[tuple[Any, ...]]:
        """Awaits several things in one round. None entries pass through as None."""
        return _All(self, items)

    # -- time ----------------------------------------------------------------------

    def sleep(self, duration: timedelta, *, name: str) -> Pending[None]:
        """Waits `duration` from the first time this step reached this sleep."""
        self._no_check("sleep")
        return _Sleep(self, name, None, duration)

    def sleep_until(self, when: datetime, *, name: str) -> Pending[None]:
        """Waits until `when`, an absolute, timezone-aware time (usually taken from data)."""
        self._no_check("sleep")
        return _Sleep(self, name, when, None)

    # -- effects ---------------------------------------------------------------------

    def act(self, action: Action[A], args: A | Mapping[str, Any], *,
            supersedes: FailedEffect[Any] | EffectHandle | None = None) -> EffectHandle:
        """Declares an effect and returns at once. The gate admits it later.
        `args` is the action's args type, or a mapping validated into it.

        `supersedes=` (a FailedEffect or EffectHandle) deliberately re-issues a
        failed effect: the new one gets the next issue, so a fresh idempotency key
        the target will not dedupe away, and the failed one gives up its key."""
        self._no_check("declare an effect")
        tp = action.args_type
        args_obj = args if inspect.isclass(tp) and isinstance(args, tp) else action.decode_args(to_identity_json(args))
        args_json = to_identity_json(args_obj)
        if not isinstance(args_json, dict):
            raise UsageError(f"{action.name}: args must serialize to an object")
        missing = [f for f in action.key if f not in args_json]
        if missing:
            raise UsageError(f"{action.name}: args lack key fields {missing}")
        key = effect_key(action.key, args_json)
        issue = 0 if supersedes is None else supersedes.issue + 1
        eid = effect_id(action.name, key, args_json, issue)
        for w in action.writes:
            wkey = row_key(w.view.relation, row_id_text(args_json[w.key_arg]), w.field)
            current = self._get(wkey)
            predicted = to_json(w.value(None if current is _ABSENT else current, args_obj))
            self._writes[(eid, wkey)] = Write(effect_id=eid, key=wkey, val=predicted)
        value = None
        if action.budget is not None and action.budget.value is not None:
            value = float(action.budget.value(args_obj))
            if not math.isfinite(value):
                raise UsageError(f"{action.name}: budget value has no JSON form (NaN or Infinity): {value}")
        self._effects.setdefault(eid, Effect(effect_id=eid, action=action.name, key=key, args=args_json, issue=issue,
                                             supersedes=None if supersedes is None else supersedes.effect_id,
                                             value=value))
        return EffectHandle(effect_id=eid, action=action.name, issue=issue)

    def confirmed(self, effect: EffectHandle, *, timeout: timedelta | None = None) -> Pending[EffectHandle]:
        """Waits until the effect is confirmed. Raises an EffectError subclass if it
        ends in another state, and EffectTimeoutError if the timeout wins."""
        return _Confirm(self, effect, timeout)

    # -- the case ----------------------------------------------------------------------

    def finish(self) -> None:
        """Ends the case once this step returns: no more re-runs, timers or refreshes."""
        self._no_check("finish a case")
        self._finished = True

    def log(self, msg: str, *, level: LogLevel = "info", **fields: Any) -> None:
        """Logged once per recorded emission, not once per round."""
        self._logs.append(LogEntry(level=level, msg=msg, fields=to_json(fields)))
