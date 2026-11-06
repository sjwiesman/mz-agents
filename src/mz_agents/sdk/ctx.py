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
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Generic, TypeVar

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
    EffectFailed,
    EffectSuperseded,
    EffectTimeout,
    EffectUnknown,
    ModelError,
    NeedKeys,
    SdkError,
    Suspend,
    ToolError,
)
from mz_agents.sdk.timescale import ms
from mz_agents.sdk.jsonable import from_json, json_schema, normalize_world, to_identity_json, to_json

if TYPE_CHECKING:
    from mz_agents.sdk.declarations import Action, Step, Tool, View, Workflow

K = TypeVar("K")
T = TypeVar("T")

_ABSENT = object()
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def ms_of(t: datetime) -> int:
    """Unix milliseconds of an aware datetime. A naive one would be read in the
    host's timezone, so the same request would get different deadlines on
    different hosts."""
    if t.tzinfo is None or t.utcoffset() is None:
        raise SdkError(f"sleep_until needs a timezone-aware datetime, not {t!r} (for example, tzinfo=UTC)")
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
    messages = [{"role": "user", "content": prompt}] if isinstance(prompt, str) else to_identity_json(prompt)
    return ModelCallRequest(
        kind="model",
        model=model,
        model_version=model_version,
        messages=messages,
        output_schema=json_schema(output) or None,
        params=to_identity_json(params or {}),
        salt=salt,
    )


class Row:
    """A typed projection of one row: exactly the fields that were read."""

    __slots__ = ("_fields",)

    def __init__(self, fields: dict[str, Any]) -> None:
        object.__setattr__(self, "_fields", fields)

    def __getattr__(self, name: str) -> Any:
        fields = object.__getattribute__(self, "_fields")
        if name in fields:
            return fields[name]
        raise AttributeError(f"{name!r} was not read; add it to fields=")

    def __getitem__(self, name: str) -> Any:
        return self.__getattr__(name)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("rows are read-only")

    def as_dict(self) -> dict[str, Any]:
        return dict(self._fields)

    def __iter__(self) -> Iterator[str]:
        return iter(self._fields)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Row) and other._fields == self._fields

    def __repr__(self) -> str:
        return f"Row({self._fields!r})"


@dataclass(frozen=True)
class Decision:
    """A person's answer to `ctx.approval`. outcome is approved, rejected, edited or timed_out."""

    outcome: str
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
    """Something a step awaits. Resolving it registers its emission and looks its
    key up: it returns the value, or raises NeedKeys or Suspend."""

    def _resolve(self, ctx: Ctx) -> T:
        raise NotImplementedError

    def __await__(self) -> Any:
        if False:  # pragma: no cover - makes this a generator; nothing ever yields
            yield
        return self._resolve(self._ctx)  # type: ignore[attr-defined]

    def _bind(self, ctx: Ctx) -> Pending[T]:
        self._ctx = ctx
        return self


def _timed_out(val: Any) -> bool:
    """Whether a race resolved by its deadline (§6.3)."""
    return isinstance(val, dict) and bool(val.get("timed_out"))


class _Call(Pending[Any]):
    def __init__(self, request: ModelCallRequest | ToolCallRequest, output: Any, error: type[Exception]) -> None:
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
    def __init__(self, name: str, show: Any, material: Sequence[str] | None, queue: str,
                 timeout: timedelta | None) -> None:
        self.name, self.show, self.material, self.queue, self.timeout = name, show, material, queue, timeout

    def _resolve(self, ctx: Ctx) -> Decision:
        show = to_identity_json(self.show)
        material = material_of(show, self.material)
        fp = approval_fingerprint(ctx.workflow.name, ctx.key, ctx.step.name, self.name, material)
        prior = ctx._approvals.get(self.name)
        if prior is not None and prior.fingerprint != fp:
            raise SdkError(f"approval {self.name!r} asked twice in one step with different material; use distinct names")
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
        return Decision(outcome=r.get("outcome"), note=r.get("note"), approver=r.get("approver"),
                        edited=r.get("edited"))


class _Confirm(Pending[EffectHandle]):
    def __init__(self, handle: EffectHandle, timeout: timedelta | None) -> None:
        self.handle, self.timeout = handle, timeout

    def _resolve(self, ctx: Ctx) -> EffectHandle:
        key = outcome_key(self.handle.effect_id)
        if self.timeout is None:
            val = ctx._get(key)
        else:
            val = ctx._get_race(confirm_race_name(self.handle.effect_id), key, self.timeout)
            if _timed_out(val):
                raise EffectTimeout(f"effect {self.handle.effect_id} not confirmed in {self.timeout}")
        if val is _ABSENT:
            raise Suspend()
        if val == "confirmed":
            return self.handle
        cls = {"unknown": EffectUnknown, "superseded": EffectSuperseded}.get(val, EffectFailed)
        raise cls(self.handle.effect_id, val)


class _Sleep(Pending[None]):
    def __init__(self, name: str, until: datetime | None, duration: timedelta | None) -> None:
        self.name, self.until, self.duration = name, until, duration

    def _resolve(self, ctx: Ctx) -> None:
        key = after_key(ctx.workflow.name, ctx.key, ctx.step.name, self.name)
        if self.until is not None:
            fire_at = ms_of(self.until)
        else:
            fire_at = ctx._timers.get(key, ctx._read_at + ms(self.duration))
        if ctx._get(key, fire_at=fire_at) is _ABSENT:
            raise Suspend()


class _Child(Pending[Any]):
    def __init__(self, workflow: str, case_id: str, input: Any, output: Any) -> None:
        self.workflow, self.case_id, self.input, self.output = workflow, case_id, input, output

    def _resolve(self, ctx: Ctx) -> Any:
        if self.workflow not in ctx._allowed_children:
            raise SdkError(f"{ctx.workflow.name} may not start {self.workflow}; add it to Workflow(children=...)")
        inp = to_json(self.input)
        prior = ctx._children.get((self.workflow, self.case_id))
        if prior is not None and prior.input != inp:
            raise SdkError(f"child {self.workflow}/{self.case_id} started twice with different input")
        ctx._children[(self.workflow, self.case_id)] = Child(workflow=self.workflow, case_id=self.case_id, input=inp)
        val = ctx._get(child_result_key(self.workflow, self.case_id))
        if val is _ABSENT:
            raise Suspend()
        return from_json(self.output, val)


class _All(Pending[tuple]):
    def __init__(self, items: Sequence[Pending | None]) -> None:
        self.items = items

    def _resolve(self, ctx: Ctx) -> tuple:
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


class Ctx(Generic[K]):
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

    def _row(self, relation: str, row_id: str | None, columns: Sequence[str], fields: Sequence[str] | None) -> Row | None:
        fields = tuple(columns) if fields is None else tuple(fields)
        undeclared = [f for f in fields if f not in columns]
        if undeclared:
            raise SdkError(f"{relation}: {undeclared} are not declared columns {list(columns)}")
        vals = self._probe([row_key(relation, row_id, f) for f in fields])
        if all(v is _ABSENT for v in vals):
            return None
        return Row({f: (None if v is _ABSENT else normalize_world(v)) for f, v in zip(fields, vals)})

    # -- reads ------------------------------------------------------------------

    def read(self, view: View, key: Any = None, *, fields: Sequence[str] | None = None) -> Row | None:
        """Reads one row at ctx.now and records a premise over `fields` (default: all
        declared columns). Returns None if there is no such row.

        A read is allowed by relation and column, not by View object: a check or
        handler reads through views merged from several workflows (merge_views),
        so the caller's View may name fewer columns than the declaration."""
        declared = self.workflow.view_of(view.relation)
        if declared is None:
            raise SdkError(f"{view.relation} is not a view of {self.workflow.name}")
        if view.key != declared.key:
            raise SdkError(f"{view.relation} is keyed by {declared.key!r} in {self.workflow.name}, not {view.key!r}")
        if view.key is None:
            if key is not None:
                raise SdkError(f"{view.relation} is a single-row view; read it without a key")
            row_id = None
        else:
            if key is None:
                raise SdkError(f"{view.relation} is keyed by {view.key}; pass a key")
            row_id = row_id_text(key)
        return self._row(view.relation, row_id, declared.columns, view.columns if fields is None else fields)

    def case(self, *, fields: Sequence[str] | None = None) -> Row | None:
        """The case row, read like any view."""
        src = self.workflow.case_source
        if src is None:
            raise SdkError(f"{self.workflow.name} has no case relation; its input is ctx's step input")
        return self._row(src.relation, self.key, self.workflow.case_columns(), fields)

    def events(self, name: str) -> list[Any]:
        """Every event of this name sent to the case, oldest first."""
        val = self._get(events_key(self.workflow.name, self.key, name))
        return [] if val is _ABSENT else list(val)

    def _no_check(self, what: str) -> None:
        if self.workflow.check is not None:
            raise SdkError(f"a check may only read; it cannot {what}")

    # -- calls --------------------------------------------------------------------

    def model(self, prompt: str | list[Any], *, output: Any = None, model: str = "default",
              params: dict[str, Any] | None = None, salt: str | None = None) -> Pending[Any]:
        """A model call, memoized by its full content. `output` is the type the answer
        is parsed into; `salt` marks deliberate repeats as distinct calls."""
        self._no_check("call a model")
        version = self._models.get(model)
        if version is None:
            raise SdkError(f"model alias {model!r} is not configured on the runtime (have {sorted(self._models)})")
        req = model_request(prompt, output=output, model=model, model_version=version, params=params, salt=salt)
        return _Call(req, output, ModelError)._bind(self)

    def tool(self, tool: Tool, *args: Any, fresh_for: timedelta | None = None) -> Pending[Any]:
        """A tool call, memoized by (tool, version, args). With fresh_for, the answer
        is fetched again once it expires; a different answer re-runs the step."""
        self._no_check("call a tool")
        req = ToolCallRequest(kind="tool", tool=tool.name, version=tool.version, args=[to_identity_json(a) for a in args],
                              fresh_for_ms=None if fresh_for is None else ms(fresh_for))
        return _Call(req, tool.result_type, ToolError)._bind(self)

    def approval(self, name: str, *, show: Any, material: Sequence[str] | None = None, queue: str = "default",
                 timeout: timedelta | None = None) -> Pending[Decision]:
        """Asks a person. The answer binds to the `material` fields of `show` (default:
        all of it). With a timeout, the outcome is timed_out if the deadline wins."""
        self._no_check("ask for approval")
        return _Approval(name, show, material, queue, timeout)._bind(self)

    def child(self, workflow: Workflow | str, key: Any, input: Any = None, *, output: Any = None) -> Pending[Any]:
        """Starts (or joins) a case of another workflow and waits for its result."""
        self._no_check("start a child")
        name = workflow if isinstance(workflow, str) else workflow.name
        return _Child(name, row_id_text(key), input, output)._bind(self)

    def all(self, *items: Pending | None) -> Pending[tuple]:
        """Awaits several things in one round. None entries pass through as None."""
        return _All(items)._bind(self)

    # -- time ----------------------------------------------------------------------

    def sleep(self, duration: timedelta, *, name: str) -> Pending[None]:
        """Waits `duration` from the first time this step reached this sleep."""
        self._no_check("sleep")
        return _Sleep(name, None, duration)._bind(self)

    def sleep_until(self, when: datetime, *, name: str) -> Pending[None]:
        """Waits until `when`, an absolute time (usually taken from data)."""
        self._no_check("sleep")
        return _Sleep(name, when, None)._bind(self)

    # -- effects ---------------------------------------------------------------------

    def act(self, action: Action, args: Any, *, supersedes: Any = None) -> EffectHandle:
        """Declares an effect and returns at once. The gate admits it later.

        `supersedes=` (a FailedEffect or EffectHandle) deliberately re-issues a
        failed effect: the new one gets the next issue, so a fresh idempotency key
        the target will not dedupe away, and the failed one gives up its key."""
        self._no_check("declare an effect")
        tp = action.args_type
        args_obj = args if inspect.isclass(tp) and isinstance(args, tp) else action.decode_args(to_identity_json(args))
        args_json = to_identity_json(args_obj)
        if not isinstance(args_json, dict):
            raise SdkError(f"{action.name}: args must serialize to an object")
        missing = [f for f in action.key if f not in args_json]
        if missing:
            raise SdkError(f"{action.name}: args lack key fields {missing}")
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
                raise SdkError(f"{action.name}: budget value has no JSON form (NaN or Infinity): {value}")
        self._effects.setdefault(eid, Effect(effect_id=eid, action=action.name, key=key, args=args_json, issue=issue,
                                             supersedes=None if supersedes is None else supersedes.effect_id,
                                             value=value))
        return EffectHandle(effect_id=eid, action=action.name, issue=issue)

    def confirmed(self, effect: EffectHandle, *, timeout: timedelta | None = None) -> Pending[EffectHandle]:
        """Waits until the effect is confirmed. Raises EffectFailed (or a subclass) on
        another final state, and EffectTimeout if the timeout wins."""
        return _Confirm(effect, timeout)._bind(self)

    # -- the case ----------------------------------------------------------------------

    def finish(self) -> None:
        """Ends the case once this step returns: no more re-runs, timers or refreshes."""
        self._no_check("finish a case")
        self._finished = True

    def log(self, msg: str, *, level: str = "info", **fields: Any) -> None:
        """Logged once per recorded emission, not once per round."""
        self._logs.append(LogEntry(level=level, msg=msg, fields=to_json(fields)))
