"""Maps protocol v2's protobuf messages to and from the models the SDK and the runtime hold.

A JSON value travels as its text in a `bytes` field. The runtime writes the text it read from the engine
and never parses it. The worker parses a snapshot value when a body first reads it.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any, NamedTuple

from mz_workflows.protocol import wire
from mz_workflows.protocol.models import (
    ActFailure,
    ActRequest,
    Held,
    InvokeRequest,
    InvokeResponse,
    ObserveFailure,
    ObserveRequest,
    Ok,
    Replaced,
    Snapshot,
)
from mz_workflows.protocol.v2 import runtime_pb2 as pb

_DECODER = json.JSONDecoder(parse_float=Decimal)

STATUS = {pb.RoundResult.PENDING: "pending", pb.RoundResult.DONE: "done", pb.RoundResult.FAILED: "failed"}
_STATUS_OF = {v: k for k, v in STATUS.items()}
_LEVEL = {pb.LogEntry.INFO: "info", pb.LogEntry.DEBUG: "debug", pb.LogEntry.WARNING: "warning"}
_LEVEL[pb.LogEntry.ERROR] = "error"
_LEVEL_OF = {v: k for k, v in _LEVEL.items()}
_CLASS = {pb.BodyFailure.RETRYABLE: "retryable", pb.BodyFailure.PERMANENT: "permanent"}
_CLASS[pb.BodyFailure.UNKNOWN] = "unknown"
_CLASS_OF = {v: k for k, v in _CLASS.items()}


class BadValue(ValueError):
    """Value bytes that are not JSON."""


def loads(data: bytes) -> Any:
    """Parses the JSON text of a value field, reading every number with a fraction or exponent as a
    Decimal. Raises BadValue when it is not JSON."""
    try:
        return _DECODER.decode(data.decode("utf-8"))
    except ValueError as e:
        raise BadValue(str(e)) from e


def dumps(value: Any) -> bytes:
    """The JSON text of a value field."""
    return wire.dumps(value).encode("utf-8")


class LazyValues(Mapping[str, Any]):
    """A snapshot's present values by key, each parsed when first read."""

    __slots__ = ("_parsed", "_raw")

    def __init__(self, raw: dict[str, bytes]) -> None:
        self._raw = raw
        self._parsed: dict[str, Any] = {}

    def add(self, raw: Mapping[str, bytes]) -> None:
        """Adds the JSON text of more keys."""
        self._raw.update(raw)

    def fresh(self) -> LazyValues:
        """The same values with nothing parsed yet, so no reader sees an object another reader changed."""
        return LazyValues(self._raw)

    def __getitem__(self, key: str) -> Any:
        try:
            return self._parsed[key]
        except KeyError:
            value = self._parsed[key] = loads(self._raw[key])
            return value

    def get(self, key: object, default: Any = None) -> Any:
        return self[key] if isinstance(key, str) and key in self._raw else default

    def __contains__(self, key: object) -> bool:
        return key in self._raw

    def __iter__(self) -> Iterator[str]:
        return iter(self._raw)

    def __len__(self) -> int:
        return len(self._raw)


class HeldPeek(NamedTuple):
    """A peek sent as held: its key and scope, and the JSON text the earlier run saw, None when absent."""

    key: str
    scope: str | None
    text: str | None


@dataclass(frozen=True)
class SentInvoke:
    """One Invoke as the runtime sent it: what verification and recording read of the request. `values`
    maps each present key sent to its JSON text. `with_values` adds what the invocation fetched."""

    invocation_id: str
    code_version: str
    workflow: str
    case_id: str
    reason: str
    read_at: int
    values: Mapping[str, str]
    absent: frozenset[str]
    timers: Mapping[str, int]
    held: tuple[HeldPeek, ...] = ()
    folds: Mapping[str, str] = field(default_factory=dict)  # Fold -> its records' History reference, as JSON.

    def knows(self, key: str) -> bool:
        return key in self.values or key in self.absent

    @property
    def snapshot(self) -> SentInvoke:
        """The snapshot sent, as `verify_invoke` reads a request's."""
        return self

    def with_values(self, values: Mapping[str, str], absent: Iterable[str]) -> SentInvoke:
        """This Invoke with the keys of one or more `Values` messages sent after it."""
        return replace(self, values={**self.values, **values}, absent=self.absent | frozenset(absent))

    def message(self, deadline_ms: int = 0) -> pb.Invoke:
        m = pb.Invoke(
            invocation_id=self.invocation_id,
            code_version=self.code_version,
            workflow=self.workflow,
            case_id=self.case_id,
            reason=self.reason,
            read_at=self.read_at,
            absent=sorted(self.absent),
            deadline_ms=deadline_ms,
        )
        m.values.extend([pb.Entry(key=k, value=v.encode("utf-8")) for k, v in self.values.items()])
        for k, at in self.timers.items():
            m.timers[k] = at
        for h in self.held:
            held = m.held.add(key=h.key)
            if h.scope is not None:
                held.scope = h.scope
            if h.text is not None:
                held.value = h.text.encode("utf-8")
        m.folds.extend([pb.Entry(key=k, value=v.encode("utf-8")) for k, v in self.folds.items()])
        return m


def sent_invoke(request: InvokeRequest) -> SentInvoke:
    """The Invoke that carries `request`, for callers that hold a request as a model."""
    return SentInvoke(
        invocation_id=request.invocation_id,
        code_version=request.code_version,
        workflow=request.workflow,
        case_id=request.case_id,
        reason=request.reason,
        read_at=request.read_at,
        values={k: wire.dumps(v) for k, v in request.snapshot.values.items()},
        absent=frozenset(request.snapshot.absent),
        timers=dict(request.timers),
        held=tuple(HeldPeek(h.key, h.scope, None if h.absent else wire.dumps(h.value)) for h in request.held),
        folds={k: wire.dumps(v) for k, v in request.folds.items()},
    )


def invoke_request(m: pb.Invoke) -> InvokeRequest:
    """The request a body runs on. Its snapshot values are parsed as the body reads them. The message is
    taken as the runtime built it: nothing is validated."""
    return InvokeRequest.model_construct(
        invocation_id=m.invocation_id,
        code_version=m.code_version,
        workflow=m.workflow,
        case_id=m.case_id,
        reason=m.reason,
        read_at=m.read_at,
        snapshot=Snapshot.model_construct(values=LazyValues({e.key: e.value for e in m.values}), absent=list(m.absent)),
        timers=dict(m.timers),
        held=[
            Held.model_construct(
                key=h.key,
                scope=h.scope if h.HasField("scope") else None,
                value=loads(h.value) if h.HasField("value") else None,
                absent=not h.HasField("value"),
            )
            for h in m.held
        ],
        folds={e.key: loads(e.value) for e in m.folds},
    )


def round_result(res: InvokeResponse) -> pb.RoundResult:
    m = pb.RoundResult(status=_STATUS_OF[res.status], finished=res.finished)
    for r in res.reads:
        read = m.reads.add(key=r.key, peek=not r.premise)
        if r.fire_at is not None:
            read.fire_at = r.fire_at
        if r.ref is not None:
            read.ref = r.ref
        if r.scope is not None:
            read.scope = r.scope
    for c in res.calls:
        call = m.calls.add(
            fingerprint=c.fingerprint,
            observable=c.request.observable,
            version=c.request.version,
            args=dumps(c.request.args),
        )
        if c.request.expire_after_ms is not None:
            call.expire_after_ms = c.request.expire_after_ms
        if c.scope is not None:
            call.scope = c.scope
    for a in res.approvals:
        approval = m.approvals.add(
            fingerprint=a.fingerprint, name=a.name, queue=a.queue, show=dumps(a.show), material=dumps(a.material)
        )
        if a.scope is not None:
            approval.scope = a.scope
    for e in res.effects:
        effect = m.effects.add(
            effect_id=e.effect_id,
            action=e.action,
            key=e.key,
            args=dumps(e.args),
            issue=e.issue,
            mode=pb.Effect.COMMIT if e.mode == "commit" else pb.Effect.MAINTAIN,
        )
        for s in e.spend:
            spend = effect.spend.add(budget=s.budget, part=s.part)
            if s.value is not None:
                spend.value = s.value
        if e.compensates is not None:
            effect.compensates = e.compensates
        if e.reissue_of is not None:
            effect.reissue_of = e.reissue_of
        if e.scope is not None:
            effect.scope = e.scope
        if e.obligation is not None:
            effect.obligation = e.obligation
        if e.asked is not None:
            effect.asked = dumps(e.asked)
        if e.commit_after_ms is not None:
            effect.commit_after_ms = e.commit_after_ms
        if e.commit_at_ms is not None:
            effect.commit_at_ms = e.commit_at_ms
    for c in res.children:
        child = m.children.add(workflow=c.workflow, case_id=c.case_id)
        if c.input is not None:
            child.input = dumps(c.input)
        if c.retain_ms is not None:
            child.retain_ms = c.retain_ms
        if c.scope is not None:
            child.scope = c.scope
    if res.output is not None:
        m.output = dumps(res.output)
    if res.error is not None:
        m.failure.type = res.error.type
        m.failure.message = res.error.message
        if res.error.traceback is not None:
            m.failure.traceback = res.error.traceback
    for entry in res.logs:
        m.logs.add(level=_LEVEL_OF[entry.level], msg=entry.msg, fields=dumps(entry.fields))
    if res.suspended_on:
        m.suspended_on.extend(res.suspended_on)
    for d in res.scopes_done:
        done = m.scopes_done.add(scope=d.scope)
        if d.output is not None:
            done.output = dumps(d.output)
        if d.input is not None:
            done.input = dumps(d.input)
    if res.sleeps_until is not None:
        m.sleeps_until = res.sleeps_until
    for oid, obj in res.objects.items():
        m.objects.add(key=oid, value=dumps(obj))
    for fold, ref in res.folds.items():
        m.folds.add(key=fold, value=dumps(ref))
    return m


def _opt(m: Any, field: str) -> Any:
    return getattr(m, field) if m.HasField(field) else None


def _opt_json(m: Any, field: str) -> Any:
    return loads(getattr(m, field)) if m.HasField(field) else None


def _error_info(e: pb.ErrorInfo) -> dict[str, Any]:
    return {"type": e.type, "message": e.message, "traceback": _opt(e, "traceback")}


def invoke_response(m: pb.RoundResult) -> InvokeResponse:
    """The response of a RoundResult that carries no item error, validated. Raises ValueError (BadValue, or
    pydantic's ValidationError) when it breaks a structural rule."""
    if m.status not in STATUS:
        raise ValueError("a result with no status")
    return InvokeResponse.model_validate(
        {
            "status": STATUS[m.status],
            "reads": [
                {
                    "key": r.key,
                    "fire_at": _opt(r, "fire_at"),
                    "ref": _opt(r, "ref"),
                    "scope": _opt(r, "scope"),
                    "premise": not r.peek,
                }
                for r in m.reads
            ],
            "calls": [
                {
                    "fingerprint": c.fingerprint,
                    "kind": "observe",
                    "request": {
                        "kind": "observe",
                        "observable": c.observable,
                        "version": c.version,
                        "args": loads(c.args),
                        "expire_after_ms": _opt(c, "expire_after_ms"),
                    },
                    "scope": _opt(c, "scope"),
                }
                for c in m.calls
            ],
            "approvals": [
                {
                    "fingerprint": a.fingerprint,
                    "name": a.name,
                    "queue": a.queue,
                    "show": loads(a.show),
                    "material": loads(a.material),
                    "scope": _opt(a, "scope"),
                }
                for a in m.approvals
            ],
            "effects": [
                {
                    "effect_id": e.effect_id,
                    "action": e.action,
                    "key": e.key,
                    "args": loads(e.args),
                    "issue": e.issue,
                    "spend": [{"budget": s.budget, "part": s.part, "value": _opt(s, "value")} for s in e.spend],
                    "compensates": _opt(e, "compensates"),
                    "reissue_of": _opt(e, "reissue_of"),
                    "scope": _opt(e, "scope"),
                    "mode": "commit" if e.mode == pb.Effect.COMMIT else "maintain",
                    "obligation": _opt(e, "obligation"),
                    "asked": _opt_json(e, "asked"),
                    "commit_after_ms": _opt(e, "commit_after_ms"),
                    "commit_at_ms": _opt(e, "commit_at_ms"),
                }
                for e in m.effects
            ],
            "children": [
                {
                    "workflow": c.workflow,
                    "case_id": c.case_id,
                    "input": _opt_json(c, "input"),
                    "retain_ms": _opt(c, "retain_ms"),
                    "scope": _opt(c, "scope"),
                }
                for c in m.children
            ],
            "output": _opt_json(m, "output"),
            "finished": m.finished,
            "error": _error_info(m.failure) if m.HasField("failure") else None,
            "logs": [{"level": _LEVEL[e.level], "msg": e.msg, "fields": loads(e.fields)} for e in m.logs],
            "suspended_on": list(m.suspended_on),
            "scopes_done": [
                {"scope": d.scope, "output": _opt_json(d, "output"), "input": _opt_json(d, "input")}
                for d in m.scopes_done
            ],
            "sleeps_until": _opt(m, "sleeps_until"),
            "objects": {e.key: loads(e.value) for e in m.objects},
            "folds": {e.key: loads(e.value) for e in m.folds},
        }
    )


def observe_message(req: ObserveRequest, *, code_version: str, deadline_ms: int = 0) -> pb.Observe:
    return pb.Observe(
        workflow=req.workflow,
        observable=req.observable,
        version=req.version,
        args=dumps(req.args),
        fingerprint=req.fingerprint,
        attempt=req.attempt,
        code_version=code_version,
        deadline_ms=deadline_ms,
    )


def observe_request(m: pb.Observe) -> ObserveRequest:
    return ObserveRequest.model_construct(
        workflow=m.workflow,
        observable=m.observable,
        version=m.version,
        args=loads(m.args),
        fingerprint=m.fingerprint,
        attempt=m.attempt,
    )


def _failure(res: ObserveFailure | ActFailure) -> pb.BodyFailure:
    failure = pb.BodyFailure()
    failure.__setattr__("class", _CLASS_OF[res.error_class])
    failure.error.type = res.error.type
    failure.error.message = res.error.message
    if res.error.traceback is not None:
        failure.error.traceback = res.error.traceback
    return failure


def _body_failure(f: pb.BodyFailure) -> dict[str, Any]:
    return {"status": "error", "class": _CLASS[getattr(f, "class")], "error": _error_info(f.error)}


def observe_result(res: Ok | ObserveFailure) -> pb.ObserveResult:
    if isinstance(res, Ok):
        return pb.ObserveResult(result=dumps(res.result))
    return pb.ObserveResult(failure=_failure(res))


def observe_response(m: pb.ObserveResult) -> Ok | ObserveFailure:
    """The body's answer in an ObserveResult whose outcome is `result` or `failure`."""
    if m.WhichOneof("outcome") == "result":
        return Ok(status="ok", result=loads(m.result))
    return ObserveFailure.model_validate(_body_failure(m.failure))


def act_message(req: ActRequest, *, code_version: str, deadline_ms: int = 0) -> pb.Act:
    m = pb.Act(
        workflow=req.workflow,
        action=req.action,
        effect_id=req.effect_id,
        idempotency_key=req.idempotency_key,
        args=dumps(req.args),
        attempt=req.attempt,
        code_version=code_version,
        deadline_ms=deadline_ms,
    )
    if req.replaces is not None:
        m.replaces.action = req.replaces.action
        m.replaces.effect_id = req.replaces.effect_id
        m.replaces.result = dumps(req.replaces.result)
    return m


def act_request(m: pb.Act) -> ActRequest:
    replaces = None
    if m.HasField("replaces"):
        replaces = Replaced.model_construct(
            action=m.replaces.action, effect_id=m.replaces.effect_id, result=loads(m.replaces.result)
        )
    return ActRequest.model_construct(
        workflow=m.workflow,
        action=m.action,
        effect_id=m.effect_id,
        idempotency_key=m.idempotency_key,
        args=loads(m.args),
        attempt=m.attempt,
        replaces=replaces,
    )


def act_result(res: Ok | ActFailure) -> pb.ActResult:
    if isinstance(res, Ok):
        return pb.ActResult(result=dumps(res.result))
    return pb.ActResult(failure=_failure(res))


def act_response(m: pb.ActResult) -> Ok | ActFailure:
    """The body's answer in an ActResult whose outcome is `result` or `failure`."""
    if m.WhichOneof("outcome") == "result":
        return Ok(status="ok", result=loads(m.result))
    return ActFailure.model_validate(_body_failure(m.failure))


def values_messages(read_at: int, present: Mapping[str, str], absent: Iterable[str], limit: int) -> list[pb.Values]:
    """The `Values` messages that answer one Fetch, each with at most `limit` bytes of keys and values and
    all but the last marked `more`. Raises ValueError naming a key whose value alone is over `limit`."""
    out = [pb.Values(read_at=read_at)]
    size = 0
    for k in absent:
        if size + len(k) + 8 > limit and size:
            out.append(pb.Values(read_at=read_at))
            size = 0
        out[-1].absent.append(k)
        size += len(k) + 8
    for k, v in present.items():
        data = v.encode("utf-8")
        cost = len(k) + len(data) + 8
        if cost > limit:
            raise ValueError(k)
        if size + cost > limit:
            out.append(pb.Values(read_at=read_at))
            size = 0
        out[-1].present.add(key=k, value=data)
        size += cost
    for m in out[:-1]:
        m.more = True
    return out


def keys_fit(values: Mapping[str, str], required: Iterable[str], limit: int) -> set[str] | None:
    """The keys of `values` an Invoke of at most `limit` bytes of values can carry: every key of `required`
    it holds, then the others in order while they fit. None when the required ones alone do not fit."""
    required = [k for k in dict.fromkeys(required) if k in values]
    size = 0
    chosen: set[str] = set()
    for k in required:
        size += len(k) + len(values[k].encode("utf-8")) + 8
        chosen.add(k)
    if size > limit:
        return None
    for k, v in values.items():
        if k in chosen:
            continue
        cost = len(k) + len(v.encode("utf-8")) + 8
        if size + cost > limit:
            continue
        size += cost
        chosen.add(k)
    return chosen
