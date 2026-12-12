"""Converts Python values to and from JSON.

Two encodings: `to_json` for values that are stored, and `to_identity_json` for
documents that are hashed into an identity, which leaves out fields at their
defaults. Both keep Decimals exact and refuse sets, whose order differs between
processes.
"""

from __future__ import annotations

import dataclasses
import inspect
import math
import re
from collections.abc import Iterable, Mapping, Sequence
from decimal import Decimal
from functools import cache
from typing import Any

from pydantic import BaseModel, TypeAdapter
from pydantic_core import to_jsonable_python

from mz_workflows.protocol.objects import Ref, history_values, ref_of
from mz_workflows.sdk.errors import UsageError
from mz_workflows.sdk.history import History, space


def to_json(value: Any, *, allow_sets: bool = False) -> Any:
    """Python value -> JSON value, for values that are stored, not hashed: step
    outputs, predicted writes, logs, child inputs, observable and action results.
    Pydantic models, dataclasses and datetimes are supported. A Decimal stays a
    Decimal, which wire.dumps writes as an exact JSON number, so it lands in
    Materialize exactly as `numeric` renders it, and a predicted write built
    from a `numeric` equals what Materialize will hold.

    Sets are refused: they serialize in hash order, which differs between
    processes. Use a list or sorted(...). `allow_sets` is for observable and action
    results only: they are never hashed, and refusing an action's result after
    the action ran would make the runtime retry it.

    NaN and the infinities are refused too: JSON has no form for them, and a
    response holding one would fail in the worker instead of recording
    a failed run."""
    if not allow_sets:
        _reject_sets(value)
    return _value(value)


def to_identity_json(value: Any, *, keep: Sequence[str] = ()) -> Any:
    """Python value -> JSON, for documents hashed into an identity: observable args,
    approval material, action args, step args. A Decimal stays an exact number.

    A pydantic model or dataclass field equal to its declared default is left
    out, at any depth, so adding a field with a default to a model leaves the
    identities of values that do not set it unchanged. The top-level fields
    named in `keep` stay even at their default: an action's key fields, which
    its key is read from."""
    _reject_sets(value)
    out = _value(_without_defaults(value))
    if keep and isinstance(out, dict):
        full = _value(value)
        if isinstance(full, dict):
            out.update({k: full[k] for k in keep if k in full and k not in out})
    return out


def _without_defaults(v: Any) -> Any:
    if isinstance(v, History | Ref):
        return v
    if isinstance(v, BaseModel):
        return _without_defaults(v.model_dump(mode="python", by_alias=True, exclude_defaults=True))
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        out = {}
        for f in dataclasses.fields(v):
            x = getattr(v, f.name)
            if f.default is not dataclasses.MISSING and x == f.default:
                continue
            if f.default_factory is not dataclasses.MISSING and x == f.default_factory():
                continue
            out[f.name] = _without_defaults(x)
        return out
    if isinstance(v, Mapping):
        return {k: _without_defaults(x) for k, x in v.items()}
    if _is_sequence(v):
        return [_without_defaults(x) for x in v]
    return v


def _is_sequence(v: Any) -> bool:
    """Whether `v` is a JSON array: a list, a tuple or another sequence such as `ctx.events`, but not text."""
    return isinstance(v, Sequence) and not isinstance(v, (str, bytes, bytearray))


def _value(v: Any) -> Any:  # noqa: C901 - one branch per kind of value
    if isinstance(v, History):
        return space().store(v)
    if isinstance(v, Ref):
        return {"$ref": v.oid}
    if isinstance(v, Decimal):
        if not v.is_finite():
            raise UsageError(f"value has no JSON form (NaN or Infinity): {v}")
        return v
    if isinstance(v, float) and not math.isfinite(v):
        raise UsageError(f"value has no JSON form (NaN or Infinity): {v}")
    if v is None or isinstance(v, (str, bool, int, float)):
        return v
    if isinstance(v, Mapping):
        if ref_of(v) is not None:
            raise UsageError(f'{v!r} has the form of an object reference: a mapping whose only key is "$ref"')
        return {_json_key(k): _value(x) for k, x in v.items()}
    if _is_sequence(v):
        return [_value(x) for x in v]
    if isinstance(v, BaseModel):
        return _value(v.model_dump(mode="python", by_alias=True))
    if dataclasses.is_dataclass(v) and not isinstance(v, type):
        return _value({f.name: getattr(v, f.name) for f in dataclasses.fields(v)})
    return to_jsonable_python(v)


def _reject_sets(value: Any) -> None:
    if isinstance(value, (set, frozenset)):
        raise UsageError(
            f"sets are not allowed in workflow values (their order is not deterministic); "
            f"use a list or sorted(...) instead: {value!r}"
        )
    if isinstance(value, (str, bytes, int, float, bool, History, Ref)) or value is None:
        return
    for child in _children(value):
        _reject_sets(child)


def _children(value: Any) -> Iterable[Any]:
    """Python children to inspect before serialization, including mapping keys."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            yield key
            yield item
    elif _is_sequence(value):
        yield from value
    elif isinstance(value, BaseModel):
        for name in type(value).model_fields:
            yield getattr(value, name)
    elif dataclasses.is_dataclass(value) and not isinstance(value, type):
        for field in dataclasses.fields(value):
            yield getattr(value, field.name)


def _json_key(key: Any) -> str:
    if isinstance(key, str):
        return key
    # Delegate non-string key spelling and validation to Pydantic.
    return next(iter(to_jsonable_python({key: None})))


@cache
def _adapter(tp: Any) -> TypeAdapter:
    return TypeAdapter(tp)


def from_json(tp: Any, value: Any) -> Any:
    """JSON -> the annotated type, or the raw value when there is no annotation. A reference to a History
    becomes a History where the type asks for one, and the list of its values everywhere else."""
    if tp is None or tp is Any or tp is inspect.Parameter.empty:
        return _lists(value)
    if tp is History:
        return _adapter(tp).validate_python(value)
    return _adapter(tp).validate_python(value if _is_model_type(tp) else _lists(value))


def _is_model_type(tp: Any) -> bool:
    return fields_of(tp) is not None


def _lists(value: Any) -> Any:
    """`value` with every History reference in it as the list of the history's values."""
    if isinstance(value, dict):
        if (oid := ref_of(value)) is not None:
            return [_lists(v) for v in history_values(oid, space().load)]
        return {k: _lists(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_lists(v) for v in value]
    return value


def fields_of(tp: Any) -> tuple[str, ...] | None:
    """The field names of a pydantic model or dataclass type, else None."""
    fields = getattr(tp, "model_fields", None) or getattr(tp, "__dataclass_fields__", None)
    return tuple(fields) if fields else None


@cache
def json_schema(tp: Any) -> dict:
    """The JSON schema of a type, built once per type. Callers must not mutate it."""
    if tp is None or tp is Any or tp is inspect.Parameter.empty:
        return {}
    return _adapter(tp).json_schema()


# Materialize renders timestamps as `2026-11-17 00:00:00+00`: valid ISO 8601, but
# not RFC 3339, which pydantic and datetime.fromisoformat expect.
_MZ_TIMESTAMP = re.compile(r"^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}(?:\.\d+)?)(?:([+-]\d{2})(?::?(\d{2}))?)?$")


def normalize_world(value: Any) -> Any:
    """World values as user code should see them: Materialize timestamp text
    becomes RFC 3339 (`2026-11-17T00:00:00+00:00`). Only applied to what the SDK
    hands to user code. Recorded reads keep Materialize's exact text."""
    if isinstance(value, str):
        m = _MZ_TIMESTAMP.match(value)
        if m is None:
            return value
        date, time_, hours, minutes = m.groups()
        offset = "" if hours is None else f"{hours}:{minutes or '00'}"
        return f"{date}T{time_}{offset}"
    if isinstance(value, list):
        return [normalize_world(v) for v in value]
    if isinstance(value, dict):
        return {k: normalize_world(v) for k, v in value.items()}
    return value
