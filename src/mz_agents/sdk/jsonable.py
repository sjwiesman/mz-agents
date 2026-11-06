"""Converting between Python values and protocol JSON."""

from __future__ import annotations

import dataclasses
import inspect
import re
from collections.abc import Mapping
from functools import lru_cache
from typing import Any

from pydantic import BaseModel, TypeAdapter
from pydantic_core import to_jsonable_python

from mz_agents.sdk.errors import SdkError


def to_json(value: Any, *, allow_sets: bool = False) -> Any:
    """Python value -> JSON. Pydantic models, dataclasses, datetimes and Decimals
    (as strings, per protocol §3.4) are supported. Sets are not: they serialize
    in hash order, which differs between processes, so an identity built from
    one would change on restart. Use a list or a sorted tuple.

    `allow_sets` is for tool and action results only. They are recorded once and
    never hashed, and refusing an action's result after the action ran would make
    the runtime retry it."""
    if not allow_sets:
        _reject_sets(value)
    return to_jsonable_python(value)


def _reject_sets(value: Any) -> None:
    if isinstance(value, (set, frozenset)):
        raise SdkError(f"sets are not allowed in workflow values (their order is not deterministic); "
                       f"use a list or sorted(...) instead: {value!r}")
    if isinstance(value, (str, bytes, int, float, bool)) or value is None:
        return
    if isinstance(value, Mapping):
        for k, v in value.items():
            _reject_sets(k)
            _reject_sets(v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            _reject_sets(v)
    elif isinstance(value, BaseModel):
        for name in type(value).model_fields:
            _reject_sets(getattr(value, name))
    elif dataclasses.is_dataclass(value) and not isinstance(value, type):
        for f in dataclasses.fields(value):
            _reject_sets(getattr(value, f.name))


@lru_cache(maxsize=None)
def _adapter(tp: Any) -> TypeAdapter:
    return TypeAdapter(tp)


def from_json(tp: Any, value: Any) -> Any:
    """JSON -> the annotated type, or the raw value when there is no annotation."""
    if tp is None or tp is Any or tp is inspect.Parameter.empty:
        return value
    return _adapter(tp).validate_python(value)


def json_schema(tp: Any) -> dict:
    if tp is None or tp is Any or tp is inspect.Parameter.empty:
        return {}
    return _adapter(tp).json_schema()


def row_id_text(value: Any) -> str:
    """A key value as SQL's `::text` renders it."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


# Materialize renders timestamps as `2026-11-17 00:00:00+00`: valid ISO 8601, but
# not RFC 3339, which pydantic and datetime.fromisoformat expect.
_MZ_TIMESTAMP = re.compile(r"^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}(?:\.\d+)?)(?:([+-]\d{2})(?::?(\d{2}))?)?$")


def normalize_world(value: Any) -> Any:
    """World values as user code should see them: Materialize timestamp text
    becomes RFC 3339 (`2026-11-17T00:00:00+00:00`). Only applied to what the SDK
    hands to user code; recorded reads keep Materialize's exact text."""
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
