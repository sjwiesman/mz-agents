"""Native Python values at the lossless JSON boundary. No execution semantics."""

from __future__ import annotations

import dataclasses
import inspect
import json
import math
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, TypeAdapter


def normalize(value: Any, *, identity: bool = False, keep: tuple[str, ...] = ()) -> Any:
    if isinstance(value, (set, frozenset)):
        raise TypeError("sets are not deterministic; use sorted(...) instead")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("nonfinite decimal")
        return str(value) if identity else value
    if isinstance(value, BaseModel):
        full = value.model_dump(mode="python", by_alias=True)
        data = value.model_dump(mode="python", by_alias=True, exclude_defaults=identity)
        data.update({key: full[key] for key in keep if key in full})
        return normalize(data, identity=identity)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return _dataclass_value(value, identity=identity, keep=keep)
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise TypeError("JSON object keys must be strings")
        return {key: normalize(item, identity=identity) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [normalize(item, identity=identity) for item in value]
    return _scalar(value)


def _scalar(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("nonfinite float")
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    raise TypeError(f"{type(value).__name__} has no JSON representation")


def _dataclass_value(value: Any, *, identity: bool, keep: tuple[str, ...]) -> Any:
    data = {}
    for field in dataclasses.fields(value):
        item = getattr(value, field.name)
        if identity and field.name not in keep and _is_default(field, item):
            continue
        data[field.name] = item
    return normalize(data, identity=identity)


def _is_default(field: dataclasses.Field, value: Any) -> bool:
    if field.default is not dataclasses.MISSING:
        return value == field.default
    return field.default_factory is not dataclasses.MISSING and value == field.default_factory()


def dumps(value: Any) -> str:
    value = normalize(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return "{" + ",".join(json.dumps(k, ensure_ascii=False) + ":" + dumps(v) for k, v in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ",".join(dumps(v) for v in value) + "]"
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def loads(value: str) -> Any:
    return json.loads(value, parse_float=Decimal)


def decode(tp: Any, value: Any) -> Any:
    return value if tp in (Any, None, inspect.Parameter.empty) else TypeAdapter(tp).validate_python(value)


def schema(tp: Any) -> dict:
    return {} if tp in (Any, None, inspect.Parameter.empty) else TypeAdapter(tp).json_schema()


def milliseconds(value: timedelta | None) -> int | None:
    if value is None:
        return None
    result = round(value / timedelta(milliseconds=1))
    if result < 0:
        raise ValueError("duration must be nonnegative")
    return result


def timestamp(value: datetime) -> int:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime must have a timezone")
    return (value - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)
