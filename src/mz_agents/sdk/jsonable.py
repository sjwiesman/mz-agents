"""Converting between Python values and protocol JSON."""

from __future__ import annotations

import inspect
import re
from functools import lru_cache
from typing import Any

from pydantic import TypeAdapter
from pydantic_core import to_jsonable_python


def to_json(value: Any) -> Any:
    """Python value -> JSON. Pydantic models, dataclasses, datetimes and Decimals
    (as strings, per protocol §3.4) are supported."""
    return to_jsonable_python(value)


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
