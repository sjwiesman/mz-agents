"""Converting between Python values and protocol JSON."""

from __future__ import annotations

import inspect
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
