"""JSON on the wire and in Materialize.

Materialize's `numeric` is arbitrary precision, so a JSON number with a fraction
or an exponent is parsed as a `Decimal`, never as a float, and written back with
its exact text. Every place that moves values between Materialize, the runtime
and the endpoint uses these two functions instead of `json.loads`/`json.dumps`.
"""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any


def loads(text: str | bytes) -> Any:
    """Parses JSON, reading every number with a fraction or exponent as a Decimal."""
    return json.loads(text, parse_float=Decimal)


def dumps(value: Any) -> str:
    """Compact JSON, with keys in their given order. A Decimal is written as its exact number text. NaN and
    the infinities have no JSON form and raise ValueError."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"{value} has no JSON form")
        return str(value)
    if isinstance(value, dict):
        return "{" + ",".join(json.dumps(str(k), ensure_ascii=False) + ":" + dumps(v) for k, v in value.items()) + "}"
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(dumps(v) for v in value) + "]"
    return json.dumps(value, ensure_ascii=False, allow_nan=False)
