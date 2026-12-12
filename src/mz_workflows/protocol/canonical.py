"""Canonical JSON text, and the identity hash `H` that every fingerprint and effect ID is built on."""

from __future__ import annotations

import hashlib
import json
import math
from decimal import Decimal
from typing import Any

from mz_workflows.protocol.objects import EncodingError, encode

# The protocol version a worker and the runtime negotiate as a WebSocket subprotocol.
PROTOCOL_VERSION = 2
SUBPROTOCOL = f"mz-workflows.v{PROTOCOL_VERSION}"
# The version every identity hash is computed under. It changes only when an identity's definition does.
IDENTITY_VERSION = 2
_IDENTITY_PREFIX = b"mzid"


def _number(value: int | float | Decimal) -> str:
    """The exact text of a number, laid out as ECMAScript lays out a double: plain digits while the
    decimal point falls within 21 places left or 6 right of the digits, an exponent otherwise. Every
    digit of the value is kept, so the text is exact for any integer and any decimal, and `3`, `3.0`
    and `Decimal("3.00")` all write `3`."""
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise EncodingError(f"{value!r} has no JSON form")
        value = Decimal(repr(value))
    if not value.is_finite():
        raise EncodingError(f"{value} has no JSON form")
    if value == 0:
        return "0"
    sign, digit_tuple, exponent = value.normalize().as_tuple()
    assert isinstance(exponent, int)  # Finite.
    digits = "".join(map(str, digit_tuple))
    k, n = len(digits), len(digits) + exponent  # value = 0.<digits> * 10**n
    if k <= n <= 21:
        text = digits + "0" * (n - k)
    elif 0 < n <= 21:
        text = digits[:n] + "." + digits[n:]
    elif -6 < n <= 0:
        text = "0." + "0" * -n + digits
    else:
        e = n - 1
        text = digits[0] + ("." + digits[1:] if k > 1 else "") + "e" + ("+" if e >= 0 else "-") + str(abs(e))
    return ("-" if sign else "") + text


def canonical(value: Any) -> str:
    """The canonical JSON text of a JSON value: object members sorted by the UTF-8 bytes of their keys,
    no insignificant whitespace, and numbers written exactly as `_number` does. Two values have one
    canonical text exactly when they are equal as JSON with numbers compared exactly.

    Accepts None, bool, int, float, Decimal, str, list, tuple and dict with str keys. Raises EncodingError
    for anything else, and for NaN and the infinities."""
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int | float | Decimal):
        return _number(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list | tuple):
        return "[" + ",".join(canonical(v) for v in value) + "]"
    if isinstance(value, dict):
        for k in value:
            if not isinstance(k, str):
                raise EncodingError(f"object key {k!r} is not a string")
        items = sorted(value.items(), key=lambda kv: kv[0].encode("utf-8"))
        return "{" + ",".join(json.dumps(k, ensure_ascii=False) + ":" + canonical(v) for k, v in items) + "}"
    raise EncodingError(f"{type(value).__name__} has no canonical JSON form")


def identity_hash(tag: str, doc: Any) -> str:
    """`H(tag, doc)`: the first 32 lowercase hex characters of sha256("mzid" + encode([tag,
    IDENTITY_VERSION, doc])), with `encode` the exact object encoding (`protocol.objects`).

    `tag` separates the identity families ("call", "approval", "effect"), so equal documents under different
    tags never collide. Raises EncodingError when `doc` has no encoding."""
    return hashlib.sha256(_IDENTITY_PREFIX + encode([tag, IDENTITY_VERSION, doc])).hexdigest()[:32]
