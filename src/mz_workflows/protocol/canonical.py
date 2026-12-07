"""Canonical JSON (RFC 8785, JCS) and the identity hash `H` that every fingerprint and effect ID is built on."""

from __future__ import annotations

import hashlib
import json
import math
from decimal import Decimal
from typing import Any

# The protocol version a worker and the runtime negotiate as a WebSocket subprotocol.
PROTOCOL_VERSION = 2
SUBPROTOCOL = f"mz-workflows.v{PROTOCOL_VERSION}"
# The version every identity hash is computed under. It changes only when an identity's definition does.
IDENTITY_VERSION = 1

# JCS numbers are IEEE doubles. Integers beyond this cannot be represented exactly.
_MAX_SAFE_INT = 2**53 - 1


class CanonicalizationError(TypeError):
    """A value has no canonical JSON form (NaN, an inexact number, non-str keys, ...)."""


def _number(x: float) -> str:
    """Serializes a finite float as ECMAScript Number.prototype.toString does. Raises CanonicalizationError
    for NaN and the infinities."""
    if math.isnan(x) or math.isinf(x):
        raise CanonicalizationError(f"{x!r} has no JSON form")
    if x == 0:
        return "0"  # Also -0.0.
    sign = "-" if x < 0 else ""
    # repr gives the shortest digits that round-trip, which is what ES uses too.
    mantissa, _, exp = repr(abs(x)).partition("e")
    whole, _, frac = mantissa.partition(".")
    raw = whole + frac
    leading = len(raw) - len(raw.lstrip("0"))
    digits = raw.strip("0")
    # value = 0.<digits> * 10**n
    n = len(whole) + (int(exp) if exp else 0) - leading
    k = len(digits)
    if k <= n <= 21:
        s = digits + "0" * (n - k)
    elif 0 < n <= 21:
        s = digits[:n] + "." + digits[n:]
    elif -6 < n <= 0:
        s = "0." + "0" * -n + digits
    else:
        e = n - 1
        s = digits[0] + ("." + digits[1:] if k > 1 else "") + "e" + ("+" if e >= 0 else "-") + str(abs(e))
    return sign + s


def _key_order(key: str) -> bytes:
    # JCS sorts object members by their UTF-16 code units.
    return key.encode("utf-16-be", "surrogatepass")


def canonical(value: Any) -> str:
    """Returns the JCS serialization of a JSON-compatible Python value.

    Accepts None, bool, int, float, Decimal, str, list, tuple and dict with str keys. Raises
    CanonicalizationError for anything else, including NaN, the infinities and numbers JCS cannot carry.

    JCS numbers are doubles. An integer beyond 2**53 - 1 is accepted only when its decimal text is exactly
    how JCS writes some double: 2**53 (`9007199254740992`) and 1152921504606847000 (the double 2**60) are.
    2**60 written out exactly (`1152921504606846976`) and 10**21 (JCS: `1e+21`) are not. So canonical()
    accepts its own output, and distinct integers never share a canonical form.

    A Decimal is a JSON number as wire.loads parsed it. JCS reads every number as a double, so a Decimal is
    accepted exactly when it equals the shortest text of its nearest double (`0.7`, `12.50`), and is hashed
    as that double. One that a double cannot carry (`0.10000000000000000001`) is refused. The SDK turns user
    Decimals into strings before hashing (to_identity_json), so this only ever sees numbers parsed off the
    wire.
    """
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int):
        if abs(value) <= _MAX_SAFE_INT:
            return str(value)
        text = str(value)
        try:
            as_double = _number(float(value))
        except OverflowError:
            as_double = None
        if as_double != text:
            raise CanonicalizationError(f"integer {value} is not written as JCS writes any double")
        return text
    if isinstance(value, float):
        return _number(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise CanonicalizationError(f"{value} has no JSON form")
        as_double = float(value)
        if math.isinf(as_double) or Decimal(repr(as_double)) != value:
            raise CanonicalizationError(f"number {value} is not exactly a double")
        return _number(as_double)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(canonical(v) for v in value) + "]"
    if isinstance(value, dict):
        for k in value:
            if not isinstance(k, str):
                raise CanonicalizationError(f"object key {k!r} is not a string")
        items = sorted(value.items(), key=lambda kv: _key_order(kv[0]))
        return "{" + ",".join(json.dumps(k, ensure_ascii=False) + ":" + canonical(v) for k, v in items) + "}"
    raise CanonicalizationError(f"{type(value).__name__} has no canonical JSON form")


def identity_hash(tag: str, doc: Any) -> str:
    """`H(tag, doc)`: the first 32 lowercase hex characters of sha256(JCS([tag, IDENTITY_VERSION, doc])).

    `tag` separates the identity families ("call", "approval", "effect"), so equal documents under different
    tags never collide. Raises CanonicalizationError when `doc` has no canonical form."""
    data = canonical([tag, IDENTITY_VERSION, doc]).encode("utf-8")
    return hashlib.sha256(data).hexdigest()[:32]
