"""Exact content identity: SHA-256 over a length-framed, typed encoding of a JSON-like value.

Two values get the same ID exactly when they are the same value: `True` and `1`, `1` and `1.0`, `1.0`
and `1.00` as decimals, `null` and an absent value, and objects whose fields differ in order are all
distinct. A distinction finer than the logical one costs at most an extra execution; the encoding never
conflates two distinguishable values. The encoding is internal
storage equality, not the public identity of `protocol.identity`, whose canonical form has another
numeric domain.

Every field is a type byte, a big-endian uint64 byte length and the payload. An ID is the SHA-256 of a
format version, a namespace and the framed value.
"""

from __future__ import annotations

import hashlib
import math
import struct
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Final

FORMAT: Final = b"mzw-framed-1"


@dataclass(frozen=True, slots=True)
class Ref:
    """A typed reference to an immutable object by its ID. Never equal to a JSON value that spells it."""

    oid: str


class _Absent:
    __slots__ = ()

    def __repr__(self) -> str:
        return "ABSENT"


ABSENT: Final = _Absent()
"""A key that has no value. Distinct from `None`, which is JSON null."""

_ABSENT, _NULL, _FALSE, _TRUE, _INT, _DECIMAL, _STRING, _ARRAY, _OBJECT, _REF = range(10)


def _frame(tag: int, payload: bytes) -> bytes:
    return struct.pack(">BQ", tag, len(payload)) + payload


def _decimal(value: float | Decimal) -> bytes:
    """Sign, coefficient digits and exponent exactly as written, with no rounding context: `1.0` and
    `1.00`, and `0` and `-0`, are distinct. A float is its shortest round-tripping decimal."""
    d = value if isinstance(value, Decimal) else Decimal(repr(value))
    if not d.is_finite():
        raise ValueError(f"not a finite number: {value!r}")
    sign, digits, exponent = d.as_tuple()
    assert isinstance(exponent, int)
    return f"{'-' if sign else '+'}{''.join(map(str, digits))}e{exponent}".encode()


def encode(value: Any) -> bytes:
    """The framed encoding of `value`. Raises `ValueError` for a non-finite number and `TypeError` for a
    value that is not JSON-like, a `Ref` or `ABSENT`."""
    if value is ABSENT:
        return _frame(_ABSENT, b"")
    if value is None:
        return _frame(_NULL, b"")
    if value is True:
        return _frame(_TRUE, b"")
    if value is False:
        return _frame(_FALSE, b"")
    if isinstance(value, int):
        return _frame(_INT, str(value).encode())
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"not a finite number: {value!r}")
        return _frame(_DECIMAL, _decimal(value))
    if isinstance(value, Decimal):
        return _frame(_DECIMAL, _decimal(value))
    if isinstance(value, str):
        return _frame(_STRING, value.encode())
    if isinstance(value, Ref):
        return _frame(_REF, value.oid.encode())
    if isinstance(value, list | tuple):
        return _frame(_ARRAY, b"".join(encode(v) for v in value))
    if isinstance(value, dict):
        fields = []
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(f"object key is not a string: {k!r}")
            fields.append(_frame(_STRING, k.encode()) + encode(v))
        return _frame(_OBJECT, b"".join(fields))
    raise TypeError(f"cannot frame {type(value).__name__}")


def digest(namespace: str, value: Any) -> str:
    """The hex SHA-256 ID of `value` in `namespace`."""
    h = hashlib.sha256()
    h.update(_frame(_STRING, FORMAT))
    h.update(_frame(_STRING, namespace.encode()))
    h.update(encode(value))
    return h.hexdigest()


def same(a: Any, b: Any) -> bool:
    """Whether `a` and `b` are the same value under this encoding."""
    return encode(a) == encode(b)
