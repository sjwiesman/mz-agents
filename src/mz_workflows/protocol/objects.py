"""Immutable objects: one exact encoding of JSON values and object references, and content IDs.

`encode` is injective: two values have one encoding exactly when they are equal as JSON, with numbers
compared exactly. A number is an exact decimal, so `3`, `3.0` and `Decimal("3.00")` are one value, and
an integer of any size or a decimal of any precision is carried as it is, never through a double.
Object keys are sorted by their UTF-8 bytes. `Ref` names another object by its ID, so a structure of
objects is identified by its root alone.

    null       "N"
    true       "T"                       false      "F"
    integer    "I" sign digits           decimal    "D" sign digits exponent
    string     "S" length bytes          ref        "R" 32 bytes
    array      "A" count items           object     "O" count (key value)...

Lengths and counts are unsigned LEB128 varints, and digits are the decimal digits as text after their
length. A decimal is digits times ten to the power of minus its exponent, which is stored as a varint.
Its digits have no leading or trailing zero and its exponent is positive, so an integral value is
always "I".
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

# The version every object ID is computed under. It changes only when the encoding does.
OBJECT_VERSION = 1
_PREFIX = b"mzobj" + bytes([OBJECT_VERSION])


class EncodingError(TypeError):
    """A value has no encoding: NaN, an infinity, a key that is not a string, or a type that is not JSON."""


@dataclass(frozen=True)
class Ref:
    """A reference to an object by its ID, 64 lowercase hex digits."""

    oid: str

    def __post_init__(self) -> None:
        if len(self.oid) != 64 or any(c not in "0123456789abcdef" for c in self.oid):
            raise ValueError(f"{self.oid!r} is not an object ID")


def _varint(n: int) -> bytes:
    out = bytearray()
    while True:
        byte, n = n & 0x7F, n >> 7
        out.append(byte | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _text(b: bytes) -> bytes:
    return _varint(len(b)) + b


def _number(value: int | float | Decimal) -> bytes:
    if isinstance(value, int):
        return b"I" + (b"-" if value < 0 else b"+") + _text(str(abs(value)).encode())
    if isinstance(value, float):
        if not math.isfinite(value):
            raise EncodingError(f"{value!r} has no encoding")
        value = Decimal(repr(value))
    if not value.is_finite():
        raise EncodingError(f"{value} has no encoding")
    sign, digits, exponent = value.as_tuple()
    assert isinstance(exponent, int)  # Finite.
    text = "".join(map(str, digits)).lstrip("0")
    if not text:
        return b"I+" + _text(b"0")
    stripped = text.rstrip("0")
    exponent += len(text) - len(stripped)
    if exponent >= 0:
        return b"I" + (b"-" if sign else b"+") + _text((stripped + "0" * exponent).encode())
    return b"D" + (b"-" if sign else b"+") + _text(stripped.encode()) + _varint(-exponent)


def encode(value: Any) -> bytes:
    """The encoding of a JSON value, which may hold Refs. Raises EncodingError for anything else."""
    if value is None:
        return b"N"
    if value is True:
        return b"T"
    if value is False:
        return b"F"
    if isinstance(value, int | float | Decimal):
        return _number(value)
    if isinstance(value, str):
        try:
            return b"S" + _text(value.encode("utf-8"))
        except UnicodeEncodeError as e:
            raise EncodingError(f"string {value!r} is not valid Unicode") from e
    if isinstance(value, Ref):
        return b"R" + bytes.fromhex(value.oid)
    if isinstance(value, Mapping):
        items = []
        for k, v in value.items():
            if not isinstance(k, str):
                raise EncodingError(f"object key {k!r} is not a string")
            items.append((k.encode("utf-8"), v))
        items.sort(key=lambda kv: kv[0])
        return b"O" + _varint(len(items)) + b"".join(_text(k) + encode(v) for k, v in items)
    if isinstance(value, Sequence) and not isinstance(value, bytes | bytearray):
        return b"A" + _varint(len(value)) + b"".join(encode(v) for v in value)
    raise EncodingError(f"{type(value).__name__} has no encoding")


def object_id(value: Any) -> str:
    """The content ID of a value: the SHA-256 of its encoding under the object version, in hex."""
    return hashlib.sha256(_PREFIX + encode(value)).hexdigest()


def ref_of(value: Any) -> str | None:
    """The object ID `value` references, when it is a reference in wire form: `{"$ref": oid}`."""
    if isinstance(value, dict) and len(value) == 1 and isinstance(oid := value.get("$ref"), str):
        return oid
    return None


def to_wire(value: Any) -> Any:
    """`value` as JSON, with every Ref in wire form."""
    if isinstance(value, Ref):
        return {"$ref": value.oid}
    if isinstance(value, dict):
        return {k: to_wire(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [to_wire(v) for v in value]
    return value


def from_wire(value: Any) -> Any:
    """`value` read from JSON, with every reference in wire form as a Ref. Raises ValueError for a
    reference whose ID is not one."""
    if isinstance(value, dict):
        if (oid := ref_of(value)) is not None:
            return Ref(oid)
        return {k: from_wire(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_wire(v) for v in value]
    return value


def refs(value: Any) -> set[str]:
    """The object IDs `value`, in wire form, references directly."""
    if (oid := ref_of(value)) is not None:
        return {oid}
    if isinstance(value, dict):
        return set().union(*(refs(v) for v in value.values()))
    if isinstance(value, list):
        return set().union(*(refs(v) for v in value))
    return set()


def history_values(oid: str, load: Callable[[str], Any]) -> list[Any]:
    """The values of the History whose root object has ID `oid`, oldest first, reading every object of it
    through `load`, which returns an object in wire form. Raises ValueError when an object is not the
    history object its place calls for."""
    root = from_wire(load(oid))
    if not (isinstance(root, list) and len(root) == 3 and root[0] == "history" and isinstance(root[2], list)):
        raise ValueError(f"object {oid} is not a history root")
    out: list[Any] = []
    stack = list(reversed(root[2]))
    while stack:
        ref = stack.pop()
        if not isinstance(ref, Ref):
            raise ValueError(f"history {oid} holds {ref!r} where a reference belongs")
        node = load(ref.oid)
        if isinstance(node, list) and len(node) == 2 and node[0] == "leaf":
            out.append(node[1])
        elif isinstance(node, list) and len(node) == 3 and node[0] == "node":
            stack += [from_wire(node[2]), from_wire(node[1])]
        else:
            raise ValueError(f"object {ref.oid} of history {oid} is not a history node")
    return out


def expand(value: Any, load: Callable[[str], Any]) -> Any:
    """`value`, in wire form, with every reference to a History replaced by the list of its values, read
    through `load`: what an observable is given for an argument that holds a History."""
    if (oid := ref_of(value)) is not None:
        return [expand(v, load) for v in history_values(oid, load)]
    if isinstance(value, dict):
        return {k: expand(v, load) for k, v in value.items()}
    if isinstance(value, list):
        return [expand(v, load) for v in value]
    return value


async def closure(value: Any, read: Callable[[list[str]], Awaitable[dict[str, Any]]]) -> dict[str, Any]:
    """Every object `value`, in wire form, reaches through references, by ID, read a level at a time
    through `read`, which returns the objects of the IDs it is given that it has. Raises ValueError for a
    reference to an object `read` does not have."""
    out: dict[str, Any] = {}
    wanted = refs(value)
    while wanted:
        got = await read(sorted(wanted))
        if missing := wanted - got.keys():
            raise ValueError(f"objects {sorted(missing)} are referenced and not stored")
        out.update(got)
        wanted = set().union(*(refs(v) for v in got.values())) - out.keys()
    return out
