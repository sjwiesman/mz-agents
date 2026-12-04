"""Rows as the binary frames `ddir_server` reads and writes, in place of its text syntax.

A frame is `u64 rows | u64 lanes | keys | vals | i64 diffs[rows] | u64 times[rows * lanes]`, little-endian.
`keys` and `vals` are each one column in Corgi's self-describing byte encoding, every section a whole
number of 64-bit words:

    Prim = 0, storage, len, payload     storage 8: an integer per byte; 64: an i64 per word
    Prod = 1, fields, column * fields
    Sum  = 2, ...                       not used by the engine program
    List = 3, 0, n, u64 ends[n], column  or  3, 1, stride, rows, column
    Unit = 4, n
    Ref  = 5, n, u64 rows[n], column    row numbers into the arena column, u64 max for none

The engine program's shapes are integers, products of them, `List(int)` and `()`. A one-field product is
a product, so its rows are 1-tuples. Decoded rows are flat tuples of integers: nested products and lists
are spliced in order, so the row `((a, b), [c, d])` reads as `(a, b, c, d)`.
"""

from __future__ import annotations

import re
import struct
from array import array
from itertools import chain
from typing import Any

INT = "int"
UNIT = "unit"
Shape = Any  # INT, UNIT, ("prod", [Shape, ...]) or ("list", Shape).


def parse_shape(text: str) -> Shape:
    """A declared shape: `int`, `()`, a product `(a, b)` (one field: `(a)`), or `List(a)`."""
    tokens = text.replace("(", " ( ").replace(")", " ) ").replace(",", " , ").split()

    def shape(at: int) -> tuple[Shape, int]:
        token = tokens[at]
        if token == "int":
            return INT, at + 1
        if token == "List":
            element, at = shape(at + 2)
            return ("list", element), at + 1
        if token == "(":
            if tokens[at + 1] == ")":
                return UNIT, at + 2
            fields, at = [], at + 1
            while True:
                field, at = shape(at)
                fields.append(field)
                if tokens[at] == ")":
                    return ("prod", fields), at + 1
                at += 1
        raise ValueError(f"no frame encoding for the shape {text!r}")

    result, end = shape(0)
    if end != len(tokens):
        raise ValueError(f"trailing text in the shape {text!r}")
    return result


def input_shapes(program: str) -> dict[str, tuple[Shape, Shape]]:
    """Each `input "name" : (key, val)` of a program, as `{name: (key shape, val shape)}`."""
    shapes = {}
    for name, text in re.findall(r'input "(\w+)" : (\(.*\));', program):
        _, (key, val) = parse_shape(text)
        shapes[name] = (key, val)
    return shapes


# Encoding.


def _column(shape: Shape, values: list, out: bytearray) -> None:
    n = len(values)
    if shape == INT:
        out += struct.pack("<3Q", 0, 64, n)
        out += array("q", values).tobytes()
    elif shape == UNIT:
        out += struct.pack("<2Q", 4, n)
    elif shape[0] == "prod":
        fields = shape[1]
        out += struct.pack("<2Q", 1, len(fields))
        for i, field in enumerate(fields):
            _column(field, [value[i] for value in values], out)
    elif shape[0] == "list":
        ends, end = array("Q"), 0
        for value in values:
            end += len(value)
            ends.append(end)
        out += struct.pack("<3Q", 3, 0, n)
        out += ends.tobytes()
        _column(shape[1], [element for value in values for element in value], out)
    else:
        raise ValueError(f"no frame encoding for the shape {shape!r}")


def _fit(shape: Shape, value: Any) -> Any:
    """A key or value as its shape reads it: a lone integer for a one-field product is its 1-tuple."""
    if isinstance(shape, tuple) and shape[0] == "prod" and not isinstance(value, tuple):
        return (value,)
    return value


def encode(shape: tuple[Shape, Shape], keys: list, vals: list, diffs: list[int]) -> bytes:
    """A frame of updates with no time lanes, as `feed ... time=T frame N` reads one. `shape` is the input's
    `(key, val)` shapes."""
    key_shape, val_shape = shape
    out = bytearray(struct.pack("<2Q", len(diffs), 0))
    _column(key_shape, [_fit(key_shape, k) for k in keys], out)
    _column(val_shape, [_fit(val_shape, v) for v in vals], out)
    out += array("q", diffs).tobytes()
    return bytes(out)


# Decoding. A column decodes to parts, each the values of one integer leaf for every row (a list of
# ints) or the flat tuples of a list column for every row; a row is its parts spliced in order.


def _words(data: memoryview, at: int, n: int, kind: str = "Q") -> array:
    words = array(kind)
    words.frombytes(data[at : at + 8 * n])
    return words


def _leaf(data: memoryview, at: int) -> tuple[list[int], int]:
    storage, n = struct.unpack_from("<2Q", data, at)
    at += 16
    if storage == 8:
        return list(data[at : at + n]), at + ((n + 7) & ~7)
    if storage == 64:
        return _words(data, at, n, "q").tolist(), at + 8 * n
    raise ValueError(f"frame: unsupported leaf storage {storage:#x}")


def _rows(parts: list, n: int) -> list[tuple]:
    """The flat tuples of `n` rows from their parts."""
    if not parts:
        return [()] * n
    if all(isinstance(p, list) for p in parts):
        return list(zip(*parts, strict=True))
    return [tuple(chain.from_iterable(p[i] if isinstance(p, tuple) else (p[i],) for p in parts)) for i in range(n)]


class _Spliced(tuple):
    """A part whose rows are tuples to splice, not single integers."""


def _parts(data: memoryview, at: int) -> tuple[list, int, int]:
    """A column at `at`: its parts, its row count, and the offset after it."""
    (kind,) = struct.unpack_from("<Q", data, at)
    at += 8
    if kind == 0:
        values, at = _leaf(data, at)
        return [values], len(values), at
    if kind == 1:
        (fields,) = struct.unpack_from("<Q", data, at)
        at += 8
        parts: list = []
        rows = 0
        for _ in range(fields):
            field, rows, at = _parts(data, at)
            parts += field
        return parts, rows, at
    if kind == 3:
        (form,) = struct.unpack_from("<Q", data, at)
        if form == 0:
            (n,) = struct.unpack_from("<Q", data, at + 8)
            ends = _words(data, at + 16, n).tolist()
            at += 16 + 8 * n
        else:
            stride, n = struct.unpack_from("<2Q", data, at + 8)
            ends = [stride * (r + 1) for r in range(n)]
            at += 24
        inner, count, at = _parts(data, at)
        elements = _rows(inner, count)
        out, start = [], 0
        for end in ends:
            out.append(tuple(chain.from_iterable(elements[start:end])))
            start = end
        return [_Spliced(out)], len(ends), at
    if kind == 4:
        (n,) = struct.unpack_from("<Q", data, at)
        return [], n, at + 8
    if kind == 5:
        (n,) = struct.unpack_from("<Q", data, at)
        refs = _words(data, at + 8, n).tolist()
        arena, count, at = _parts(data, at + 8 + 8 * n)
        rows = _rows(arena, count)
        return [_Spliced(() if r == (1 << 64) - 1 else rows[r] for r in refs)], n, at
    raise ValueError(f"frame: unsupported column kind {kind}")


def decode(payload: bytes) -> list[tuple[tuple, tuple, int, int]]:
    """A `data` frame's updates as `(key, val, time, diff)`, each key and val a flat tuple of integers. A frame
    with no time lanes, as a peek's is, gives every update time 0; with several, the first lane."""
    data = memoryview(payload)
    rows, lanes = struct.unpack_from("<2Q", data, 0)
    key_parts, _, at = _parts(data, 16)
    val_parts, _, at = _parts(data, at)
    keys, vals = _rows(key_parts, rows), _rows(val_parts, rows)
    diffs = _words(data, at, rows, "q").tolist()
    times = _words(data, at + 8 * rows, rows).tolist() if lanes else [0] * rows
    return list(zip(keys, vals, times, diffs, strict=True))
