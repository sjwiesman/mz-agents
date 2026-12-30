"""DDIR terms and the subset of Corgi frames used by the workflow engine."""

import struct
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

# DDIR commands and binary replies share this vocabulary. Struct fields cross in declaration
# order. Text and JSON cross as UTF-8 bytes so equality includes the exact encoding the worker
# relied on.
type Term = int | str | tuple[Term, ...]


class Items(tuple):
    """A list of terms with one shape. A plain tuple is a fixed set of fields."""


# Most of what an engine sends is text, one number for each byte.
BYTES = [str(byte) for byte in range(256)]


def term(value: Term) -> str:
    match value:
        case int() if type(value) is int and -(2**63) <= value < 2**63:
            return str(value)
        case str():
            return "list(" + ",".join([BYTES[byte] for byte in value.encode()]) + ")"
        case Items():
            return "list(" + ",".join(map(term, value)) + ")"
        case tuple():
            return "tuple(" + ",".join(map(term, value)) + ")"
        case _:
            raise ValueError(f"not a DDIR term: {value!r}")


def order(value: Term | None) -> tuple:
    """A sort key for terms of any shape. None comes first, then integers, text and tuples."""
    match value:
        case None:
            return (-1,)
        case int():
            return 0, value
        case str():
            return 1, value
        case _:
            return 2, tuple(map(order, value))


# What a record holds, field by field. A range is an integer within bounds, such as a flag.
type Shape = type[int] | type[str] | range | tuple[Shape, ...]


def checked(shape: Shape, value: Any) -> Any:
    """Check a record that the dataflow or a subscription returned. A frame does not name its fields."""
    if not _fits(shape, value):
        raise ValueError(f"expected a record of shape {shape}")
    return value


def _fits(shape: Shape, value: Any) -> bool:
    if isinstance(shape, tuple):
        return isinstance(value, tuple) and len(value) == len(shape) and all(map(_fits, shape, value))
    if isinstance(shape, range):
        return type(value) is int and value in shape
    return type(value) is shape


# A positive diff adds copies and a negative diff retracts them. On input, time zero asks the
# engine to use the epoch being assembled.
@dataclass(frozen=True)
class Update:
    key: Term
    value: Term = ()
    diff: int = 1
    time: int = 0


type Change = tuple[str, Update]


# Integers cross as unsigned words of one of these widths. The codes from 5 add a base.
WIDTHS = {0: "B", 1: "q", 5: "B", 6: "H", 7: "I", 8: "Q"}
CONSTANT = 9


class Image:
    """Read a server column using the breadth-first CORGIAR2 descriptors."""

    def __init__(self, data: bytes):
        self.data = data
        self.offset = 0

    def take(self, n: int, fmt: str = "Q") -> tuple[int, ...]:
        """Read n numbers. Zeros pad each run to a whole word."""
        layout = f"<{n}{fmt}"
        values = struct.unpack_from(layout, self.data, self.offset)
        self.offset += (struct.calcsize(layout) + 7) & ~7
        return values

    def column(self, size: int, rows: int) -> list:
        end = self.offset + size
        if self.take(2) != (int.from_bytes(b"CORGIAR2", "little"), rows):
            raise ValueError("invalid column header")
        # A column can contain nested tuples and variable-length lists. The descriptors give
        # their shape before any values arrive. Each child belongs to exactly one parent in that
        # shape.
        nodes = []
        count = 1
        while len(nodes) < count:
            kind, arg = self.take(2)
            if kind > 3 or (kind == 3 and arg != 2):
                raise ValueError("expected integers, tuples, lists and options")
            # The base of an integer, the one length that every list has, or whether all rows have the same lane.
            extra = self.take(1, "q")[0] if (kind == 0 and arg >= 5) or (kind == 2 and arg == 2) or kind == 3 else 0
            if kind == 3 and extra:
                extra = 1 + self.take(1)[0]
            children = (0, arg, 1, arg)[kind]
            nodes.append((kind, arg, extra, range(count, count + children)))
            count += children

        # Tuple fields have one entry per parent. A list's child has one entry per item across
        # all parents. Each list ends where the next begins. A lane of an option has an entry for
        # each parent that is in it.
        counts = [rows]
        ends = {}
        tags = {}
        for i, (kind, arg, extra, _) in enumerate(nodes):
            n = counts[i]
            if kind == 1:
                counts.extend([n] * arg)
            elif kind == 2:
                ends[i] = [extra * (j + 1) for j in range(n)] if arg == 2 else self.take(n, WIDTHS[arg])
                counts.append(ends[i][-1] if n else 0)
            elif kind == 3:
                tags[i] = (extra - 1,) * n if extra else self.take(n, "B")
                counts.extend([n - sum(tags[i]), sum(tags[i])])
        columns: dict[int, Any] = {}
        for i, (kind, arg, base, _) in enumerate(nodes):
            if kind == 0:
                n = counts[i]
                offsets = (0,) * n if arg == CONSTANT else self.take(n, WIDTHS[arg])
                columns[i] = [base + v for v in offsets] if base else offsets
        # A wrong size would shift every subsequent column, potentially pairing a valid key with
        # someone else's answer.
        if self.offset != end:
            raise ValueError("wrong column length")
        for i in reversed(range(count)):
            kind, arg, _, children = nodes[i]
            fields = [columns.pop(j) for j in children]
            if kind == 1:
                columns[i] = list(zip(*fields, strict=True)) if arg else [()] * counts[i]
            elif kind == 2:
                text = bytes(fields[0])
                columns[i] = [text[a:b].decode() for a, b in zip((0, *ends[i]), ends[i], strict=False)]
            elif kind == 3:
                # None is the first lane, and holds nothing.
                some = iter(fields[1])
                columns[i] = [next(some) if tag else None for tag in tags[i]]
        return list(columns[0])


def updates(payload: bytes) -> Iterator[Update]:
    image = Image(payload)
    rows, lanes, ks, vs = image.take(4)
    # A peek can omit time. A tail carries one scalar epoch per change. The engine cannot order
    # changes with more than one time coordinate.
    if lanes not in (0, 1):
        raise ValueError("expected scalar time")
    keys, vals = image.column(ks, rows), image.column(vs, rows)
    diffs = image.take(rows, "q")
    times = image.take(rows) if lanes else [0] * rows
    if image.offset != len(payload):
        raise ValueError("extra bytes after frame")
    for row in zip(keys, vals, diffs, times, strict=True):
        yield Update(*row)
