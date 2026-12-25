"""DDIR terms and the subset of Corgi frames used by the workflow engine."""

import struct
from collections import Counter
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, Self

# DDIR commands and binary replies share this vocabulary. Struct fields cross in declaration
# order. Text and JSON cross as UTF-8 bytes so equality includes the exact encoding the worker
# relied on.
type Term = int | str | tuple[Term, ...] | Tagged


class Items(tuple):
    """A list of terms with one shape. A plain tuple is a fixed set of fields."""


@dataclass(frozen=True, slots=True)
class Tagged:
    """One case of an enum. The lane is the position of the variant in its declaration."""

    lane: int
    payload: Any = ()  # a Term whose shape depends on the lane


class Variant(Enum):
    """The variants of one DDP enum. The value of a member is its lane, so the order is that of the declaration.

    Calling a member builds the term. Nothing else in the runtime knows a lane, except the options below.
    """

    def __call__(self, payload: Term = ()) -> Tagged:
        return Tagged(self.value, payload)

    @classmethod
    def of(cls, term: Tagged) -> Self:
        return cls(term.lane)


# DDIR declares Option as None and then Some. Only the helpers here know the lanes.
# A missing value is still a value. Python's None stays free to mean that a lookup found no row.
NONE = Tagged(0)


def some(value: Term) -> Tagged:
    return Tagged(1, value)


def optional(value: Term | None) -> Tagged:
    """Encode a field that can be absent. A present zero or empty text stays present."""
    return NONE if value is None else some(value)


def present(value: Tagged) -> Any:
    """The payload of a checked option, or None. A nested option comes back still encoded."""
    return None if value == NONE else value.payload


# A sum has at most this many variants, because a tag takes one byte.
LANES = 256


def term(value: Term) -> str:
    match value:
        case int() if type(value) is int and -(2**63) <= value < 2**63:
            return str(value)
        case str():
            return "list(" + ",".join(map(str, value.encode())) + ")"
        case Items():
            return "list(" + ",".join(map(term, value)) + ")"
        case tuple():
            return "tuple(" + ",".join(map(term, value)) + ")"
        case Tagged(lane, payload) if type(lane) is int and 0 <= lane < LANES:
            return f"inject({lane},{term(payload)})"
        case _:
            raise ValueError(f"not a DDIR term: {value!r}")


# What a record holds, field by field. A range is an integer within bounds, such as a flag.
type Shape = type[int] | type[str] | range | tuple[Shape, ...] | OneOf | ListOf


@dataclass(frozen=True)
class OneOf:
    """An enum, with the shape of each variant's payload in declaration order."""

    lanes: tuple[Shape, ...]


@dataclass(frozen=True)
class ListOf:
    """A list of records. A list of integers is always text, whose shape is str."""

    item: Shape


def option(shape: Shape) -> OneOf:
    return OneOf(((), shape))


def checked(shape: Shape, value: Any) -> Any:
    """Check a record that the dataflow or a subscription returned. A frame does not name its fields."""
    if not _fits(shape, value):
        raise ValueError(f"expected a record of shape {shape}")
    return value


def _fits(shape: Shape, value: Any) -> bool:
    match shape:
        case OneOf(lanes):
            return (
                isinstance(value, Tagged)
                and type(value.lane) is int
                and 0 <= value.lane < len(lanes)
                and _fits(lanes[value.lane], value.payload)
            )
        case ListOf(item):
            return isinstance(value, Items) and all(_fits(item, v) for v in value)
        case tuple():
            fields = isinstance(value, tuple) and not isinstance(value, Items)
            return fields and len(value) == len(shape) and all(map(_fits, shape, value))
        case range():
            return type(value) is int and value in shape
    return type(value) is shape


# A positive diff adds copies and a negative diff retracts them. On input, time zero asks the
# pump to use the epoch being assembled.
@dataclass(frozen=True)
class Update:
    key: Term
    value: Term = ()
    diff: int = 1
    time: int = 0


type Change = tuple[str, Update]


# Integers cross as unsigned words of one of these widths. The codes from 5 add a base. The ends
# of lists use the same codes from 5, without a base.
WIDTHS = {0: "B", 1: "q", 5: "B", 6: "H", 7: "I", 8: "Q"}
STRIDE = 2
CONSTANT = 9
INTEGER, PRODUCT, LIST, SUM = range(4)


class Image:
    """Read a server column using the breadth-first CORGIAR2 descriptors."""

    def __init__(self, data: bytes):
        self.data = data
        self.offset = 0

    def take(self, n: int, fmt: str = "Q") -> tuple[int, ...]:
        """Read n numbers. Zeros pad each run to a whole word."""
        end = self.offset + n * struct.calcsize(f"<{fmt}")
        padded = (end + 7) & ~7
        if padded > len(self.data):
            raise ValueError("frame cut short")
        if any(self.data[end:padded]):
            raise ValueError("nonzero padding")
        values = struct.unpack_from(f"<{n}{fmt}", self.data, self.offset)
        self.offset = padded
        return values

    def descriptor(self) -> tuple[int, int, int | None, int]:
        """The kind of a node, its argument, an extra number that some kinds have, and its child count."""
        kind, arg = self.take(2)
        if kind == INTEGER and (arg in WIDTHS or arg == CONSTANT):
            # The base of the integers.
            return kind, arg, self.take(1, "q")[0] if arg >= 5 else 0, 0
        if kind == PRODUCT:
            return kind, arg, None, arg
        if kind == LIST and arg == STRIDE:
            # The one length that every list has.
            return kind, arg, self.take(1)[0], 1
        if kind == LIST and arg >= 5 and arg in WIDTHS:
            return kind, arg, None, 1
        if kind == SUM and 1 <= arg <= LANES:
            # The one tag that every row has, or a tag for each row further on.
            constant = self.take(1)[0]
            if constant == 0:
                return kind, arg, None, arg
            if constant == 1 and (tag := self.take(1)[0]) < arg:
                return kind, arg, tag, arg
        raise ValueError("invalid column descriptor")

    def column(self, size: int, rows: int) -> list:
        end = self.offset + size
        if self.take(2) != (int.from_bytes(b"CORGIAR2", "little"), rows):
            raise ValueError("invalid column header")
        # A column can contain nested records, sums and variable-length lists. The descriptors
        # give their shape before any values arrive. Each child belongs to exactly one parent in
        # that shape. A sum describes every variant, including those that no row selects.
        nodes = []
        count = 1
        while len(nodes) < count:
            kind, arg, extra, children = self.descriptor()
            nodes.append((kind, arg, extra, range(count, count + children)))
            count += children

        # Tuple fields have one entry per parent. A list's child has one entry per item across
        # all parents. Each list ends where the next begins. A variant has one entry for each row
        # that selects it, in row order. The ends and tags of all nodes precede the integers.
        counts = [rows]
        ends: dict[int, Sequence[int]] = {}
        tags: dict[int, Sequence[int]] = {}
        for i, (kind, arg, extra, _) in enumerate(nodes):
            n = counts[i]
            if kind == PRODUCT:
                counts.extend([n] * arg)
            elif kind == LIST:
                ends[i] = self.take(n, WIDTHS[arg]) if extra is None else [extra * (j + 1) for j in range(n)]
                if list(ends[i]) != sorted(ends[i]):
                    raise ValueError("list ends out of order")
                counts.append(ends[i][-1] if n else 0)
            elif kind == SUM:
                tags[i] = self.take(n, "B") if extra is None else (extra,) * n
                chosen = Counter(tags[i])
                if any(tag >= arg for tag in chosen):
                    raise ValueError("unknown variant")
                counts.extend(chosen[lane] for lane in range(arg))
        columns: dict[int, Any] = {}
        for i, (kind, arg, extra, _) in enumerate(nodes):
            if kind == INTEGER:
                n, base = counts[i], extra or 0
                offsets = (0,) * n if arg == CONSTANT else self.take(n, WIDTHS[arg])
                if n and base + max(offsets) >= 2**63:
                    raise ValueError("integer out of range")
                columns[i] = [base + v for v in offsets] if base else offsets
        # A wrong size would shift every subsequent column, potentially pairing a valid key with
        # someone else's answer.
        if self.offset != end:
            raise ValueError("wrong column length")
        for i in reversed(range(count)):
            kind, arg, _, children = nodes[i]
            fields = [columns.pop(j) for j in children]
            if kind == PRODUCT:
                columns[i] = list(zip(*fields, strict=True)) if arg else [()] * counts[i]
            elif kind == LIST:
                spans = zip((0, *ends[i]), ends[i], strict=False)
                # The frame does not distinguish text from other integers. Every List(int) here is text.
                if nodes[children[0]][0] == INTEGER:
                    text = bytes(fields[0])
                    columns[i] = [text[a:b].decode() for a, b in spans]
                else:
                    columns[i] = [Items(fields[0][a:b]) for a, b in spans]
            elif kind == SUM:
                payloads = [iter(field) for field in fields]
                columns[i] = [Tagged(tag, next(payloads[tag])) for tag in tags[i]]
        return list(columns[0])


def updates(payload: bytes) -> Iterator[Update]:
    image = Image(payload)
    rows, lanes, ks, vs = image.take(4)
    # A peek can omit time. A tail carries one scalar epoch per change. The pump cannot order
    # changes with more than one time coordinate.
    if lanes not in (0, 1):
        raise ValueError("expected scalar time")
    # Every section has a stated size. Check them together before trusting any count.
    if len(payload) != 32 + ks + vs + 8 * rows * (1 + lanes):
        raise ValueError("wrong frame length")
    keys, vals = image.column(ks, rows), image.column(vs, rows)
    diffs = image.take(rows, "q")
    times = image.take(rows) if lanes else [0] * rows
    for row in zip(keys, vals, diffs, times, strict=True):
        yield Update(*row)
