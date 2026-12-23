"""DDIR terms and the subset of Corgi frames used by the workflow engine."""

import struct
from collections.abc import Iterator
from dataclasses import dataclass
from itertools import pairwise

# DDIR commands and binary replies share this vocabulary. Struct fields cross in declaration
# order. Text and JSON cross as UTF-8 bytes so equality includes the exact encoding the worker
# relied on.
type Term = int | str | tuple[Term, ...]


def term(value: Term) -> str:
    match value:
        case int() if type(value) is int and -(2**63) <= value < 2**63:
            return str(value)
        case str():
            return "list(" + ",".join(map(str, value.encode())) + ")"
        case tuple():
            return "tuple(" + ",".join(map(term, value)) + ")"
        case _:
            raise ValueError(f"not a DDIR term: {value!r}")


# A positive diff adds copies and a negative diff retracts them. On input, time zero asks the
# pump to use the epoch being assembled.
@dataclass(frozen=True)
class Update:
    key: Term
    value: Term = ()
    diff: int = 1
    time: int = 0


type Change = tuple[str, Update]

# Integer lanes hold unsigned offsets at the narrowest width that fits. Code 0 is a plain byte
# and code 1 a plain word.
WIDTHS = {0: "B", 1: "Q", 5: "B", 6: "H", 7: "I", 8: "Q"}


class Image:
    """Read a server column using the breadth-first CORGIAR2 descriptors."""

    def __init__(self, data: bytes):
        self.data = data
        self.offset = 0

    def take(self, n: int, fmt: str = "Q") -> tuple:
        values = struct.unpack_from(f"<{n}{fmt}", self.data, self.offset)
        # Every lane is padded to a whole word.
        size = n * struct.calcsize(f"<{fmt}")
        self.offset += size + (-size % 8)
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
            # An integer leaf can name the base of its offsets. A list whose rows all have the
            # same length states it once.
            extra = 0
            if kind == 0 and arg in (5, 6, 7, 8, 9):
                (extra,) = self.take(1, "q")
            elif kind == 2 and arg == 2:
                (extra,) = self.take(1)
            children = (0, arg, 1)[kind]
            nodes.append((kind, arg, extra, range(count, count + children)))
            count += children

        # Tuple fields have one entry per parent. A list's child has one entry per item across
        # all parents. Each list row records where it ends in the child, so the difference from the
        # previous end tells us how many bytes belong to each UTF-8 value.
        counts = [rows]
        lengths = {}
        for i, (kind, arg, extra, _) in enumerate(nodes):
            n = counts[i]
            if kind == 1:
                counts.extend([n] * arg)
            elif kind == 2:
                if arg == 2:
                    lengths[i] = [extra] * n
                elif arg in (5, 6, 7, 8):
                    ends = self.take(n, WIDTHS[arg])
                    lengths[i] = [end - start for start, end in pairwise((0, *ends))]
                else:
                    raise ValueError("unknown list encoding")
                counts.append(sum(lengths[i]))
        columns = {}
        for i, (kind, arg, extra, _) in enumerate(nodes):
            n = counts[i]
            if kind == 0:
                if arg == 9:
                    columns[i] = [extra] * n
                elif arg in WIDTHS:
                    columns[i] = [extra + x for x in self.take(n, WIDTHS[arg])]
                else:
                    raise ValueError("expected integer leaf")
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
                items = iter(fields[0])
                columns[i] = [bytes(next(items) for _ in range(n)).decode() for n in lengths[i]]
        return list(columns[0])


def updates(payload: bytes) -> Iterator[Update]:
    image = Image(payload)
    rows, lanes, ks, vs = image.take(4)
    # A peek can omit time. A tail carries one scalar epoch per change. The pump cannot order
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
