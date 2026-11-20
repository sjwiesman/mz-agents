"""Names and values as the integers the ddir engine compares, and the server's text syntax for rows.

The engine program holds no text and no JSON. Every name (workflow, case ID, key, fingerprint, effect ID,
scope) is the 62-bit hash of its text, and every JSON value the hash of its canonical form, so the engine
compares both by integer equality. 0 is never a hash: it stands for SQL NULL wherever a column may be empty.
`Names` keeps the text of every hash this process minted, to turn rows the engine sends back into text.

A row is written and read in the server's syntax: an integer, `tuple(a,b)`, `list(a,b)` or
`inject(lane,payload)`. Python tuples are tuples and lists are lists.
"""

from __future__ import annotations

import hashlib
import re
import threading
from typing import Any

from mz_agents.protocol import wire
from mz_agents.protocol.canonical import canonical

NULL = 0


def h(text: str) -> int:
    """The engine's integer for a name: 62 bits of its BLAKE2b hash, never 0."""
    n = int.from_bytes(hashlib.blake2b(text.encode(), digest_size=8).digest(), "big") >> 2
    return n or 1


def value_text(value: Any) -> str:
    """The canonical text of a JSON value, whose hash is the value's integer: equal values, whatever their
    key order, have equal text."""
    return canonical(value)


class Names:
    """The text of every name and value hashed through it. Thread-safe."""

    def __init__(self) -> None:
        self._text: dict[int, str] = {}
        self._values: dict[int, str] = {}  # Value hash -> the value as wire JSON text.
        self._lock = threading.Lock()

    def name(self, text: str) -> int:
        n = h(text)
        with self._lock:
            self._text.setdefault(n, text)
        return n

    def opt(self, text: str | None) -> int:
        return NULL if text is None else self.name(text)

    def value(self, value: Any) -> int:
        """The integer of a JSON value, remembering the value's wire text."""
        n = h("v:" + value_text(value))
        with self._lock:
            if n not in self._values:
                self._values[n] = wire.dumps(value)
        return n

    def value_of_text(self, text: str) -> int:
        """The integer of a JSON value given as wire text."""
        return self.value(wire.loads(text))

    def text(self, n: int) -> str:
        """The text of a name hashed here. Raises KeyError for one this process never hashed."""
        return self._text[n]

    def text_or_none(self, n: int) -> str | None:
        return None if n == NULL else self._text[n]

    def known(self, n: int) -> bool:
        """Whether `n` is the integer of a value hashed here."""
        return n in self._values

    def wire(self, n: int) -> str:
        """The wire JSON text of a value hashed here."""
        return self._values[n]


# The server's text syntax.


def encode(value: Any) -> str:
    """A Python row in the server's syntax. Bools are integers."""
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, tuple):
        return "tuple(" + ",".join(encode(v) for v in value) + ")"
    if isinstance(value, list):
        return "list(" + ",".join(encode(v) for v in value) + ")"
    raise TypeError(f"no ddir encoding for {value!r}")


class _Parser:
    def __init__(self, text: str) -> None:
        self.text = text
        self.pos = 0

    def value(self) -> Any:
        t = self.text
        for word, kind in (("tuple(", tuple), ("list(", list)):
            if t.startswith(word, self.pos):
                self.pos += len(word)
                items = self._items()
                return tuple(items) if kind is tuple else items
        if t.startswith("inject(", self.pos):
            self.pos += len("inject(")
            lane, payload = self._items()
            return ("inject", lane, payload)
        start = self.pos
        while self.pos < len(t) and (t[self.pos].isdigit() or t[self.pos] in "-+.eE"):
            self.pos += 1
        word = t[start : self.pos]
        if not word:
            raise ValueError(f"cannot read a ddir value at {t[start:]!r}")
        return float(word) if any(c in word for c in ".eE") else int(word)

    def _items(self) -> list[Any]:
        items: list[Any] = []
        if self.text[self.pos] == ")":
            self.pos += 1
            return items
        while True:
            items.append(self.value())
            c = self.text[self.pos]
            self.pos += 1
            if c == ")":
                return items
            if c != ",":
                raise ValueError(f"expected , or ) in {self.text!r} at {self.pos}")


def decode(text: str) -> Any:
    """A value in the server's syntax. A bare comma list (`1,2`) is a tuple."""
    p = _Parser(text)
    first = p.value()
    if p.pos == len(text):
        return first
    items = [first]
    while p.pos < len(text) and text[p.pos] == ",":
        p.pos += 1
        items.append(p.value())
    return tuple(items)


def parse_row(rest: str) -> tuple[Any, Any, int | None, int]:
    """A `data` line's `<key> [val=<v>] [time=<t>] [diff=<d>]` as (key, val, time, diff). A missing value is
    the unit tuple."""
    parts = rest.split(" ")
    key = decode(parts[0]) if parts[0] not in ("", "_") else ()
    val: Any = ()
    time: int | None = None
    diff = 1
    for part in parts[1:]:
        name, _, v = part.partition("=")
        if name == "val":
            val = decode(v)
        elif name == "time":
            time = int(v)
        elif name == "diff":
            diff = int(v)
    return key, val, time, diff


_INT = re.compile(r"-?\d+")


def parse_flat(rest: str) -> tuple[tuple[int, ...], tuple[int, ...], int, int]:
    """A `data` line of a row of integers, nested tuples flattened, as (key, val, time, diff). Every output
    of the engine program is such a row, and this reads it without building the nesting."""
    parts = rest.split(" ")
    key = tuple(int(x) for x in _INT.findall(parts[0])) if parts[0] not in ("", "_") else ()
    val: tuple[int, ...] = ()
    at, diff = 0, 1
    for part in parts[1:]:
        if part.startswith("val="):
            val = tuple(int(x) for x in _INT.findall(part[4:]))
        elif part.startswith("time="):
            at = int(part[5:])
        elif part.startswith("diff="):
            diff = int(part[5:])
    return key, val, at, diff
