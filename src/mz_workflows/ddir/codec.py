"""Names and values as the integers the ddir engine compares.

The engine program holds no text and no JSON. Every name (workflow, case ID, key, fingerprint, effect ID,
scope) is the 62-bit hash of its text, and every JSON value the hash of its canonical form, so the engine
compares both by integer equality. 0 is never a hash: it stands for SQL NULL wherever a column may be empty.
`Names` keeps the text of every hash this process minted, to turn rows the engine sends back into text.

Rows travel to and from the server as binary frames (see `frames`).
"""

from __future__ import annotations

import hashlib
import threading
from typing import Any

from mz_workflows.protocol import wire
from mz_workflows.protocol.canonical import canonical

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
        self._points: dict[int, tuple[str, int, int]] = {}  # Checkpoint value hash -> (status, index, sealed value).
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
            if n not in self._values and n not in self._points:
                self._values[n] = wire.dumps(value)
        return n

    def checkpoint(self, status: str, index: int, sealed: int) -> int:
        """The integer of the `checkpoint:` value of iteration `index` with `status`, whose `sealed:` value
        (`{"status": "done", "output": ..., "input": ...}`) is the value `sealed` hashed here. Only the three
        parts are kept: `wire` renders the value from them when asked."""
        n = h("v:" + value_text(self._point(status, index, sealed)))
        with self._lock:
            if n not in self._values:
                self._points.setdefault(n, (status, index, sealed))
        return n

    def _point(self, status: str, index: int, sealed: int) -> dict[str, Any]:
        base = wire.loads(self._values[sealed])
        return {"status": status, "index": index, "output": base["output"], "input": base["input"]}

    def value_of_text(self, text: str) -> int:
        """The integer of a JSON value given as wire text."""
        return self.value(wire.loads(text))

    def text(self, n: int) -> str:
        """The text of a name hashed here. Raises KeyError for one this process never hashed."""
        return self._text[n]

    def text_or_none(self, n: int) -> str | None:
        return None if n == NULL else self._text[n]

    def wire(self, n: int) -> str:
        """The wire JSON text of a value hashed here."""
        text = self._values.get(n)
        return text if text is not None else wire.dumps(self._point(*self._points[n]))
