"""The ordered log of everything that reaches the engine from outside.

The engine is a function of its program and this log. Whatever happens in the world becomes
one entry first, and the engine reacts to the entry. The same log therefore gives the same frames and the
same mirror rows, on any machine and with any number of dataflow threads.

One JSON array per line:

    ["Boot", 3, "4f1c...", 2, 30.0]
    ["Cut", 1800000000000, [["builds", ["9c2e...", ""], "CgZxdW90...", 1, 0], ["active", ["9c2e...", ""], [], 1, 0]]]
    ["Cut", 1800000000100, [["rows", ["app.orders", "A17"], "{\\"boxes\\":3}", 1, 0]]]
    ["Connected", 1, 1]
    ["Received", 1, "CAUS..."]
    ["Fenced", 1, 1800000000040]
    ["Disconnected", 1]
    ["Gone", 1]

The entries hold application rows and provider answers. Treat the file like the database.
"""

import base64
import json
import logging
from collections.abc import Callable, Iterator
from dataclasses import astuple, dataclass
from pathlib import Path
from typing import Any

from .bridge import Cut
from .codec import Items, Term, Update

log = logging.getLogger(__name__)
FORMAT = 5


@dataclass(frozen=True)
class Boot:
    """The first entry. session is the only random value that the runtime ever uses."""

    session: str
    # The most workers of one build, and how many seconds a run may take.
    workers: int
    timeout: float


@dataclass(frozen=True)
class Connected:
    """A worker process has opened a worker. The next entry of this worker is its hello."""

    peer: int
    process: int


@dataclass(frozen=True)
class Received:
    peer: int
    data: bytes


@dataclass(frozen=True)
class Disconnected:
    """The process has ended this worker, and goes on."""

    peer: int


@dataclass(frozen=True)
class Gone:
    """The connection of a process is lost, and with it every worker that it still had."""

    process: int


@dataclass(frozen=True)
class Fenced:
    """Materialize was at this time after the engine had asked for the given number of fences."""

    through: int
    time: int


@dataclass(frozen=True)
class Idle:
    """Somebody wants to know when nothing is left to do."""

    token: int


type Entry = Boot | Cut | Connected | Received | Disconnected | Gone | Fenced | Idle
KINDS = {kind.__name__: kind for kind in (Boot, Connected, Received, Disconnected, Gone, Fenced, Idle)}


def _plain(value: Term) -> Term:
    # A list has another DDIR rendering than a tuple, and JSON cannot tell them apart.
    if isinstance(value, Items):
        raise ValueError("a cut cannot hold a list")
    return tuple(map(_plain, value)) if isinstance(value, tuple) else value


def _term(value: Any) -> Term:
    return tuple(map(_term, value)) if isinstance(value, list) else value


def encode(entry: Entry) -> str:
    fields: tuple[Any, ...]
    match entry:
        case Cut(time, rows):
            fields = time, [(name, _plain(r.key), _plain(r.value), r.diff, r.time) for name, r in rows]
        case Boot():
            fields = FORMAT, *astuple(entry)
        case Received(peer, data):
            fields = peer, base64.b64encode(data).decode()
        case _:
            fields = astuple(entry)
    return json.dumps([type(entry).__name__, *fields], separators=(",", ":"))


def decode(line: str) -> Entry:
    kind, *fields = json.loads(line)
    match kind:
        case "Cut":
            time, rows = fields
            return Cut(time, [(name, Update(_term(k), _term(v), diff, at)) for name, k, v, diff, at in rows])
        case "Boot":
            version, *fields = fields
            if version != FORMAT:
                raise ValueError(f"journal format {version} is not supported")
            return Boot(*fields)
        case "Received":
            return Received(fields[0], base64.b64decode(fields[1]))
        case _:
            return KINDS[kind](*fields)


def read(path: Path) -> Iterator[Entry]:
    with path.open(encoding="utf-8") as lines:
        for line in lines:
            # A process that was killed can leave half a line at the end.
            if line.endswith("\n"):
                yield decode(line)


def writer(path: Path, limit: int) -> Callable[[Entry], None]:
    """Record entries until the file has limit bytes. Any prefix of a log can be replayed, but no suffix can."""
    # Only the owner may read it, and an earlier recording is never overwritten.
    path.touch(mode=0o600, exist_ok=False)
    file = path.open("w", encoding="utf-8")
    size = 0

    def write(entry: Entry):
        nonlocal size
        if file.closed:
            return
        line = encode(entry) + "\n"
        size += len(line)
        if size > limit:
            log.warning("The journal %s reached its limit and stops here. The runtime continues.", path)
            file.close()
            return
        file.write(line)
        file.flush()

    return write
