"""Run a journal again, without Materialize, workers or providers."""

import hashlib
from collections import defaultdict, deque
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .engine import INPUTS, PROGRAM, Effect, Engine, Tell
from .journal import Boot, Told, read
from .messages import Message
from .server import server
from .shard import Shard


async def replay(path: Path, see: Callable[[Effect, int | None], None], dataflow_workers: int = 1):
    """Pass every effect of the recorded session to see. An error that stopped the session is raised again."""
    entries = read(path)
    _, boot = next(entries, (None, None))
    if not isinstance(boot, Boot):
        raise ValueError("a journal starts with Boot")
    # What waits between each sender and receiver.
    messages: dict[tuple[int | None, int | None], deque[Message]] = defaultdict(deque)

    def emitter(sender: int | None):
        async def emit(effect: Effect):
            if isinstance(effect, Tell):
                messages[sender, effect.to].append(effect.message)
            else:
                see(effect, sender)

        return emit

    async with server(PROGRAM, INPUTS, dataflow_workers) as db:
        engine = Engine(db, boot.session, boot.workers, boot.timeout, boot.ahead, boot.shards, emitter(None))
        parts: dict[int | None, Engine | Shard] = {None: engine}
        for i in range(boot.shards):
            parts[i] = Shard(db, boot.session, i, boot.shards, True, emitter(i))
        for part in parts.values():
            await part.start()
        for to, entry in entries:
            if isinstance(entry, Told):
                entry = Told(entry.sender, messages[entry.sender, to].popleft())
            await parts[to].step(entry)


class Fingerprint:
    """The identity of a run. Equal fingerprints mean the same frames and the same mirror rows in the same order.

    The order between the engine and its shards does not count, because nothing decides it.
    """

    def __init__(self):
        self.hashes: dict[int | None, Any] = defaultdict(hashlib.sha256)
        self.effects = 0

    def see(self, effect: Effect, sender: int | None):
        self.effects += 1
        self.hashes[sender].update(repr(effect).encode() + b"\n")

    def __str__(self):
        parts = " ".join(self.hashes[sender].hexdigest() for sender in sorted(self.hashes, key=str))
        return f"{self.effects} effects {hashlib.sha256(parts.encode()).hexdigest()}"
