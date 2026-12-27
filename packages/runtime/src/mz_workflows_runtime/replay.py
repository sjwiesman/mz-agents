"""Run a journal again, without Materialize, workers or providers."""

import hashlib
from collections.abc import Callable
from pathlib import Path

from .engine import INPUTS, Effect, Engine, program
from .journal import Boot, read
from .registry import load
from .server import server


async def replay(path: Path, see: Callable[[Effect], None], dataflow_workers: int = 1):
    """Pass every effect of the recorded session to see. An error that stopped the session is raised again."""
    entries = read(path)
    boot = next(entries, None)
    if not isinstance(boot, Boot):
        raise ValueError("a journal starts with Boot")

    async def emit(effect: Effect):
        see(effect)

    async with server(program(boot.workers), INPUTS, dataflow_workers) as db:
        engine = Engine(db, load(boot.artifact), boot.session, boot.workers, boot.timeout, emit)
        await engine.start()
        for entry in entries:
            await engine.step(entry)


class Fingerprint:
    """The identity of a run. Equal fingerprints mean the same frames and the same mirror rows in the same order."""

    def __init__(self):
        self.hash = hashlib.sha256()
        self.effects = 0

    def see(self, effect: Effect):
        self.effects += 1
        self.hash.update(repr(effect).encode() + b"\n")

    def __str__(self):
        return f"{self.effects} effects {self.hash.hexdigest()}"
