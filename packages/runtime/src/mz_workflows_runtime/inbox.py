"""The queue in front of the engine or of a shard. Its order is the only order that this one sees."""

import asyncio
from collections.abc import Callable
from typing import Protocol

from .journal import Entry, Flush, Received


class Part(Protocol):
    """The engine, or a shard."""

    @property
    def due(self) -> bool: ...

    @property
    def full(self) -> bool: ...

    async def start(self) -> None: ...

    async def steps(self, entries: list[Received]) -> None: ...

    async def step(self, entry: Entry) -> None: ...


class Inbox:
    """The one place where an order is chosen."""

    def __init__(self):
        self.entries: asyncio.Queue[tuple[Entry, asyncio.Future[bool] | None]] = asyncio.Queue()
        self.offers: set[asyncio.Future[bool]] = set()
        self.open = True

    def put(self, entry: Entry):
        """Add an entry whose number the engine itself bounds, such as the answer to a fence."""
        self.entries.put_nowait((entry, None))

    async def offer(self, entry: Entry) -> bool:
        """Add an entry and wait until the engine is done with it, so a fast sender cannot fill the queue."""
        if not self.open:
            return False
        done = asyncio.get_running_loop().create_future()
        self.offers.add(done)
        self.entries.put_nowait((entry, done))
        try:
            return await done
        finally:
            self.offers.discard(done)

    def close(self):
        self.open = False
        for offer in self.offers:
            if not offer.done():
                offer.set_result(False)

    async def drive(self, engine: Part, record: Callable[[Entry], None] | None):
        try:
            await engine.start()
            following = None
            while True:
                run = [following or await self.entries.get()]
                following = None
                peers = set()
                while isinstance(entry := run[-1][0], Received) and entry.peer not in peers:
                    peers.add(entry.peer)
                    if self.entries.empty():
                        break
                    run.append(self.entries.get_nowait())
                else:
                    if len(run) > 1:
                        following = run.pop()
                entries = [entry for entry, _ in run]
                if record is not None:
                    # Entries that stop the engine are the last ones in the journal.
                    for entry in entries:
                        record(entry)
                frames = [entry for entry in entries if isinstance(entry, Received)]
                if frames:
                    await engine.steps(frames)
                else:
                    await engine.step(entries[0])
                for _, done in run:
                    if done is not None and not done.done():
                        done.set_result(True)
                # Each batch costs the engine a fence, so the replies of entries that already wait go together.
                if engine.full or (engine.due and following is None and self.entries.empty()):
                    if record is not None:
                        record(Flush())
                    await engine.step(Flush())
        finally:
            self.close()
