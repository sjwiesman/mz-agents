"""The queue in front of the engine. Its order is the only order there is."""

import asyncio
from collections.abc import Callable

from .engine import Engine
from .journal import Entry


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

    async def drive(self, engine: Engine, record: Callable[[Entry], None] | None):
        try:
            await engine.start()
            while True:
                entry, done = await self.entries.get()
                if record is not None:
                    # An entry that stops the engine is the last one in the journal.
                    record(entry)
                await engine.step(entry)
                if done is not None and not done.done():
                    done.set_result(True)
        finally:
            self.close()
