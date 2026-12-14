"""Bound local notification buffering without deciding which jobs are eligible."""

import asyncio


class Dispatch:
    """Coalesce hints while preserving a wakeup racing the last idle read."""

    def __init__(self, workers: int):
        self.slots = asyncio.Semaphore(workers)
        self.limit = workers * 2
        self.ready: asyncio.Queue[str] = asyncio.Queue()
        self.queued: set[str] = set()
        self.active: set[str] = set()
        self.dirty: set[str] = set()
        self.room = asyncio.Event()
        self.room.set()

    def _enqueue(self, owner: str) -> None:
        self.queued.add(owner)
        self.ready.put_nowait(owner)
        if len(self.queued) >= self.limit:
            self.room.clear()

    async def hint(self, owner: str) -> None:
        # Only the subscription waits for space. A worker can always
        # return its own key, so the hard bound is limit plus workers.
        while not self.room.is_set():
            await self.room.wait()
        if owner in self.active:
            self.dirty.add(owner)
        elif owner not in self.queued:
            self._enqueue(owner)

    async def take(self) -> str:
        owner = await self.ready.get()
        self.queued.remove(owner)
        if len(self.queued) < self.limit:
            self.room.set()
        self.active.add(owner)
        return owner

    def finish(self, owner: str, revisit: bool) -> None:
        # No await between releasing ownership and returning a hint.
        # Lost sockets have no authority to declare their work finished.
        self.active.remove(owner)
        if revisit or owner in self.dirty:
            self._enqueue(owner)
        self.dirty.discard(owner)
        self.ready.task_done()
