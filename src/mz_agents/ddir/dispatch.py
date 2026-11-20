"""A work queue for the ddir runtime that dispatches from a mirror's changes instead of rescanning it.

`WorkQueue` walks its whole view on every tick and every half second, and starts a task for every row it may
run, each of which then waits for a free slot. With a backlog, each scan costs time in proportion to the view.
`DeltaQueue` keeps the view by key from the rows the mirror reports entering and leaving, keeps a queue of the
keys that may be ready, and starts a handler only when a slot is free. A key whose handler finished is offered
again once the frontier passes the time read after it, and a key that failed once its backoff ends."""

from __future__ import annotations

import asyncio
import heapq
import time
from collections import deque
from collections.abc import Awaitable, Callable, Hashable
from typing import Any

from mz_agents.ddir.engine import Mirror
from mz_agents.runtime.watch import WorkQueue


class DeltaQueue(WorkQueue):
    """A `WorkQueue` over a `Mirror`, with the same handler, key, retry and park rules."""

    def __init__(
        self,
        name: str,
        mirror: Mirror,
        key: Callable[[tuple], Hashable],
        handler: Callable[[tuple], Awaitable[Any]],
        *,
        now: Callable[[], Awaitable[int]],
        concurrency: int = 8,
        backoff: float = 2.0,
    ) -> None:
        super().__init__(name, mirror, key, handler, now=now, concurrency=concurrency, backoff=backoff)  # type: ignore[arg-type]
        self._limit = concurrency
        self._view: dict[Hashable, tuple] = {}  # The view's rows, by key.
        self._ready: deque[Hashable] = deque()  # Keys that may be ready, oldest first.
        self._queued: set[Hashable] = set()
        self._held: list[tuple[int, Hashable]] = []  # (settled until, key), offered again once the frontier passes.
        self._wake = asyncio.Event()
        mirror.listeners.append(self._changes)

    def _offer(self, k: Hashable) -> None:
        if k not in self._queued:
            self._queued.add(k)
            self._ready.append(k)

    def _changes(self, added: list[tuple], removed: list[tuple], frontier: int) -> None:
        for row in removed:
            k = self.key(row)
            if self._view.get(k) == row:
                del self._view[k]
                if k not in self._in_flight:
                    for d in (self._settled_until, self._retry_at, self._failures):
                        d.pop(k, None)
        for row in added:
            k = self.key(row)
            self._view[k] = row
            self._offer(k)
        while self._held and self._held[0][0] < frontier:
            self._offer(heapq.heappop(self._held)[1])
        self._wake.set()

    async def run(self) -> None:
        await self.watcher.ready.wait()
        for row in self.watcher.snapshot():
            k = self.key(row)
            self._view.setdefault(k, row)
            self._offer(k)
        try:
            while True:
                await self._wake.wait()
                self._wake.clear()
                self._dispatch()
        finally:
            for t in self._tasks:
                t.cancel()

    def _dispatch(self) -> None:
        now = time.monotonic()
        while self._ready and len(self._in_flight) < self._limit:
            k = self._ready.popleft()
            self._queued.discard(k)
            row = self._view.get(k)
            if row is None or k in self._in_flight or k in self._parked:
                continue
            settled = self._settled_until.get(k, -1)
            if settled >= self.watcher.frontier:
                heapq.heappush(self._held, (settled, k))
                continue
            retry = self._retry_at.get(k, 0)
            if retry > now:
                asyncio.get_running_loop().call_later(retry - now, self._retry, k)
                continue
            self._in_flight.add(k)
            task = asyncio.create_task(self._handle(k, row), name=f"{self.name}:{k}")
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    def _retry(self, k: Hashable) -> None:
        self._offer(k)
        self._wake.set()

    async def _handle(self, k: Hashable, row: tuple) -> None:
        await super()._handle(k, row)
        if k in self._view:
            self._offer(k)
        self._wake.set()
