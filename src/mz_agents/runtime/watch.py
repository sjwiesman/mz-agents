"""Following engine views with SUBSCRIBE, and dispatching their rows as work.

A `Watcher` keeps a view's current contents in memory. Updates are applied
only once their timestamp is closed (a progress message passes it), so the
in-memory view is always a consistent snapshot at `frontier - 1`.

A `WorkQueue` hands each row of a watched view to a handler, at most once at a
time per row key. When the handler finishes, the queue records a logical time
after its writes, and does not offer that row again until the watcher's
frontier has passed it. Otherwise a row whose work just completed would be
dispatched again before the subscription caught up with the work's writes.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Hashable
from typing import Any

from mz_agents.runtime.db import Database

log = logging.getLogger("mz_agents.runtime")


class Watcher:
    """Follows `SUBSCRIBE (select)` on its own connection. `rows` counts each row's multiplicity at
    `frontier - 1`. `run` returns or raises when the subscription ends, for example when a deploy drops the
    view."""

    def __init__(self, db: Database, name: str, select: str) -> None:
        self.db = db
        self.name = name
        self.select = select
        self.rows: Counter[tuple] = Counter()
        self.frontier = 0
        self.changed = asyncio.Event()
        self.ready = asyncio.Event()  # The initial snapshot has been applied.

    async def run(self) -> None:
        conn = await self.db.connect()
        pending: list[tuple[int, int, tuple]] = []
        try:
            async with conn.cursor() as cur:
                async for r in cur.stream(f"SUBSCRIBE ({self.select}) WITH (PROGRESS)"):
                    ts, progressed, diff = int(str(r[0])), r[1], r[2]
                    if not progressed:
                        pending.append((ts, diff, tuple(r[3:])))
                        continue
                    if ts <= self.frontier:
                        continue
                    keep = []
                    for t, d, row in pending:
                        if t < ts:
                            self.rows[row] += d
                            if self.rows[row] <= 0:
                                del self.rows[row]
                        else:
                            keep.append((t, d, row))
                    pending = keep
                    self.frontier = ts
                    self.ready.set()
                    self.changed.set()
        finally:
            await conn.close()

    def snapshot(self) -> list[tuple]:
        return list(self.rows)


class Park(Exception):
    """Raised by a handler for work this runtime must not retry, such as a request the endpoint refused as
    misconfigured. The work queue logs it as an error and leaves the row alone until the runtime restarts."""


class WorkQueue:
    """Dispatches the watcher's rows to `handler`, keyed by `key(row)`, at most `concurrency` at a time.

    A handler that raises is retried after an exponential backoff starting at `backoff` seconds, capped at a
    minute. A handler that raises Park is not retried by this queue. A row is dispatched again only while
    it is still in the view once the watcher has passed the logical time read after its handler finished,
    so a handler must leave its row's view or be safe to repeat.

    The logical time after a handler is read on a connection of `db`'s, or from `now` when given. The
    watcher is anything with a Watcher's `rows`, `frontier`, `changed`, `ready` and `snapshot`."""

    def __init__(
        self,
        name: str,
        watcher: Watcher,
        key: Callable[[tuple], Hashable],
        handler: Callable[[tuple], Awaitable[Any]],
        *,
        db: Database | None = None,
        now: Callable[[], Awaitable[int]] | None = None,
        concurrency: int = 8,
        backoff: float = 2.0,
    ) -> None:
        self.name = name
        self.watcher = watcher
        self.key = key
        self.handler = handler
        self.db = db
        self._now = now
        self.backoff = backoff
        self._slots = asyncio.Semaphore(concurrency)
        self._in_flight: set[Hashable] = set()
        self._settled_until: dict[Hashable, int] = {}
        self._retry_at: dict[Hashable, float] = {}
        self._failures: dict[Hashable, int] = {}
        self._parked: set[Hashable] = set()
        self._tasks: set[asyncio.Task] = set()
        self._conn = None

    def busy(self) -> bool:
        """Whether a handler is running, or the view holds a row that is not parked."""
        return bool(self._in_flight) or any(self.key(r) not in self._parked for r in self.watcher.rows)

    async def run(self) -> None:
        if self._now is None:
            self._conn = await self.db.connect()
        try:
            await self.watcher.ready.wait()
            while True:
                try:
                    await asyncio.wait_for(self.watcher.changed.wait(), timeout=0.5)
                except TimeoutError:
                    pass
                self.watcher.changed.clear()
                self._dispatch()
        finally:
            for t in self._tasks:
                t.cancel()
            if self._conn is not None:
                await self._conn.close()

    def _dispatch(self) -> None:
        now = time.monotonic()
        live = set()
        for row in self.watcher.snapshot():
            k = self.key(row)
            live.add(k)
            if k in self._in_flight or k in self._parked:
                continue
            if self._settled_until.get(k, -1) >= self.watcher.frontier:
                continue
            if self._retry_at.get(k, 0) > now:
                continue
            self._in_flight.add(k)
            task = asyncio.create_task(self._handle(k, row), name=f"{self.name}:{k}")
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        # Forget bookkeeping for rows that left the view.
        for d in (self._settled_until, self._retry_at, self._failures):
            for k in [k for k in d if k not in live and k not in self._in_flight]:
                del d[k]

    async def _handle(self, k: Hashable, row: tuple) -> None:
        try:
            async with self._slots:
                await self.handler(row)
            self._failures.pop(k, None)
            self._retry_at.pop(k, None)
        except asyncio.CancelledError:
            self._in_flight.discard(k)  # Shutting down: no bookkeeping on a closing connection.
            raise
        except Park as e:
            self._parked.add(k)
            log.error("%s: %s parked until the runtime restarts: %s", self.name, k, e)
        except Exception:  # one row's failure must not stop the loop
            n = self._failures.get(k, 0) + 1
            self._failures[k] = n
            delay = min(self.backoff * 2 ** (n - 1), 60.0)
            self._retry_at[k] = time.monotonic() + delay
            log.exception("%s: %s failed (attempt %d); retrying in %.1fs", self.name, k, n, delay)
        try:
            self._settled_until[k] = await (self._now() if self._now else self.db.now(self._conn))
        except asyncio.CancelledError:
            self._in_flight.discard(k)
            raise
        except Exception:
            log.exception("%s: could not read the logical time after %s", self.name, k)
        self._in_flight.discard(k)
        self.watcher.changed.set()
