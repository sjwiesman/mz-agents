"""Following engine views with SUBSCRIBE, and dispatching their rows as work.

A `Watcher` keeps a view's current contents in memory. Updates are applied
only once their timestamp is closed (a progress message passes it), so the
in-memory view is always a consistent snapshot at `frontier - 1`.

A `WorkQueue` hands each row of a watched view to a handler, at most once at a
time per row key. When the handler finishes, the queue records a logical time
after its writes, and does not offer that row again until the watcher's
frontier has passed it. Otherwise a row whose work just completed would be
dispatched again before the subscription caught up with the work's writes.
The queue looks only at the keys something happened to: a row appeared or
left, a handler finished, a backoff ended, or the frontier passed the time a
handler finished at, so the cost of a dispatch does not grow with the view.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Hashable
from typing import Any, LiteralString, Protocol

import psycopg

from mz_workflows.runtime.db import Database, logical_now

log = logging.getLogger("mz_workflows.runtime")


class Rows(Protocol):
    """What a WorkQueue follows: a Watcher, or anything with its `rows`, `listeners`, `frontier`,
    `changed`, `ready` and `snapshot`."""

    rows: Counter[tuple]
    listeners: list[Callable[[tuple, bool], None]]
    frontier: int
    changed: asyncio.Event
    ready: asyncio.Event

    def snapshot(self) -> list[tuple]: ...


class Watcher:
    """Follows `SUBSCRIBE (select)` on its own connection. `rows` counts each row's multiplicity at
    `frontier - 1`, and each of `listeners` is called with a row and True when it appears, False when it
    leaves. `run` raises when the subscription fails, for example when a deploy drops the view. It returns
    when the subscription completes, which a view that folds to a constant does at once: its rows never
    change again, so `frontier` becomes `COMPLETE`."""

    COMPLETE = 2**64 - 1

    def __init__(self, db: Database, name: str, select: LiteralString) -> None:
        self.db = db
        self.name = name
        self.select = select
        self.rows: Counter[tuple] = Counter()
        self.listeners: list[Callable[[tuple, bool], None]] = []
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
                            was = self.rows[row] > 0
                            self.rows[row] += d
                            if self.rows[row] <= 0:
                                del self.rows[row]
                            if was != (row in self.rows):
                                for listener in self.listeners:
                                    listener(row, not was)
                        else:
                            keep.append((t, d, row))
                    pending = keep
                    self.frontier = ts
                    self.ready.set()
                    self.changed.set()
            self.frontier = self.COMPLETE
            self.ready.set()
            self.changed.set()
        finally:
            await conn.close()

    def snapshot(self) -> list[tuple]:
        return list(self.rows)


class Park(Exception):
    """Raised by a handler for work this runtime must not retry, such as a request the endpoint refused as
    misconfigured. The work queue logs it as an error and leaves the row alone until the runtime restarts."""


class Waiting(Exception):
    """Raised by a handler that got no lease. The queue sets the row aside, neither in flight nor parked,
    in arrival order, and offers it again when the dispatcher reports free capacity of `kind` in `pool`."""

    def __init__(self, pool: str, kind: Hashable) -> None:
        super().__init__(f"waiting for a worker of {pool}")
        self.pool = pool
        self.kind = kind


class Capacity(Protocol):
    """What a WorkQueue asks of the dispatcher its handlers lease from."""

    listeners: list[Callable[[str, Any, int], None]]
    demands: list[Callable[[str, Any], float | None]]

    def connected(self, pool: str) -> bool: ...

    def room(self, pool: str, kind: Any) -> int: ...


class WorkQueue:
    """Dispatches the watcher's rows to `handler`, keyed by `key(row)`, at most `concurrency` at a time.

    A handler that raises is retried after an exponential backoff starting at `backoff` seconds, capped at a
    minute. A handler that raises Park is not retried by this queue. A handler that raises Waiting, having
    got no lease from `capacity`, is run again when `capacity` reports room for it, oldest first: its row
    holds no slot meanwhile, and `capacity` hears when the oldest of them began to wait. A row is
    dispatched again only while it is still in the view once the watcher has passed the logical time read
    after its handler finished, so a handler must leave its row's view or be safe to repeat.

    The logical time after a handler is read on a connection of `db`'s, or from `now` when given."""

    def __init__(
        self,
        name: str,
        watcher: Rows,
        key: Callable[[tuple], Hashable],
        handler: Callable[[tuple], Awaitable[Any]],
        *,
        db: Database | None = None,
        now: Callable[[], Awaitable[int]] | None = None,
        concurrency: int = 8,
        backoff: float = 2.0,
        capacity: Capacity | None = None,
    ) -> None:
        self.name = name
        self.watcher = watcher
        self.key = key
        self.handler = handler
        if now is None and db is None:
            raise ValueError(f"WorkQueue {name}: pass db= or now=")
        self.db = db
        self._own_clock = now is None
        self._now: Callable[[], Awaitable[int]] = now if now is not None else self._read_now
        self.backoff = backoff
        self._slots = asyncio.Semaphore(concurrency)
        self._in_flight: set[Hashable] = set()
        self._settled_until: dict[Hashable, int] = {}
        self._retry_at: dict[Hashable, float] = {}
        self._failures: dict[Hashable, int] = {}
        self._parked: set[Hashable] = set()
        self._tasks: set[asyncio.Task] = set()
        self._conn: psycopg.AsyncConnection | None = None
        self._rows: dict[Hashable, tuple] = {}  # The row in the view for each key.
        self._dirty: set[Hashable] = set()  # Keys to look at in the next dispatch.
        self._waiting: dict[Hashable, int] = {}  # Keys in the view whose handler's time the frontier must pass.
        self._seen_frontier = -1
        self.capacity = capacity
        self._awaiting: dict[tuple[str, Hashable], set[Hashable]] = {}  # Keys set aside, by (pool, kind).
        self._await_of: dict[Hashable, tuple[str, Hashable]] = {}
        self._arrived: dict[Hashable, float] = {}  # When each key first waited, to wake the oldest first.
        if capacity is not None:
            capacity.listeners.append(self.wake)
            capacity.demands.append(self.oldest)
        watcher.listeners.append(self._row_changed)
        for row in watcher.snapshot():
            self._row_changed(row, True)

    def _row_changed(self, row: tuple, present: bool) -> None:
        k = self.key(row)
        if present:
            self._rows[k] = row
        elif self._rows.get(k) == row:
            del self._rows[k]
        self._dirty.add(k)

    def busy(self) -> bool:
        """Whether a handler is running, or the view holds a row that is neither parked nor waiting for a
        pool with no connected worker."""
        return bool(self._in_flight) or any(k not in self._parked and not self._stalled(k) for k in self._rows)

    def _stalled(self, k: Hashable) -> bool:
        waits = self._await_of.get(k)
        return waits is not None and self.capacity is not None and not self.capacity.connected(waits[0])

    def waiting(self) -> dict[Hashable, str]:
        """The keys set aside for want of a lease, each with the pool it waits on."""
        return {k: pool for k, (pool, _) in self._await_of.items() if k in self._rows}

    def oldest(self, pool: str, kind: Hashable) -> float | None:
        """When the oldest key still set aside for `kind` in `pool` first waited, as `time.monotonic()`."""
        waiting = self._awaiting.get((pool, kind))
        return min((self._arrived.get(k, 0.0) for k in waiting or () if k in self._rows), default=None)

    def wake(self, pool: str, kind: Hashable, room: int) -> None:
        """Offers again the `room` oldest keys that wait for `kind` in `pool`."""
        waiting = self._awaiting.get((pool, kind))
        if not waiting:
            return
        for k in sorted(waiting, key=lambda k: self._arrived.get(k, 0.0))[:room]:
            self._unwait(k)
            self._wake(k)

    def _unwait(self, k: Hashable) -> None:
        waits = self._await_of.pop(k, None)
        if waits is not None:
            self._awaiting.get(waits, set()).discard(k)

    def _wait(self, k: Hashable, w: Waiting) -> None:
        self._unwait(k)
        if k not in self._arrived:
            self._arrived[k] = time.monotonic()
        self._await_of[k] = (w.pool, w.kind)
        self._awaiting.setdefault((w.pool, w.kind), set()).add(k)
        # Room that freed between the handler's try and now would otherwise never wake it.
        if self.capacity is not None and self.capacity.room(w.pool, w.kind) > 0:
            self._unwait(k)
            self._wake(k)

    async def _read_now(self) -> int:
        """The logical time, read on this queue's own connection."""
        assert self._conn is not None  # `run` opens it before any handler runs.
        return await logical_now(self._conn)

    async def run(self) -> None:
        if self._own_clock:
            assert self.db is not None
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
        frontier = self.watcher.frontier
        if frontier != self._seen_frontier:
            self._seen_frontier = frontier
            passed = [k for k, t in self._waiting.items() if t < frontier]
            for k in passed:
                del self._waiting[k]
            self._dirty.update(passed)
        dirty, self._dirty = self._dirty, set()
        for k in dirty:
            row = self._rows.get(k)
            if row is None:
                # The row left the view: forget its bookkeeping unless its handler still runs.
                if k not in self._in_flight:
                    for d in (self._settled_until, self._retry_at, self._failures, self._waiting, self._arrived):
                        d.pop(k, None)
                    self._unwait(k)
                continue
            if k in self._in_flight or k in self._parked:
                continue
            self._unwait(k)
            settled = self._settled_until.get(k, -1)
            if settled >= frontier:
                self._waiting[k] = settled
                continue
            retry = self._retry_at.get(k, 0)
            if retry > now:
                asyncio.get_running_loop().call_later(retry - now, self._wake, k)
                continue
            self._in_flight.add(k)
            task = asyncio.create_task(self._handle(k, row), name=f"{self.name}:{k}")
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    def _wake(self, k: Hashable) -> None:
        self._dirty.add(k)
        self.watcher.changed.set()

    async def _handle(self, k: Hashable, row: tuple) -> None:
        try:
            async with self._slots:
                await self.handler(row)
            self._failures.pop(k, None)
            self._retry_at.pop(k, None)
            self._arrived.pop(k, None)
        except Waiting as w:
            self._in_flight.discard(k)
            self._wait(k, w)
            return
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
            self._settled_until[k] = await self._now()
        except asyncio.CancelledError:
            self._in_flight.discard(k)
            raise
        except Exception:
            log.exception("%s: could not read the logical time after %s", self.name, k)
        self._in_flight.discard(k)
        self._wake(k)
