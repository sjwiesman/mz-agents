"""The ddir engine as the runtime sees it: writes committed in epochs, and in-memory mirrors of the
program's outputs.

Time. The server's time is an epoch, and the runtime alone moves it. Epoch `e` stands for the logical time
`origin + e * epoch_ms` milliseconds. A tick is one request: the writes waiting, fed at the open epoch,
then a seal of every input of the program to the wall clock's epoch, then a `spin`. A tick never closes an
epoch before the wall clock has passed it, so logical time trails the wall clock as `mz_now()` does, and
it seals past every epoch it closes at once, at the cost of one. A write waits for the tick that carries
it, which is sent as soon as the open epoch's time has passed, so it is committed about one epoch and one
round trip after it is made. With nothing written, no tick is sent until the earliest deadline the program
reports (`next_deadline`) or a `sync`. A deadline `t` is delayed to the first epoch at or after it, so a
row with `mz_now() >= t` appears with the first snapshot whose time is at least `t`.

Reads. Each output the runtime reads is followed with `tail` into a `Mirror`, which applies the changes
before an epoch once a tick closes it, so a mirror is always a consistent snapshot as of `frontier - 1`.
A `spin` returns after every tail has sent the changes before the frontier it waited for, so on the one
connection a tail's rows arrive before the answer of the tick that closed their epoch.
`CurrentMirror` keeps recent history of `current`, so an invocation reads every key at one snapshot
however many rounds it takes, as a held read transaction does.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import re
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from importlib.resources import files
from typing import Any

from mz_agents.ddir import frames
from mz_agents.ddir.codec import NULL, Names
from mz_agents.ddir.server import Connection

log = logging.getLogger("mz_agents.ddir")

PROGRAM = "e"
PRUNE_EVERY = 64  # Ticks between prunings of `current`'s history, and between trims of the outputs.
CASE_SCOPE = ""  # The scope of a case seal.
SUPERSEDED = {"state": "superseded", "result": None, "error": None}
TIMED_OUT = {"timed_out": True}

# Outputs every runtime follows.


def program(names: Names) -> str:
    """The engine program with its constants filled in."""
    text = files("mz_agents.ddir").joinpath("engine.ddp").read_text()
    return (
        text.replace("@CASE@", str(names.name(CASE_SCOPE)))
        .replace("@SUPERSEDED@", str(names.value(SUPERSEDED)))
        .replace("@TIMED_OUT@", str(names.value(TIMED_OUT)))
        .replace("@STAR@", str(names.name("*")))
        .replace("@FALSE@", str(names.value(False)))
    )


class Mirror:
    """An output's rows as of `frontier - 1`, each the tuple `decode(key, val)` gives. It has what a
    `Watcher` has, so a `WorkQueue` dispatches its rows."""

    def __init__(
        self, name: str, decode: Callable[[Any, Any], tuple], index: Callable[[tuple], Any] | None = None
    ) -> None:
        self.name = name
        self.decode = decode
        self.index = index
        self.indexed: Counter = Counter()  # index(row) of every row, when an index is given
        self.rows: Counter[tuple] = Counter()
        self.raw: Counter[tuple] = Counter()  # (key, val) as the engine sent them.
        self.frontier = 0
        self.changed = asyncio.Event()
        self.ready = asyncio.Event()
        self._pending: list[tuple[int, int, Any, Any]] = []
        self.version = 0  # Counts the ticks that changed its rows.

    def _add(self, key: Any, val: Any, at: int, diff: int) -> None:
        self._pending.append((at, diff, key, val))

    def _advance(self, frontier: int) -> None:
        keep = []
        if any(at < frontier for at, _, _, _ in self._pending):
            self.version += 1
        for at, diff, key, val in self._pending:
            if at < frontier:
                self.raw[(key, val)] += diff
                if self.raw[(key, val)] == 0:
                    del self.raw[(key, val)]
                row = self.decode(key, val)
                self.rows[row] += diff
                if self.rows[row] <= 0:
                    del self.rows[row]
                if self.index is not None:
                    i = self.index(row)
                    self.indexed[i] += diff
                    if self.indexed[i] <= 0:
                        del self.indexed[i]
            else:
                keep.append((at, diff, key, val))
        self._pending = keep
        self.frontier = frontier
        self.ready.set()
        self.changed.set()

    def snapshot(self) -> list[tuple]:
        return list(self.rows)


class CurrentMirror:
    """`current` with recent history: each key's values by the epoch they changed at, so `get` reads a key as
    of any pinned frontier. History older than every pin, and older than `keep` epochs, is dropped."""

    def __init__(self, keep: int = 4096) -> None:
        self.frontier = 0
        self.keep = keep
        self.changed = asyncio.Event()
        self.ready = asyncio.Event()
        self._history: dict[int, list[tuple[int, int]]] = {}  # key -> [(epoch, value or NULL)], oldest first
        self._values: dict[int, Counter[int]] = defaultdict(Counter)  # key -> values present now
        self._pending: list[tuple[int, int, int, int]] = []
        self._pins: Counter[int] = Counter()
        self._prunable: set[int] = set()  # Keys with history older than their present value, or absent now.
        self._advances = 0

    def _add(self, key: Any, val: Any, at: int, diff: int) -> None:
        self._pending.append((at, diff, key[0], val[0]))

    def _advance(self, frontier: int) -> None:
        due = sorted((p for p in self._pending if p[0] < frontier), key=lambda p: p[0])
        self._pending = [p for p in self._pending if p[0] >= frontier]
        touched: dict[int, int] = {}
        for at, diff, key, val in due:
            vals = self._values[key]
            vals[val] += diff
            if vals[val] == 0:
                del vals[val]
            touched[key] = at
        for key, at in touched.items():
            vals = self._values.get(key)
            now = min(vals) if vals else NULL
            if not vals:
                self._values.pop(key, None)
            hist = self._history.setdefault(key, [])
            if hist and hist[-1][0] == at:
                hist[-1] = (at, now)
            else:
                hist.append((at, now))
            if len(hist) > 1 or now == NULL:
                self._prunable.add(key)
        self.frontier = frontier
        self._advances += 1
        if self._advances % PRUNE_EVERY == 0:
            self._prune()
        self.ready.set()
        self.changed.set()

    def _prune(self) -> None:
        floor = min([*self._pins, self.frontier - self.keep])
        for key in list(self._prunable):
            hist = self._history.get(key)
            if hist is None:
                self._prunable.discard(key)
                continue
            i = 0
            while i + 1 < len(hist) and hist[i + 1][0] < floor:
                i += 1
            if i:
                del hist[:i]
            if len(hist) == 1 and hist[0][1] == NULL and hist[0][0] < floor:
                del self._history[key]
                self._prunable.discard(key)
            elif len(hist) == 1 and hist[0][1] != NULL:
                self._prunable.discard(key)

    def pin(self) -> int:
        """Pins the current frontier, so `get` at it keeps working until `unpin`."""
        self._pins[self.frontier] += 1
        return self.frontier

    def unpin(self, frontier: int) -> None:
        self._pins[frontier] -= 1
        if self._pins[frontier] <= 0:
            del self._pins[frontier]

    def get(self, key: int, frontier: int) -> int:
        """The value of `key` as of `frontier - 1`, or NULL when absent."""
        found = NULL
        for at, val in self._history.get(key, ()):
            if at >= frontier:
                break
            found = val
        return found


class Engine:
    """The engine program on one `ddir_server`. Start it with `start`, inside the event loop that uses it."""

    def __init__(self, port: int, *, epoch_ms: int = 1, names: Names | None = None) -> None:
        self.port = port
        self.epoch_ms = epoch_ms
        self.names = names or Names()
        self.conn: Connection | None = None
        self.epoch = 0  # The open epoch: every write lands in it.
        self.origin = 0  # The logical time of epoch 0, in ms.
        self.current = CurrentMirror()
        self.mirrors: dict[str, Mirror] = {}
        self.deadlines = Mirror("next_deadline", lambda key, val: val)  # The program's earliest pending deadline.
        self._waiting: list[tuple[list, asyncio.Future]] = []  # Writes for the next tick, with their futures.
        self._syncs: list[asyncio.Future] = []  # Callers of `sync`, answered after the next tick.
        self._wake = asyncio.Event()
        self._committer: asyncio.Task | None = None
        self.ticked = asyncio.Event()  # Set after every tick.
        self.before_send: Callable[[], None] | None = None  # Called before any write is sent, as a WAL commit.
        self.ticks = 0  # Ticks sent so far,
        self.ticked_epochs = 0  # the epochs they closed,
        self.tick_seconds = 0.0  # and the time they took, from sending to their answer.
        self.inputs: list[str] = []  # The program's inputs, which every tick seals.
        self.shapes: dict[str, tuple] = {}  # Each input's (key, val) shapes, which its frames are written at.
        self.outputs: list[str] = []  # Its outputs, which ticks trim.

    async def start(
        self, decoders: dict[str, Callable[[Any, Any], tuple]], indexes: dict[str, Callable[[tuple], Any]] | None = None
    ) -> None:
        """Connects, installs the program, follows `current` and every output in `decoders`, indexing the rows
        of those in `indexes`, and starts the clock."""
        self.conn = await Connection.open(self.port)
        text = program(self.names)
        self.inputs = re.findall(r'input "(\w+)"', text)
        self.shapes = frames.input_shapes(text)
        self.outputs = re.findall(r'output "(\w+)"', text)
        await self.conn.command(f"load {PROGRAM} begin", text.split("\n"), f"{PROGRAM} end-load")
        for name, decode in decoders.items():
            self.mirrors[name] = Mirror(name, decode, (indexes or {}).get(name))
        await self.conn.tail(f"{PROGRAM}::current", self._receiver(self.current))
        await self.conn.tail(f"{PROGRAM}::next_deadline", self._receiver(self.deadlines))
        for name, mirror in self.mirrors.items():
            await self.conn.tail(f"{PROGRAM}::{name}", self._receiver(mirror))
        self.origin = int(time.time() * 1000) - self.epoch_ms
        await self._tick(1, [])
        self._committer = asyncio.create_task(self._commit(), name="ddir:committer")

    def _receiver(self, mirror: Mirror | CurrentMirror) -> Callable[[str, bytes], None]:
        def receive(kind: str, payload: bytes) -> None:
            if kind == "data":
                for key, val, at, diff in frames.decode(payload):
                    mirror._add(key, val, at, diff)

        return receive

    async def close(self) -> None:
        if self._committer is not None:
            self._committer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._committer
        if self.conn is not None:
            await self.conn.close()

    # Time.

    def ms(self, epoch: int) -> int:
        return self.origin + epoch * self.epoch_ms

    def epoch_at(self, ms: int) -> int:
        """The first epoch whose time is at or after `ms`. One before the engine started is below 1, which
        the program reads as in the past."""
        return math.ceil((ms - self.origin) / self.epoch_ms)

    @property
    def frontier(self) -> int:
        """Every epoch before it is closed."""
        return self.current.frontier

    def now(self) -> int:
        """The logical time of the newest closed epoch, in ms: what `mz_now()` reads."""
        return self.ms(self.frontier - 1)

    def write_time(self) -> int:
        """The logical time a write sent now is stamped with."""
        return self.ms(self.epoch)

    def next_deadline(self) -> int | None:
        """The earliest epoch at which a delayed row of the program is still to appear, or None."""
        return min((v[0] for v in self.deadlines.rows), default=None)

    async def _tick(self, n: int, rows: list) -> None:
        """Feeds `rows` at the open epoch and closes it and the `n - 1` after it, in one request."""
        assert self.conn is not None
        by_input: dict[str, tuple[list, list, list]] = defaultdict(lambda: ([], [], []))
        for name, key, val, diff in rows:
            keys, vals, diffs = by_input[name]
            keys.append(key)
            vals.append(val)
            diffs.append(diff)
        group: list[str | bytes] = []
        for name, (keys, vals, diffs) in by_input.items():
            payload = frames.encode(self.shapes[name], keys, vals, diffs)
            group.append(f"feed {PROGRAM} {name} time={self.epoch} frame {len(payload)}\n".encode() + payload)
        reached = self.epoch + n
        group += [f"seal {PROGRAM} {name} {reached}" for name in self.inputs]
        group.append("spin")
        self.ticks += 1
        if self.ticks % PRUNE_EVERY == 0:
            # Older snapshots are released; a peek reads the newest closed epoch, `reached - 1`.
            group += [f"trim {PROGRAM}::{name} {reached - 1}" for name in self.outputs]
        if rows and self.before_send is not None:
            self.before_send()
        sent = time.perf_counter()
        await self.conn.command("open", group, "shut")
        self.epoch = reached
        self.ticked_epochs += n
        self.tick_seconds += time.perf_counter() - sent
        self.current._advance(reached)
        self.deadlines._advance(reached)
        for m in self.mirrors.values():
            m._advance(reached)
        self.ticked.set()

    def _due_in(self) -> float | None:
        """Seconds until a tick is due: 0 when one may go now, None when nothing calls for one."""
        wall = time.time() * 1000
        if self._waiting or self._syncs:
            return max(0.0, (self.ms(self.epoch) - wall) / 1000)
        deadline = self.next_deadline()
        if deadline is None:
            return None
        return max(0.0, (self.ms(max(deadline, self.epoch)) - wall) / 1000)

    async def _commit(self) -> None:
        """Sends a tick whenever writes or `sync` callers wait, or the program's next deadline passes, once
        the open epoch's time has passed, closing every epoch up to the wall clock's. Writes made while a tick
        is in flight go together in the next."""
        while True:
            due_in = self._due_in()
            if due_in is None or due_in > 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._wake.wait(), timeout=due_in)
                self._wake.clear()
                continue
            wall = int(time.time() * 1000)
            target = (wall - self.origin) // self.epoch_ms + 1  # The frontier that puts `now` at the wall clock.
            batch, self._waiting = self._waiting, []
            syncs, self._syncs = self._syncs, []
            at = self.write_time()
            try:
                await self._tick(max(target - self.epoch, 1), [row for rows, _ in batch for row in rows])
            except Exception as e:
                for _, fut in batch:
                    if not fut.done():
                        fut.set_exception(e)
                for fut in syncs:
                    if not fut.done():
                        fut.set_exception(e)
                raise
            for _, fut in batch:
                if not fut.done():
                    fut.set_result(at)
            for fut in syncs:
                if not fut.done():
                    fut.set_result(self.frontier)

    async def sync(self) -> int:
        """Waits for a tick that closes every epoch up to the wall clock's, so everything written so far is
        visible and `now` is current, and returns the frontier."""
        fut = asyncio.get_running_loop().create_future()
        self._syncs.append(fut)
        self._wake.set()
        return await fut

    async def fresh(self, within_ms: int) -> None:
        """Ensures `now` is within `within_ms` of the wall clock, ticking only when it is not."""
        if self.now() < time.time() * 1000 - within_ms:
            await self.sync()

    # Writes.

    async def write(self, rows: Iterable[tuple[str, Any, Any, int]]) -> int:
        """Commits `(input, key, val, diff)` rows in one epoch and waits until they are visible. Returns the
        logical time they were stamped with."""
        rows = list(rows)
        if not rows:
            return self.write_time()
        fut = asyncio.get_running_loop().create_future()
        self._waiting.append((rows, fut))
        self._wake.set()
        return await fut

    async def peek(self, trace: str) -> list[tuple[Any, Any]]:
        """The contents of an output as of the newest closed epoch, as (key, val) pairs with multiplicity."""
        assert self.conn is not None
        _, replies = await self.conn.command(f"peek {PROGRAM}::{trace} as corgi")
        out = []
        for kind, payload in replies:
            if kind == "data":
                for key, val, _, diff in frames.decode(payload):
                    out += [(key, val)] * diff
        return out
