"""The ddir engine as the runtime sees it: writes that land in one epoch, a clock that closes epochs, and
in-memory mirrors of the program's outputs.

Time. The server's time is an epoch, and the engine moves it: a tick feeds the open epoch's writes at that
epoch, feeds the `clock` input the epochs it closes, seals every input of the program past them, and spins
until every output and tail has caught up. Epoch `e` stands for the logical time
`origin + e * epoch_ms` milliseconds, and the clock closes an epoch once the wall clock has passed it,
never before, so logical time trails the wall clock as `mz_now()` does. Every write lands in the open
epoch and is visible once a tick closes it, so a write is committed when the next tick returns, at most
about `epoch_ms` later. A deadline `t` is delayed to the first epoch at or after it, so a
row with `mz_now() >= t` appears with the first snapshot whose time is at least `t`.

Reads. Each output the runtime reads is followed with `tail` into a `Mirror`, which applies the changes
before an epoch once a tick closes it, so a mirror is always a consistent snapshot as of `frontier - 1`.
Each tick trims every output to `frontier - 1`: the server keeps no history the mirrors would need, and a
`peek` reads the newest closed epoch.
`CurrentMirror` keeps recent history of `current`, so an invocation reads every key at one snapshot
however many rounds it takes, as a held read transaction does. `parts` does the same for `current_parts`,
the parts of the values the program derives, which the runtime renders.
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

from mz_agents.ddir.codec import NULL, Names, encode, parse_flat, parse_row
from mz_agents.ddir.server import Connection

log = logging.getLogger("mz_agents.ddir")

PROGRAM = "e"
# Epochs one tick closes at most. Closing an epoch costs the server time even when nothing changed, so a
# clock that falls behind catches up in bounded steps, and a write waits for one of them at most.
MAX_TICK = 100
PRUNE_EVERY = 64  # Ticks between prunings of `current`'s history.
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
        # Called after every advance with the rows that entered and left, and the new frontier.
        self.listeners: list[Callable[[list[tuple], list[tuple], int], None]] = []
        # Called after every advance with each update applied, as (epoch, diff, row): a row that came and
        # went within one advance is in it, and entered and left are not.
        self.update_listeners: list[Callable[[list[tuple[int, int, tuple]]], None]] = []

    def _add(self, key: Any, val: Any, at: int, diff: int) -> None:
        self._pending.append((at, diff, key, val))

    def _advance(self, frontier: int) -> None:
        keep = []
        if any(at < frontier for at, _, _, _ in self._pending):
            self.version += 1
        touched: dict[tuple, bool] = {}  # Each row changed, and whether it was present before.
        applied: list[tuple[int, int, tuple]] = []
        for at, diff, key, val in self._pending:
            if at < frontier:
                self.raw[(key, val)] += diff
                if self.raw[(key, val)] == 0:
                    del self.raw[(key, val)]
                row = self.decode(key, val)
                if self.update_listeners:
                    applied.append((at, diff, row))
                if row not in touched:
                    touched[row] = row in self.rows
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
        for listener in self.update_listeners:
            listener(sorted(applied, key=lambda u: u[0]))
        if self.listeners:
            added = [r for r, was in touched.items() if not was and r in self.rows]
            removed = [r for r, was in touched.items() if was and r not in self.rows]
            for listener in self.listeners:
                listener(added, removed, frontier)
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

    def __init__(self, port: int, *, epoch_ms: int = 10, idle: float = 0.01, names: Names | None = None) -> None:
        self.port = port
        self.epoch_ms = epoch_ms
        self.idle = idle
        self.names = names or Names()
        self.conn: Connection | None = None
        self.epoch = 0  # The open epoch: every write lands in it.
        self.origin = 0  # The logical time of epoch 0, in ms.
        self.current = CurrentMirror()
        self.parts = CurrentMirror()  # `current_parts`: each value a tuple of (int, int) pairs.
        self.mirrors: dict[str, Mirror] = {}
        self._order = asyncio.Lock()  # Orders feeds against ticks.
        self._started = 0  # Ticks sent.
        self._completed = 0  # Ticks answered.
        self._ticked = asyncio.Condition()
        self._wake = asyncio.Event()
        self._clock: asyncio.Task | None = None
        self.ticked = asyncio.Event()  # Set after every tick that closed an epoch.
        self.before_send: Callable[[], None] | None = None  # Called before any write is sent, as a WAL commit.
        self._buffer: dict[str, list[str]] = defaultdict(list)  # The open epoch's writes, by input, not yet sent.
        self.ticked_epochs = 0  # Epochs closed so far,
        self.tick_seconds = 0.0  # and the time from sending each tick to its answer.
        self.inputs: list[str] = []  # The program's inputs, every one of which a tick seals,
        self.outputs: list[str] = []  # and its outputs, every one of which a tick trims.
        self._clock_at: int | None = None  # The epoch the `clock` input holds.

    async def start(
        self, decoders: dict[str, Callable[[Any, Any], tuple]], indexes: dict[str, Callable[[tuple], Any]] | None = None
    ) -> None:
        """Connects, installs the program, follows `current` and every output in `decoders`, indexing the rows
        of those in `indexes`, and starts the clock."""
        self.conn = await Connection.open(self.port)
        text = program(self.names)
        self.inputs = re.findall(r'^let \w+ = input "(\w+)"', text, re.M)
        self.outputs = re.findall(r'^output "(\w+)"', text, re.M)
        await self.conn.command(f"load {PROGRAM} begin", text.split("\n"), f"{PROGRAM} end-load")
        for name, decode in decoders.items():
            self.mirrors[name] = Mirror(name, decode, (indexes or {}).get(name))
        await self.conn.tail(f"{PROGRAM}::current", self._receiver(self.current))
        await self.conn.tail(f"{PROGRAM}::current_parts", self._parts_receiver(self.parts))
        for name, mirror in self.mirrors.items():
            await self.conn.tail(f"{PROGRAM}::{name}", self._receiver(mirror))
        self.origin = int(time.time() * 1000) - self.epoch_ms
        await self._tick(1)
        self._clock = asyncio.create_task(self._run_clock(), name="ddir:clock")

    def _receiver(self, mirror: Mirror | CurrentMirror) -> Callable[[str], None]:
        def receive(text: str) -> None:
            mirror._add(*parse_flat(text))

        return receive

    def _parts_receiver(self, mirror: CurrentMirror) -> Callable[[str], None]:
        def receive(text: str) -> None:
            key, val, at, diff = parse_row(text)
            mirror._pending.append((at, diff, key[0], tuple(tuple(pair) for pair in val)))

        return receive

    async def close(self) -> None:
        if self._clock is not None:
            self._clock.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._clock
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

    async def _tick(self, n: int) -> None:
        """Closes the open epoch and the `n - 1` after it, with one group of commands, which the server runs
        back to back and answers once: the writes, at the open epoch; the clock; a seal of every input to the
        new frontier; a `spin`, which waits until every tail has sent the changes before that frontier; and a
        trim of every output to the newest closed epoch."""
        assert self.conn is not None
        async with self._order:
            at, reached = self.epoch, self.epoch + n
            commands: list[tuple[str, list[str] | None, str | None]] = []
            if self._buffer:
                if self.before_send is not None:
                    self.before_send()
                commands = [
                    (f"feed {PROGRAM} {name} time={at} begin", lines, "end-feed")
                    for name, lines in self._buffer.items()
                ]
                self._buffer = defaultdict(list)
            commands.append((f"feed {PROGRAM} clock begin", self._clock_rows(at, reached), "end-feed"))
            commands += [(f"seal {PROGRAM}::{name} {reached}", None, None) for name in self.inputs]
            self._started += 1
            ticket = self._started
            commands.append(("spin", None, None))
            commands += [(f"trim {PROGRAM}::{name} {reached - 1}", None, None) for name in self.outputs]
            fut = self.conn.send_group(commands)
            self.epoch = reached  # Feeds sent after this land in the next epoch.
            began = time.perf_counter()
        await fut
        self.tick_seconds += time.perf_counter() - began
        self.ticked_epochs += n
        self.current._advance(reached)
        self.parts._advance(reached)
        for m in self.mirrors.values():
            m._advance(reached)
        self.ticked.set()
        async with self._ticked:
            self._completed = ticket
            self._ticked.notify_all()

    def _clock_rows(self, at: int, reached: int) -> list[str]:
        """The `clock` input's updates for epochs `at` to `reached - 1`: at each, the epoch before it leaves
        and the epoch itself enters, so the input holds one row, the epoch, as of every epoch."""
        lines = []
        for t in range(at, reached):
            if self._clock_at is not None:
                lines.append(f"{encode((self._clock_at,))} time={t} diff=-1")
            lines.append(f"{encode((t,))} time={t}")
            self._clock_at = t
        return lines

    async def _run_clock(self) -> None:
        """Closes epochs as the wall clock passes them, never ahead of it, so `now` trails the wall clock and
        a deadline computed from it is a deadline in real time. While writes wait, it closes each epoch as
        soon as its time has passed; otherwise every `idle` seconds."""
        while True:
            wall = int(time.time() * 1000)
            target = (wall - self.origin) // self.epoch_ms + 1  # The frontier that puts `now` at the wall clock.
            if target <= self.frontier:
                due_in = (self.ms(self.frontier) - wall) / 1000
                if self._wake.is_set():
                    await asyncio.sleep(max(due_in, 0.0005))
                else:
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._wake.wait(), timeout=max(due_in, self.idle))
                continue
            self._wake.clear()
            behind = target - self.frontier
            if behind > MAX_TICK:
                log.warning("the ddir clock is %d epochs behind the wall clock", behind)
            await self._tick(min(behind, MAX_TICK))

    async def committed(self, ticket: int) -> None:
        """Waits until a tick sent after `ticket` ticks were sent has returned."""
        async with self._ticked:
            await self._ticked.wait_for(lambda: self._completed > ticket)

    async def sync(self) -> int:
        """Waits until everything written so far is visible, and returns the frontier."""
        async with self._order:
            ticket = self._started
        self._wake.set()
        await self.committed(ticket)
        return self.frontier

    # Writes.

    async def write(self, rows: Iterable[tuple[str, Any, Any, int]], *, wait: bool = True) -> int:
        """Feeds `(input, key, val, diff)` rows in one epoch, the open one, and with `wait` waits until they are
        visible. Returns the logical time they were stamped with. Every write of an epoch is sent together,
        one feed per input after one write-ahead-log commit, just before the tick that closes the epoch. A
        write that is not waited for is durable and visible once that tick returns, as a waited one is."""
        by_input: dict[str, list[str]] = defaultdict(list)
        for name, key, val, diff in rows:
            line = encode(key if isinstance(key, tuple) else (key,))
            if val != ():
                line += " val=" + encode(val if isinstance(val, tuple) else (val,))
            if diff != 1:
                line += f" diff={diff}"
            by_input[name].append(line)
        if not by_input:
            return self.write_time()
        async with self._order:
            at = self.write_time()
            for name, lines in by_input.items():
                self._buffer[name].extend(lines)
            ticket = self._started
        self._wake.set()
        if wait:
            await self.committed(ticket)
        return at

    async def peek(self, trace: str) -> list[tuple[Any, Any]]:
        """The contents of an output as of the newest closed epoch, as (key, val) pairs with multiplicity."""
        assert self.conn is not None
        _, rows = await self.conn.command(f"peek {PROGRAM}::{trace}")
        out = []
        for text in rows:
            key, val, _, diff = parse_row(text)
            out += [(key, val)] * diff
        return out
