"""One private server with pipelined requests and progress-delimited tails."""

import asyncio
import os
from collections import Counter
from collections.abc import AsyncGenerator, Iterable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from itertools import count
from pathlib import Path
from typing import Any

from .codec import Change, Term, Update, order, term, updates

ROOT = Path(__file__).parent


class ServerError(RuntimeError):
    pass


@dataclass
class Tail:
    upper: int = 0
    pending: list[Update] = field(default_factory=list)

    def drain(self, epoch: int) -> list[Update]:
        # The frontier is the earliest epoch that could still receive a change. An empty buffer
        # alone cannot tell us whether the epoch is complete.
        if self.upper <= epoch:
            raise ServerError(f"incomplete tail at {epoch}, frontier {self.upper}")
        # Different dataflow workers can report contributions that cancel. Only the net change
        # at each time can dispatch work or update the mirror.
        net = Counter()
        for row in self.pending:
            if row.time <= epoch:
                net[row.time, row.key, row.value] += row.diff
        self.pending[:] = [r for r in self.pending if r.time > epoch]
        # They also interleave in any order. Sort, so that the number of workers changes nothing.
        rows = [Update(k, v, d, t) for (t, k, v), d in net.items() if d]
        return sorted(rows, key=lambda r: (r.time, order(r.key), order(r.value), r.diff))


class Server:
    def __init__(self, writer: asyncio.StreamWriter, inputs: tuple[str, ...]):
        self.writer, self.inputs = writer, inputs
        # The times of the last commit, and of the last one whose results are complete.
        self.epoch = self.complete = 0
        self.requests = count(1)
        self.waiters: dict[str, asyncio.Future] = {}
        self.rows: dict[str, list[Update]] = {}
        self.tails: dict[str, Tail] = {}

    async def read(self, reader: asyncio.StreamReader):
        # One reader owns stdout. Replies to pinned reads can arrive amid updates to several
        # live tails. The tag routes each frame back to the request that opened it.
        while line := await reader.readline():
            tag, kind, *rest = line.decode().strip().split(" ", 2)
            message = rest[0] if rest else ""
            if kind == "frame":
                name, size = message.split()
                data = await reader.readexactly(int(size))
                if name == "data":
                    self.rows[tag].extend(updates(data))
                elif name == "progress":
                    if not data:
                        raise ServerError("tail closed")
                    self.tails[tag].upper = int.from_bytes(data, "little")
                elif name != "schema":
                    raise ServerError(message)
            elif kind in ("ok", "err"):
                # For a peek this reply ends the request. For a tail it acknowledges the
                # subscription and later frames still belong to the same buffer.
                waiter = self.waiters.pop(tag)
                result = self.rows[tag] if tag in self.tails else self.rows.pop(tag)
                if not waiter.done():
                    if kind == "err":
                        waiter.set_exception(ServerError(message))
                    else:
                        waiter.set_result(result)
            else:
                raise ServerError(line.decode())
        raise ServerError("ddir_server exited")

    async def request(self, command: str, *, tail: Tail | None = None) -> list[Update]:
        tag = f"r{next(self.requests)}"
        if tail is not None:
            self.tails[tag] = tail
        self.rows[tag] = tail.pending if tail is not None else []
        done = self.waiters[tag] = asyncio.get_running_loop().create_future()
        self.writer.write(f"{tag} {command}\n".encode())
        await self.writer.drain()
        return await done

    async def tail(self, name: str) -> Tail:
        tail = Tail()
        await self.request(f"tail mw::{name} as corgi", tail=tail)
        return tail

    async def peek(self, name: str, epoch: int, key: Term | None = None) -> list[Update]:
        arg = "" if key is None else " " + term(key)
        return await self.request(f"peek mw::{name}{arg} as-of {epoch} as corgi")

    def feed(self, rows: Iterable[Change], epoch: int) -> list[str]:
        commands = ["open"]
        for channel, row in rows:
            if channel not in self.inputs:
                raise ValueError(f"unknown input {channel!r}")
            commands.append(
                f"feed mw {channel} {term(row.key)} val={term(row.value)} "
                f"diff={term(row.diff)} time={row.time or epoch}"
            )
        return commands

    async def stage(self, rows: Iterable[Change]):
        """The engine can stream facts without advancing the source frontier."""
        time = self.epoch + 1
        edits = (change for name, row in rows for change in pulse(name, row.key, row.value, time))
        await self.request("\n".join([*self.feed(edits, time), "shut"]))

    async def advance(self, rows: Iterable[Change] = (), through: int | None = None) -> int:
        """Commit, and wait for the results."""
        epoch = await self.commit(rows, through)
        await self.follow(epoch)
        return epoch

    def window(self, index: int, shards: int) -> "Server":
        """What a shard reads from. It can leave out the jobs of other shards."""
        return self

    def pack(self, rows: list[Change]) -> Any:
        """Prepare rows for commit. It is empty if there are none."""
        return rows

    async def commit(self, rows: Iterable[Change] = (), through: int | None = None, packs: Iterable[Any] = ()) -> int:
        """Close all times through the supplied timestamp, including idle gaps. The results can come later.

        The rows of packs count only at this time.
        """
        epoch = self.epoch + 1 if through is None else through
        if epoch <= self.epoch:
            raise ValueError("cannot reopen a closed timestamp")
        pulses = (change for pack in packs for name, row in pack for change in pulse(name, row.key, row.value, epoch))
        commands = self.feed([*rows, *pulses], epoch)
        # Closing every input promises that no more changes through this epoch can arrive. A
        # channel with no updates must make the same promise.
        commands.extend(f"seal mw {i} {epoch + 1}" for i in self.inputs)
        # A single barrier flushes all tails for this batch, including empty ones.
        commands.extend(["spin", "shut"])
        await self.request("\n".join(commands))
        self.epoch = epoch
        return epoch

    async def follow(self, epoch: int):
        """Wait until the tails are complete through this commit. The reply to a commit already says so."""
        self.complete = epoch

    async def trim(self, floors: dict[str, int]):
        """Forget the history of these outputs before these epochs."""
        trims = [f"trim mw::{name} {epoch}" for name, epoch in floors.items()]
        await self.request("\n".join(["open", *trims, "shut"]))


async def point(db: Server, name: str, epoch: int, key: Term) -> Term | None:
    """An indexed answer is absent or has exactly one copy at the retained pin."""
    rows = await db.peek(name, epoch, key)
    if not rows:
        return None
    if len(rows) != 1 or rows[0].key != key or rows[0].diff != 1:
        raise ServerError(f"ambiguous {name} lookup")
    return rows[0].value


async def points(db: Server, name: str, epoch: int, keys: Iterable[Term]) -> list[Term | None]:
    """Several answers in the order of the keys. The requests share one round trip."""
    return await asyncio.gather(*(point(db, name, epoch, key) for key in keys))


def pulse(channel: str, key: Term, value: Term, epoch: int) -> Iterator[Change]:
    """One input row visible only at this epoch."""
    # A completion or ticket is an event. Without the matching retraction it would compete again
    # on every subsequent turn.
    yield channel, Update(key, value, 1, epoch)
    yield channel, Update(key, value, -1, epoch + 1)


def binary() -> Path:
    # The default exists only in a checkout. An installed runtime can sit in a directory with fewer parents.
    default = (ROOT / "../../../..").resolve() / "vendor/differential-dataflow/target/debug/ddir_server"
    return Path(os.environ.get("MZ_WORKFLOWS_DDIR_SERVER", default))


@asynccontextmanager
async def server(program: str, inputs: tuple[str, ...], workers: int = 1) -> AsyncGenerator[Server]:
    if not binary().is_file():
        raise FileNotFoundError("Build DDIR with scripts/build_ddir.sh or set MZ_WORKFLOWS_DDIR_SERVER")
    process = await asyncio.create_subprocess_exec(
        binary(),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        env={
            # Size this private server for the largest program, including the trailing newline.
            "DDIR_MAX_PROGRAM_BYTES": str(len(program.encode()) + 1),
            **os.environ,
            "DDIR_WORKERS": str(workers),
            "DDIR_BIND": "127.0.0.1:0",
            "DDIR_WS_BIND": "127.0.0.1:0",
        },
    )
    assert process.stdin and process.stdout
    client = Server(process.stdin, inputs)
    try:
        async with asyncio.TaskGroup() as group:
            reader = group.create_task(client.read(process.stdout))
            try:
                await client.request(f"load mw begin\n{program}\nmw end-load")
                yield client
            finally:
                reader.cancel()
    finally:
        process.stdin.close()
        if process.returncode is None:
            process.terminate()
        await process.wait()
