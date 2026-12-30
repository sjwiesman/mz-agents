"""Virtual time, and a dataflow server that answers before anything else can happen."""

import asyncio
import os
import subprocess
from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import asynccontextmanager
from hashlib import blake2b
from typing import Any

from mz_workflows_runtime.codec import Update, updates
from mz_workflows_runtime.server import Server, ServerError, Tail, binary

# Milliseconds since 1970 at virtual time zero.
START = 1_800_000_000_000


class Clock(asyncio.SelectorEventLoop):
    """No task waits for real input or output. With nothing ready, the next event is the next timer."""

    def __init__(self):
        self.now = 0.0
        super().__init__()

    def time(self) -> float:
        return self.now

    def _run_once(self):
        timers = self._scheduled  # ty: ignore[missing-attribute]
        if not self._ready and timers:  # ty: ignore[missing-attribute]
            self.now = max(self.now, timers[0].when())
        super()._run_once()  # ty: ignore[missing-attribute]


def now() -> int:
    """Virtual milliseconds since the run began."""
    return round(asyncio.get_running_loop().time() * 1000)


async def sleep(ms: float):
    await asyncio.sleep(ms / 1000)


class Jitter:
    """Delays that belong to what is delayed. Removing one event from a schedule leaves the others alone.

    Seed 0 has the smallest delay everywhere.
    """

    def __init__(self, seed: int, fast: bool = False):
        self.fast = fast
        self.seed = seed
        self.counts: dict[str, int] = {}

    def ms(self, label: str, low: int, high: int) -> int:
        if self.fast:
            return int(label == "query")
        n = self.counts[label] = self.counts.get(label, 0) + 1
        if not self.seed:
            return low
        digest = blake2b(f"{self.seed}/{label}/{n}".encode(), digest_size=8).digest()
        return low + int.from_bytes(digest) % (high - low + 1)


class Direct(Server):
    """The client of a dataflow server, which blocks the thread for each reply.

    A pipe takes real time. Waiting for it on the event loop would let the operating system choose what runs
    next. Here a request is a function call.
    """

    def __init__(self, process: subprocess.Popen[bytes], inputs: tuple[str, ...]):
        self.process = process
        self.epoch = 0
        self.inputs = inputs
        self.sent = 0
        self.following: dict[str, Tail] = {}

    async def request(self, command: str, *, tail: Tail | None = None) -> list[Update]:
        assert self.process.stdin and self.process.stdout
        self.sent += 1
        tag = f"r{self.sent}"
        if tail is not None:
            self.following[tag] = tail
        self.process.stdin.write(f"{tag} {command}\n".encode())
        self.process.stdin.flush()
        rows: list[Update] = []
        while line := self.process.stdout.readline():
            of, kind, *rest = line.decode().strip().split(" ", 2)
            message = rest[0] if rest else ""
            if kind == "frame":
                name, size = message.split()
                data = self.process.stdout.read(int(size))
                if name == "data":
                    (self.following[of].pending if of in self.following else rows).extend(updates(data))
                elif name == "progress":
                    self.following[of].upper = int.from_bytes(data, "little")
            elif of != tag:
                raise ServerError(line.decode())
            elif kind == "err":
                raise ServerError(message)
            else:
                return rows
        raise ServerError("ddir_server exited")


@asynccontextmanager
async def direct(program: str, inputs: tuple[str, ...], workers: int = 1) -> AsyncGenerator[Server]:
    process = subprocess.Popen(
        [binary()],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env={
            **os.environ,
            "DDIR_MAX_PROGRAM_BYTES": str(len(program.encode()) + 1),
            "DDIR_WORKERS": str(workers),
            "DDIR_BIND": "127.0.0.1:0",
            "DDIR_WS_BIND": "127.0.0.1:0",
        },
    )
    try:
        client = Direct(process, inputs)
        await client.request(f"load mw begin\n{program}\nmw end-load")
        yield client
    finally:
        process.kill()
        process.communicate()


def execute[T](main: Callable[[], Coroutine[Any, Any, T]]) -> T:
    """Run to the end on a clock of its own, and leave no task behind."""
    loop = Clock()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(main())
    finally:
        # In the order of their creation. A set of tasks has the order of their addresses.
        left = sorted(asyncio.all_tasks(loop), key=lambda task: int(task.get_name().rpartition("-")[2] or 0))
        for task in left:
            task.cancel()
        loop.run_until_complete(asyncio.gather(*left, return_exceptions=True))
        loop.run_until_complete(loop.shutdown_asyncgens())
        asyncio.set_event_loop(None)
        loop.close()
