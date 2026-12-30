"""Measure what one bad worker does to the other workers of its process. It needs no database.

    cargo build --workspace --release --manifest-path sdk-core/Cargo.toml
    uv run --locked python -m tests.conformance.embedded.neighbors
    uv run --locked python -m tests.conformance.embedded.neighbors sleep long --seconds 10

Seven Python workers get a tiny job every few milliseconds. An eighth one gets job after job of one kind:

    idle      none at all
    sleep     it blocks its thread for 200 ms
    flood     tiny ones without a pause
    long      it takes and returns a text that nearly fills a frame of 8 MiB
    compute   it keeps the Python interpreter busy for 200 ms

Each kind runs with eight workers in one process (`shared`), and with eight processes that have one worker each
(`apart`). `apart` runs twice, and the difference between the two is noise. The latency is from the moment a tiny
job is handed to the connection until its answer reaches the engine.

The runtime's end of the connection is the real one. The engine is a stand-in, which hands out jobs. The output is
one JSON object per line. No timing fails the run.
"""

import argparse
import asyncio
import base64
import json
import os
import random
import sys
import time
from contextlib import AsyncExitStack
from datetime import timedelta
from itertools import count
from typing import Any

from websockets.asyncio.server import serve
from websockets.typing import Subprotocol

from mz_workflows import App
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import SUBPROTOCOL
from mz_workflows_runtime.connections import Connection, Socket
from mz_workflows_runtime.engine import Send
from mz_workflows_runtime.inbox import Inbox
from mz_workflows_runtime.journal import Entry, Gone, Received
from mz_workflows_runtime.packets import MESSAGE
from tests.conformance.embedded.bench import environment, percentile
from tests.conformance.embedded.mixed import launched, until

WORKERS = 8
PAUSE = 0.005
BUSY = 0.2
LONG = 7 << 20

app = App("neighbors")


@app.observable(timeout=timedelta(seconds=60))
async def tiny(text: str) -> str:
    return text


@app.observable(timeout=timedelta(seconds=60))
async def sleep(text: str) -> str:
    # A blocking call has no place in an async handler. Other workers must not suffer from it.
    time.sleep(BUSY)
    return text


@app.observable(timeout=timedelta(seconds=60))
async def compute(text: str) -> str:
    end = time.perf_counter() + BUSY
    while time.perf_counter() < end:
        sum(range(1000))
    return text


# The observable and the length of its argument.
KINDS = {"idle": None, "sleep": ("sleep", 5), "flood": ("tiny", 5), "long": ("tiny", LONG), "compute": ("compute", 5)}


class Office:
    """It takes the place of the engine and hands out jobs."""

    patience = 60.0

    def __init__(self):
        self.inbox = Inbox()
        self.connections: dict[int, Connection] = {}
        self.numbers, self.processes, self.epochs = count(1), count(1), count(1)
        self.answers: dict[int, asyncio.Future[bytes]] = {}
        # The workers in the order in which they came.
        self.ready: list[int] = []
        self.lost = False

    # Its answers leave at once.
    due = full = False

    async def start(self):
        """The inbox starts its engine."""

    async def steps(self, entries: list[Received]):
        for entry in entries:
            await self.step(entry)

    async def step(self, entry: Entry):
        match entry:
            case Received(worker, data) if worker in self.answers:
                self.answers.pop(worker).set_result(data)
            case Received(worker):
                self.ready.append(worker)
            case Gone():
                self.lost = True

    async def accept(self, socket: Any):
        numbers, connections = self.numbers, self.connections
        await Connection(socket, self.inbox, next(self.processes), numbers, connections, self, 60).run()

    async def job(self, worker: int, name: str, args: str) -> float:
        """Run one job, and return how long it took."""
        assignment = pb.AssignmentId(slot=worker, epoch=next(self.epochs))
        observe = pb.Observe(query=pb.Query(name=name, args=args))
        frame = pb.Frame(assignment=assignment, observe=observe).SerializeToString()
        answer = self.answers[worker] = asyncio.get_running_loop().create_future()
        start = time.perf_counter()
        self.connections[worker].emit(Send(worker, frame))
        data = await answer
        took = time.perf_counter() - start
        assert pb.Frame.FromString(data).outcome.HasField("result")
        return took


async def measure(kind: str, shared: bool, seconds: float) -> dict[str, object]:
    office, rng = Office(), random.Random(1)
    engine: Any = office
    text = base64.b64encode(rng.randbytes(LONG * 3 // 4)).decode()
    worker = (sys.executable, "-m", "mz_workflows.sdk.cli", "serve", "tests.conformance.embedded.neighbors:app")

    async def good(worker: int) -> list[float]:
        times = []
        while time.perf_counter() < end:
            times.append(await office.job(worker, "tiny", '["hello"]'))
            await asyncio.sleep(PAUSE * rng.uniform(0.5, 1.5))
        return times

    async def bad(worker: int) -> int:
        jobs = 0
        if case := KINDS[kind]:
            name, size = case
            args = json.dumps([text[:size]])
            while time.perf_counter() < end:
                await office.job(worker, name, args)
                jobs += 1
        return jobs

    async with asyncio.TaskGroup() as tasks, AsyncExitStack() as stack:
        drive = tasks.create_task(office.inbox.drive(engine, None))
        select = lambda _, offered: Subprotocol(SUBPROTOCOL)  # noqa: E731
        server = await stack.enter_async_context(
            serve(
                office.accept,
                "127.0.0.1",
                0,
                create_connection=Socket,
                max_size=MESSAGE,
                select_subprotocol=select,
                compression=None,
            )
        )
        address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect"
        each = WORKERS if shared else 1
        processes = {
            f"process {n}": await stack.enter_async_context(
                launched(*worker, "--connect", address, "--workers", str(each))
            )
            for n in range(WORKERS // each)
        }
        await until(lambda: len(office.ready) == WORKERS, processes, 30, "hello of every worker")
        for number in office.ready:
            await office.job(number, "tiny", '["hello"]')
        start = time.perf_counter()
        end = start + seconds
        first, *others = office.ready
        jobs = tasks.create_task(bad(first))
        running = [tasks.create_task(good(number)) for number in others]
        times = sorted(sample for samples in await asyncio.gather(*running) for sample in samples)
        done = await jobs
        assert not office.lost, "a process lost its connection"
        drive.cancel()
    return {
        "samples": len(times),
        **{f"p{percent}_ms": percentile(times, percent) for percent in (50, 95, 99)},
        "max_ms": percentile(times, 100),
        "bad_jobs": done,
    }


async def run(kinds: list[str], seconds: float) -> None:
    print(json.dumps({**environment([]), "cpus": os.cpu_count()}), flush=True)
    for kind in kinds:
        for setup in ("apart", "shared", "apart"):
            found = await measure(kind, setup == "shared", seconds)
            print(json.dumps({"kind": kind, "setup": setup, **found}), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="tests.conformance.embedded.neighbors",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("kinds", nargs="*", metavar="kind")
    parser.add_argument("--seconds", type=float, default=4)
    opts = parser.parse_args()
    if unknown := set(opts.kinds) - set(KINDS):
        parser.error(f"unknown kinds: {', '.join(sorted(unknown))}")
    asyncio.run(run(opts.kinds or list(KINDS), opts.seconds))


if __name__ == "__main__":
    main()
