"""Measure the public Python and Java workers over local websockets. It needs no database.

    export JAVA_HOME=<JDK 27>
    cargo build --workspace --release --manifest-path sdk-core/Cargo.toml
    uv run --locked python -m tests.conformance.embedded.bench
    uv run --locked python -m tests.conformance.embedded.bench --sessions 1 8 64 --allow-high-concurrency

Options:

    python java               The workers to measure, one after the other (default: both)
    --workload nested replay  The workloads to run (default: both)
    --sessions N ...          Independent sessions, up to 64 (default: 1)
    --allow-high-concurrency  Required for more than 2 sessions
    --jobs N                  Jobs in a round of `nested`, over all sessions (default: 3200)
    --replays N               Cancelled jobs in a round of `replay`, over all sessions (default: 320)
    --repeat N                Measured rounds after one warmup round of the same size (default: 3)

Totals are rounded up to a multiple of the sessions. A scripted runtime in this process sends the trace
`nested call and repeat` from tests/protocol/traces.json, and every frame of the worker has to match.
The artifact is that of examples/workflows/pricing/app.py, which declares only the functions in the trace.

- `nested` runs whole jobs on open connections. The latency is from the invoke to the finish.
- `replay` closes the socket with code 1012 while a callback waits, in turn for the lookup and for the read.
  The session connects again and gets the job from the start. The latency is from the close to the finish,
  so it covers the closing handshake, a new connection and a new native session.
  A Python session also builds its bindings again, as every call of `serve` does.

Each case has one worker process, whatever the number of sessions. The Python sessions are tasks in one
event loop, and each Java session is a `WorkerProcess` of the same JVM. So more sessions measure the capacity of
one process, which for Python is one thread.

The output is one JSON object per line: the environment, then one for each measured round. No timing fails
the run. `worker_cpu_s` and `worker_rss_mib` come from ps, and are null without it. The CPU time covers the
round and includes JIT and GC threads. The memory is the resident size at the end of the round. ps rounds CPU
time to 10 ms on macOS and to whole seconds on Linux, so use longer rounds there. `harness_cpu_s` is the CPU
time of this process, which has a single thread. If it is close to `wall_s`, the scripted runtime limits
the throughput.
"""

import argparse
import asyncio
import json
import math
import os
import platform
import subprocess
import sys
import time
from collections.abc import Callable, Coroutine
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from websockets.asyncio.server import ServerConnection
from websockets.frames import CloseCode

from examples.workflows.pricing.app import app
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import VERSION
from tests.conformance.embedded.check import ROOT, START, STEP
from tests.conformance.embedded.mixed import MAX_FRAME, launched, until
from tests.protocol import traces
from tests.wire import serve

# Each takes an artifact, an address and the number of sessions.
WORKERS = {
    "python": (sys.executable, "-m", "examples.workflows.pricing.sessions"),
    "java": ("sdk-java/launch.sh", "example.traces/traces.TracesSessions"),
}
SHARING = {"python": "tasks in one event loop", "java": "platform threads in one JVM"}
MAX_SESSIONS = 64

# The recorded hello names the larger tests.protocol.traces app. Send the fingerprint of the benchmark app.
HELLO = pb.Frame(hello=pb.Hello(manifest=app.fingerprint, version=VERSION)).SerializeToString()
_, *JOB = traces.traces()["nested call and repeat"]
# The replies of the runtime. A callback waits before each of them.
CUTS = [i for i, (side, _) in enumerate(JOB) if side == "runtime"][1:]

type Steps = list[tuple[str, bytes]]


def job(epoch: int) -> Steps:
    """The frames of one job, encoded before the clock starts."""
    steps = []
    for side, frame in JOB:
        pinned = pb.Frame()
        pinned.CopyFrom(frame)
        pinned.assignment.epoch = epoch
        steps.append((side, pinned.SerializeToString()))
    return steps


async def expect(socket: ServerConnection, wire: bytes) -> None:
    raw = await socket.recv(decode=False)
    # Protobuf does not promise equal bytes for equal messages, so a difference needs a closer look.
    if raw != wire:
        actual, expected = traces.unnamed(raw), pb.Frame.FromString(wire)
        assert actual == expected, f"expected {expected}, got {actual}"


async def play(socket: ServerConnection, steps: Steps) -> None:
    for side, wire in steps:
        if side == "runtime":
            await socket.send(wire)
        else:
            await expect(socket, wire)


class Session:
    """One session of the worker, which can move to a new connection."""

    def __init__(self):
        self.arrivals: asyncio.Queue[ServerConnection] = asyncio.Queue()
        self.socket: ServerConnection

    async def connect(self) -> None:
        self.socket = await self.arrivals.get()
        await expect(self.socket, HELLO)

    async def nested(self, count: int, epoch: int) -> list[float]:
        times = []
        for steps in [job(epoch + i) for i in range(count)]:
            async with asyncio.timeout(STEP):
                start = time.perf_counter()
                await play(self.socket, steps)
                times.append(time.perf_counter() - start)
        return times

    async def replay(self, count: int, epoch: int) -> list[float]:
        times = []
        for i, steps in enumerate([job(epoch + i) for i in range(count)]):
            async with asyncio.timeout(STEP):
                await play(self.socket, steps[: CUTS[i % len(CUTS)]])
                start = time.perf_counter()
                await self.socket.close(CloseCode.SERVICE_RESTART)
                await self.connect()
                await play(self.socket, steps)
                times.append(time.perf_counter() - start)
        return times


WORKLOADS: dict[str, Callable[[Session, int, int], Coroutine[Any, Any, list[float]]]] = {
    "nested": Session.nested,
    "replay": Session.replay,
}


def usage(group: int) -> tuple[float, float] | None:
    """CPU seconds and resident MiB of a process group."""
    try:
        # The group is also a session, which is what Linux selects by.
        command = ["ps", "-o", "rss=,time=", "-g", str(group)]
        listed = subprocess.run(command, capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    cpu, rss = 0.0, 0
    for line in listed.splitlines():
        size, clock = line.split()
        # [[days-]hours:]minutes:seconds
        parts = reversed(clock.replace("-", ":").split(":"))
        cpu += sum(float(part) * unit for part, unit in zip(parts, (1, 60, 3600, 86400), strict=False))
        rss += int(size)
    return (cpu, rss / 1024) if rss else None


def percentile(ordered: list[float], percent: int) -> float:
    """The nearest rank, in milliseconds."""
    return round(ordered[math.ceil(len(ordered) * percent / 100) - 1] * 1000, 3)


async def measure(sessions: list[Session], workload: str, count: int, epoch: int, group: int) -> dict[str, object]:
    before, harness, start = usage(group), time.process_time(), time.perf_counter()
    async with asyncio.TaskGroup() as tasks:
        running = [tasks.create_task(WORKLOADS[workload](session, count, epoch)) for session in sessions]
    wall, harness, after = time.perf_counter() - start, time.process_time() - harness, usage(group)
    times = sorted(sample for task in running for sample in task.result())
    return {
        "samples": len(times),
        **{f"p{percent}_ms": percentile(times, percent) for percent in (50, 95, 99)},
        "per_second": round(len(times) / wall, 1),
        "wall_s": round(wall, 3),
        "worker_cpu_s": round(after[0] - before[0], 2) if before and after else None,
        "worker_rss_mib": round(after[1], 1) if after else None,
        "harness_cpu_s": round(harness, 3),
    }


async def bench(name: str, workload: str, size: int, total: int, repeat: int, artifact: Path) -> None:
    """Start one worker process, warm it up, and print a line for each round."""
    sessions = [Session() for _ in range(size)]
    count = math.ceil(total / size)

    async def accept(socket: ServerConnection) -> None:
        assert socket.request
        sessions[int(socket.request.path.removeprefix("/"))].arrivals.put_nowait(socket)
        await socket.wait_closed()

    async with serve(accept, "127.0.0.1", 0, max_size=MAX_FRAME) as server:
        address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        async with launched(*WORKERS[name], str(artifact), address, str(size)) as process:

            def ready() -> bool:
                return all(not session.arrivals.empty() for session in sessions)

            # The first start can compile host code.
            await until(ready, {name: process}, START, f"connection of {size} sessions")
            async with asyncio.timeout(STEP):
                for session in sessions:
                    await session.connect()
            for i in range(repeat + 1):
                found = await measure(sessions, workload, count, 1 + i * count, process.pid)
                if i:
                    case = {"worker": name, "workload": workload, "sessions": size, "concurrency": SHARING[name]}
                    print(json.dumps({**case, "round": i, **found}), flush=True)
            async with asyncio.timeout(STEP):
                await asyncio.gather(*(session.socket.close() for session in sessions))
                status = await process.wait()
            assert status == 0, f"{name} exited with status {status} after a normal close"


def environment(workers: list[str]) -> dict[str, object]:
    found: dict[str, object] = {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
    }
    if "java" in workers:
        # The same JDK as sdk-java/launch.sh.
        java = Path(os.environ["JAVA_HOME"], "bin", "java") if os.environ.get("JAVA_HOME") else "java"
        version = subprocess.run([java, "-version"], capture_output=True, text=True, check=True, cwd=ROOT)
        found["java"] = version.stderr.splitlines()[0]
    return found


async def run(opts: argparse.Namespace) -> None:
    print(json.dumps(environment(opts.workers)), flush=True)
    totals = {"nested": opts.jobs, "replay": opts.replays}
    with TemporaryDirectory() as directory:
        artifact = Path(directory) / "traces.pb"
        artifact.write_bytes(app.build_artifact())
        for workload in opts.workload:
            for size in opts.sessions:
                for name in opts.workers:
                    await bench(name, workload, size, totals[workload], opts.repeat, artifact)


def positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise ValueError("expected a positive number")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="tests.conformance.embedded.bench",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("workers", nargs="*", metavar="worker")
    parser.add_argument("--workload", nargs="+", choices=WORKLOADS, default=list(WORKLOADS))
    parser.add_argument("--sessions", nargs="+", type=positive, default=[1])
    parser.add_argument("--allow-high-concurrency", action="store_true")
    parser.add_argument("--jobs", type=positive, default=3200)
    parser.add_argument("--replays", type=positive, default=320)
    parser.add_argument("--repeat", type=positive, default=3)
    opts = parser.parse_args()
    opts.workers = opts.workers or list(WORKERS)
    if unknown := set(opts.workers) - set(WORKERS):
        parser.error(f"unknown workers: {', '.join(sorted(unknown))}")
    if max(opts.sessions) > MAX_SESSIONS:
        parser.error(f"at most {MAX_SESSIONS} sessions")
    if max(opts.sessions) > 2 and not opts.allow_high_concurrency:
        parser.error("more than 2 sessions need --allow-high-concurrency")
    asyncio.run(run(opts))


if __name__ == "__main__":
    main()
