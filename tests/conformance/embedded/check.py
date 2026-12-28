"""Run the embedded workers against a recorded trace and against a real runtime.

Each worker is a command that gets an artifact and an address. README.md has the setup and that contract.

    uv run --locked python -m tests.conformance.embedded.check
"""

import argparse
import asyncio
import os
import signal
import sys
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from examples.workflows.pricing.app import app
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from tests.conformance.standalone.check import OUTPUT, RUNTIME, URL, running
from tests.protocol import traces
from tests.wire import serve

ROOT = Path(__file__).resolve().parents[3]
WORKERS = {
    "python": [sys.executable, "-m", "tests.conformance.embedded.traces"],
    "java": ["sdk-java/run.sh"],
    "wasm": ["node", "sdk-typescript/build/examples/traces.js"],
}
# The traces that every worker can replay. The others are about an action, which the Java worker does not have.
RECORDED = ("nested call and repeat", "missing row")
# The first start of a worker can compile its host code.
START = 120
# From the hello frame to the end of the trace, for one change to reach the output, and for a clean exit.
STEP = 30

type Rows = list[tuple[str, int]]


@asynccontextmanager
async def launched(name: str, artifact: Path, address: str) -> AsyncGenerator[asyncio.subprocess.Process]:
    """The command of a worker, in a process group of its own that ends with this block."""
    process = await asyncio.create_subprocess_exec(
        *WORKERS[name], str(artifact), address, cwd=ROOT, start_new_session=True
    )
    try:
        yield process
    finally:
        # The script can leave a child behind, even after it has exited itself.
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        await process.wait()


async def check_recorded(name: str, directory: Path) -> None:
    for trace in RECORDED:
        await replay(name, directory, traces.traces()[trace])


async def replay(name: str, directory: Path, trace: traces.Trace) -> None:
    """Give the worker the runtime's side of the trace, and compare every frame that it sends."""
    expected = [frame for side, frame in trace if side == "worker"]
    artifact = directory / f"recorded-{name}.pb"
    artifact.write_bytes(traces.app.build_artifact())
    # What each connection sent. Only one is allowed.
    connections: list[list[pb.Frame]] = []

    async def receive(socket: ServerConnection) -> pb.Frame:
        raw = await socket.recv()
        assert isinstance(raw, bytes), "the worker sent a text message"
        return traces.unnamed(raw)

    async def peer(socket: ServerConnection) -> None:
        sent: list[pb.Frame] = []
        connections.append(sent)
        # The frames so far show where a worker stops or leaves the trace.
        with suppress(ConnectionClosed, TimeoutError):
            async with asyncio.timeout(STEP):
                for side, frame in trace:
                    if side == "runtime":
                        await socket.send(frame.SerializeToString())
                        continue
                    sent.append(await receive(socket))
                    if sent[-1] != frame:
                        return
                await socket.close()
                # Frames beyond the end of the trace arrive before the worker's side of the close.
                while True:
                    sent.append(await receive(socket))

    async with serve(peer, "127.0.0.1", 0, max_size=8 << 20) as server:
        address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect"
        async with asyncio.timeout(START), launched(name, artifact, address) as process:
            status = await process.wait()
    assert connections == [expected], f"expected one connection with {expected}, got {connections}"
    assert status == 0, f"the worker exited with status {status} after a normal close"


@contextmanager
def scratch() -> Generator[tuple[psycopg.Connection, str]]:
    """A database with the views of the application, which is dropped afterwards."""
    name = f"sdk_core_{uuid4().hex}"
    with psycopg.connect(URL, autocommit=True, connect_timeout=10) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            url = make_conninfo(URL, dbname=name)
            with psycopg.connect(url, autocommit=True, connect_timeout=10) as db:
                db.execute("CREATE SCHEMA app")
                db.execute("CREATE TABLE app.orders (id text, zone text)")
                db.execute("CREATE TABLE app.rates (zone text, price int)")
                yield db, url
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(sql.Identifier(name)))


async def expect(db: psycopg.Connection, worker: asyncio.subprocess.Process, expected: Rows, limit: float) -> None:
    """Wait for these outputs while the worker keeps running."""
    rows = None
    try:
        async with asyncio.timeout(limit):
            while (rows := db.execute(OUTPUT).fetchall()) != expected:
                assert worker.returncode is None, f"the worker exited with status {worker.returncode}"
                await asyncio.sleep(0.05)
    except TimeoutError:
        raise AssertionError(f"expected the outputs {expected}, got {rows}") from None


async def check_live(name: str, directory: Path) -> None:
    """Run the worker against Materialize and DDIR, and change a price that it has read."""
    artifact = directory / f"live-{name}.pb"
    artifact.write_bytes(app.build_artifact())
    with scratch() as (db, url):
        # No rate has the zone of B, so its price is 0.
        db.execute("INSERT INTO app.orders VALUES ('A', 'West'), ('B', 'North')")
        db.execute("INSERT INTO app.rates VALUES ('West', 4)")
        async with asyncio.timeout(START + 5 * STEP):
            install = await asyncio.create_subprocess_exec(*RUNTIME, "install", str(artifact), "--url", url)
            try:
                assert await install.wait() == 0, "the runtime did not install the artifact"
            finally:
                if install.returncode is None:
                    install.kill()
                    await install.wait()
            async with running(url) as (address, runtime), launched(name, artifact, address) as worker:
                await expect(db, worker, [("A", 8), ("B", 0)], START)
                db.execute("UPDATE app.rates SET price = 5 WHERE zone = 'West'")
                await expect(db, worker, [("A", 10), ("B", 0)], STEP)
                assert worker.returncode is None, "the worker left before the runtime closed the connection"
                # An interrupt lets the runtime close its connections, with code 1001. SIGTERM would drop them.
                runtime.send_signal(signal.SIGINT)
                async with asyncio.timeout(STEP):
                    status = await worker.wait()
                    await runtime.wait()
    assert status == 0, f"the worker exited with status {status} after the runtime shut down"


STAGES = {"recorded": check_recorded, "live": check_live}


async def check(stage: str, name: str, directory: Path) -> None:
    print(f"{stage} {name}: running", flush=True)
    await STAGES[stage](name, directory)
    print(f"{stage} {name}: ok", flush=True)


async def run(workers: list[str], stages: list[str]) -> None:
    task = asyncio.current_task()
    assert task
    # A terminated check still drops its database and stops its processes, as an interrupted one does.
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    with TemporaryDirectory() as directory:
        if "recorded" in stages:
            async with asyncio.TaskGroup() as group:
                for name in workers:
                    group.create_task(check("recorded", name, Path(directory)))
        if "live" in stages:
            # Runs share one Materialize, so they take turns.
            for name in workers:
                await check("live", name, Path(directory))


def main() -> None:
    parser = argparse.ArgumentParser(prog="tests.conformance.embedded.check", description=__doc__.splitlines()[0])
    parser.add_argument("workers", nargs="*", metavar="worker", help=f"{', '.join(WORKERS)} (default: python java)")
    parser.add_argument("--stage", choices=STAGES, help="Run only this stage (default: recorded, then live)")
    opts = parser.parse_args()
    if unknown := set(opts.workers) - set(WORKERS):
        parser.error(f"unknown workers: {', '.join(sorted(unknown))}")
    asyncio.run(run(opts.workers or ["python", "java"], [opts.stage] if opts.stage else list(STAGES)))


if __name__ == "__main__":
    main()
