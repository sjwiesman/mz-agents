"""Let two workers in different languages share the jobs of one shipping application.

Each worker connects to a relay in this process, which routes whole assignments and records them.
README.md has the setup and the contract of a worker command.

    uv run --locked python -m tests.conformance.embedded.mixed sdk-java/build/tests/shipping.pb

The default workers are Python and Java. Choose any two with --workers, for example --workers java wasm.
"""

import argparse
import asyncio
import hashlib
import os
import signal
import subprocess
import sys
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import NamedTuple

import psycopg
from websockets.asyncio.server import ServerConnection

from examples.workflows.shipping.app import app
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import VERSION
from tests.conformance.embedded.check import ROOT, START, STEP, scratch
from tests.conformance.standalone.check import OUTPUT, POOLS, RUNTIME
from tests.protocol.traces import unnamed
from tests.wire import connect, serve

# What each worker calls its language. The digests of its code are only comparable within one.
LANGUAGES = {"python": "python", "java": "java", "wasm": "typescript"}

# Each takes an artifact, an address and the log of its carrier.
WORKERS = {
    "python": (sys.executable, "-m", "examples.workflows.shipping.worker"),
    "java": ("sdk-java/ship.sh",),
    "wasm": ("node", "sdk-typescript/build/examples/shipping.js"),
}
MAX_FRAME = 8 << 20
HISTORY = "SELECT operation, owner, action, subkey, result, status FROM mw.operation_history ORDER BY subkey"
RATES = "INSERT INTO app.rates VALUES ('West', 4), ('East', 8)"
MISSING = "SELECT workflow || ':' || row_key, name, source, key FROM mw.missing_rows ORDER BY 1"

type Processes = dict[str, asyncio.subprocess.Process]
# The command of each of the two workers, by its name.
type Commands = Mapping[str, tuple[str, ...]]


class Order(NamedTuple):
    id: str
    boxes: int
    zone: str
    # The boxes times the rate of the zone.
    price: int


WEST = Order("A", 3, "West", 12)
EAST = Order("B", 2, "East", 16)


class Scenario(NamedTuple):
    # Each route is one connection to the runtime, and so one slot. Its first worker gets the first
    # assignment, and its last worker gets every later one.
    routes: list[tuple[str, ...]]
    orders: list[Order]
    # Whether the rates come only after both languages could have asked for them.
    late: bool = False


def scenarios(commands: Commands) -> dict[str, Scenario]:
    """The scenarios for these two workers, each with the name to report."""
    first, second = commands
    return {
        f"{first} then {second}": Scenario([(first, second)], [WEST]),
        f"{second} then {first}": Scenario([(second, first)], [WEST]),
        # The first worker reports that there is no rate, and the second goes on once there is one.
        f"{first} waits for {second}": Scenario([(first, second)], [WEST], late=True),
        f"{second} waits for {first}": Scenario([(second, first)], [WEST], late=True),
        # The runtime alone decides which worker gets a job. Together the orders fill the trucks.
        "two slots": Scenario([(first,), (second,)], [WEST, EAST]),
    }


class Host(NamedTuple):
    """A worker that has said hello."""

    name: str
    socket: ServerConnection
    hello: bytes


@dataclass
class Job:
    """One assignment, and how the worker ended it."""

    host: str
    request: pb.Frame
    outcome: str | None = None

    @property
    def work(self) -> str:
        """The function to run or the action to apply."""
        match self.request.WhichOneof("message"):
            case "invoke":
                return self.request.invoke.fn
            case "act":
                return self.request.act.action
            case "observe":
                return self.request.observe.query.name
            case other:
                raise AssertionError(f"the runtime assigned an unexpected job: {other}")


async def relay(address: str, hosts: list[Host], jobs: list[Job], *, alternate: bool = False) -> None:
    """Share one connection to the runtime, and add every assignment to `jobs`.

    A worker keeps an assignment with all its replies until it sends a finish or an outcome. Any
    other traffic is an error. When the runtime closes its connection, so does the relay.
    """
    job: Job | None = None
    # The runtime also limits a frame to this size. Everything is local, so pings have no use.
    async with connect(address, max_size=MAX_FRAME, ping_interval=None) as runtime:

        async def forward(host: Host) -> None:
            nonlocal job
            async for raw in host.socket:
                assert isinstance(raw, bytes), f"{host.name} sent a text message"
                frame = pb.Frame.FromString(raw)
                assert job and job.host == host.name, f"{host.name} has no assignment, but sent {frame}"
                pin = job.request
                assert (frame.id, frame.assignment) == (pin.id, pin.assignment), f"{host.name} answered another job"
                match frame.WhichOneof("message"):
                    case "batch":
                        # Calls nest, so the last end of an assignment is that of the assigned function.
                        for fact in frame.batch.facts:
                            if fact.HasField("end"):
                                job.outcome = fact.end.WhichOneof("outcome")
                    case "finish":
                        job = None
                    case "outcome":
                        job.outcome = frame.outcome.WhichOneof("status")
                        job = None
                    case _:
                        raise AssertionError(f"{host.name} failed: {frame}")
                # The job is closed by now, because the next assignment can arrive during this send.
                await runtime.send(raw)

        await runtime.send(hosts[0].hello)
        async with asyncio.TaskGroup() as group:
            forwards = [group.create_task(forward(host)) for host in hosts]
            selected = hosts[0]
            count = 0
            async for raw in runtime:
                assert isinstance(raw, bytes), "the runtime sent a text message"
                if job is None:
                    selected = hosts[count % len(hosts)] if alternate else hosts[min(count, len(hosts) - 1)]
                    count += 1
                    assignment = Job(selected.name, pb.Frame.FromString(raw))
                    jobs.append(assignment)
                    job = assignment
                await selected.socket.send(raw)
            for task in forwards:
                task.cancel()
    for host in hosts:
        await host.socket.close(1001)


@asynccontextmanager
async def launched(*command: str, stdout: int | None = None) -> AsyncGenerator[asyncio.subprocess.Process]:
    """A process in a group of its own. The group ends with this block, including any children."""
    process = await asyncio.create_subprocess_exec(*command, cwd=ROOT, stdout=stdout, start_new_session=True)
    try:
        yield process
    finally:
        # macOS reports a group that has only exited processes as a permission error.
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGKILL)
        await process.wait()


async def until(ready: Callable[[], bool], processes: Processes, limit: float, what: str) -> None:
    """Poll while every process keeps running."""
    try:
        async with asyncio.timeout(limit):
            while not ready():
                for name, process in processes.items():
                    assert process.returncode is None, f"{name} exited with {process.returncode} before {what}"
                await asyncio.sleep(0.05)
    except TimeoutError:
        raise AssertionError(f"no {what} after {limit} seconds") from None


async def serve_orders(
    scenario: Scenario, commands: Commands, artifact: Path, url: str, logs: dict[str, Path], db: psycopg.Connection
) -> list[Job]:
    """Run the scenario until its outputs are right, stop everything normally and return the jobs."""
    hosts: dict[str, Host] = {}
    jobs: list[Job] = []

    async def accept(socket: ServerConnection) -> None:
        # The path tells the workers apart.
        assert socket.request
        name = socket.request.path.removeprefix("/")
        hello = await socket.recv()
        assert isinstance(hello, bytes) and name not in hosts, f"unexpected connection from {name}"
        hosts[name] = Host(name, socket, hello)
        await socket.wait_closed()

    command = [*RUNTIME, "run", "--port", "0", "--workers", str(len(scenario.routes)), "--url", url]
    async with (
        launched(*command, stdout=asyncio.subprocess.PIPE) as runtime,
        serve(accept, "127.0.0.1", 0, max_size=MAX_FRAME, ping_interval=None) as server,
    ):
        assert runtime.stdout
        async with asyncio.timeout(START):
            address = (await runtime.stdout.readline()).decode().strip()
        assert address.startswith("ws://"), "the runtime did not start"
        local = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"

        def worker(name: str):
            return launched(*commands[name], str(artifact), f"{local}/{name}", str(logs[name]))

        first, second = commands
        async with worker(first) as one, worker(second) as two:
            workers = {first: one, second: two}
            processes = {"runtime": runtime, **workers}
            await until(lambda: hosts.keys() == workers.keys(), processes, START, "hello from both workers")
            expected = pb.Hello(manifest=hashlib.sha256(artifact.read_bytes()).hexdigest(), version=VERSION)
            for host in hosts.values():
                hello = unnamed(host.hello)
                assert hello == pb.Frame(hello=expected), f"{host.name} said {hello}, expected {expected}"
                named = pb.Frame.FromString(host.hello).hello
                assert (named.language, len(named.code)) == (LANGUAGES[host.name], 32), named

            outputs = [(order.id, f"truck-{order.id}/{order.price}") for order in scenario.orders]
            # A relay that fails cancels this block, and its error is the one that is reported.
            async with asyncio.TaskGroup() as group:
                for route in scenario.routes:
                    group.create_task(relay(address, [hosts[name] for name in route], jobs))
                if scenario.late:
                    missing = [(f"ship:{o.id}", "quote", "app.rates", o.zone) for o in scenario.orders]
                    await until(
                        lambda: db.execute(MISSING).fetchall() == missing, processes, START, f"missing rows {missing}"
                    )
                    db.execute(RATES)
                await until(lambda: db.execute(OUTPUT).fetchall() == outputs, processes, START, f"outputs {outputs}")
                # An interrupt lets the runtime close its connections with code 1001, which ends the relays.
                runtime.send_signal(signal.SIGINT)
                async with asyncio.timeout(STEP):
                    await runtime.wait()
            async with asyncio.timeout(STEP):
                statuses = {name: await process.wait() for name, process in workers.items()}
            assert statuses == dict.fromkeys(workers, 0), f"exit statuses after a normal close: {statuses}"
    return jobs


def verify(scenario: Scenario, jobs: list[Job], logs: dict[str, Path], db: psycopg.Connection) -> None:
    """Compare what the relay saw, what the runtime recorded and what the carrier did."""
    history = db.execute(HISTORY).fetchall()
    booked = [(f"ship:{order.id}", "book", order.id, f'"truck-{order.id}"', "result") for order in scenario.orders]
    assert [row[1:] for row in history] == booked, f"expected the operations {booked}, got {history}"
    charge = sum(order.boxes for order in scenario.orders)
    pools = db.execute(POOLS).fetchall()
    assert pools == [("trucks", "all", 5, charge)], f"expected a charge of {charge}, got {pools}"

    # Every operation reached one carrier once, through the worker that had its assignment.
    applied: dict[str, list[str]] = {name: [] for name in logs}
    for job in jobs:
        if job.work == "book":
            applied[job.host].append(job.request.act.operation)
    written = {name: log.read_text().splitlines() if log.exists() else [] for name, log in logs.items()}
    assert written == applied, f"the carriers logged {written}, but the workers were assigned {applied}"
    operations = sorted(operation for log in written.values() for operation in log)
    assert operations == sorted(row[0] for row in history), f"the carriers logged {operations}, not {history}"

    trace = [(job.host, job.work, job.outcome) for job in jobs]
    if len(scenario.routes) == 1:
        [(first, second)] = scenario.routes
        # A late rate wakes the quote that needs it, and its answer wakes the workflow.
        woken = [(second, "quote", "result"), (second, "ship", "suspended")] if scenario.late else []
        expected = [(first, "ship", "suspended"), *woken, (second, "book", "result"), (second, "ship", "result")]
        assert trace == expected, f"expected the jobs {expected}, got {trace}"
    else:
        # Both slots are free when the two orders arrive, so each worker starts one of them.
        started = {job.host for job in jobs if job.work == "ship"}
        assert started == logs.keys(), f"only {started} ran the workflow: {trace}"


async def check(scenario: Scenario, commands: Commands, artifact: Path) -> None:
    with TemporaryDirectory() as directory, scratch() as (db, url):
        logs = {name: Path(directory) / f"{name}.log" for name in commands}
        # The orders of the other check have no boxes.
        db.execute("DROP TABLE app.orders")
        db.execute("CREATE TABLE app.orders (id text, boxes int, zone text)")
        if not scenario.late:
            db.execute(RATES)
        # The orders wait in the runtime until the relays connect, which is after both workers are up.
        for order in scenario.orders:
            db.execute("INSERT INTO app.orders VALUES (%s, %s, %s)", (order.id, order.boxes, order.zone))
        subprocess.run([*RUNTIME, "install", str(artifact), "--url", url], check=True, timeout=60)
        jobs = await serve_orders(scenario, commands, artifact, url, logs, db)
        verify(scenario, jobs, logs, db)


async def lookup(commands: Commands, artifact: Path) -> None:
    """Each worker can look up a booking made by the other without issuing a second write."""
    left, right = commands.values()
    with TemporaryDirectory() as directory:
        log = Path(directory) / "carrier.log"
        connections: asyncio.Queue[ServerConnection] = asyncio.Queue()

        async def accept(socket: ServerConnection) -> None:
            await connections.put(socket)
            await socket.wait_closed()

        async with serve(accept, "127.0.0.1", 0, ping_interval=None) as server, asyncio.timeout(START):
            address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            async with (
                launched(*left, str(artifact), address, str(log)) as one,
                launched(*right, str(artifact), address, str(log)) as two,
            ):
                first, second = await connections.get(), await connections.get()
                hellos = [unnamed(await socket.recv(decode=False)) for socket in (first, second)]
                assert hellos[0] == hellos[1] and hellos[0].HasField("hello")
                for i, (writer, reader) in enumerate(((first, second), (second, first)), start=1):
                    request = pb.Act(
                        action="book",
                        key="A",
                        owner="ship:A",
                        operation=f"op-{i}",
                        target='{"boxes":3,"id":"A","zone":"West"}',
                    )
                    for epoch, (socket, kind) in enumerate(
                        ((reader, "inquire"), (writer, "act"), (reader, "inquire")), start=1
                    ):
                        job = pb.Frame(id=request.operation, assignment=pb.AssignmentId(slot=i, epoch=epoch))
                        (job.act if kind == "act" else job.inquire).CopyFrom(request)
                        await socket.send(job.SerializeToString())
                        raw = await socket.recv(decode=False)
                        answer = pb.Frame.FromString(raw)
                        assert answer.id == job.id and answer.assignment == job.assignment
                        if epoch == 1:
                            assert answer.outcome.HasField("unknown")
                        else:
                            assert answer.outcome == pb.Outcome(result='"truck-A"')
                await asyncio.gather(first.close(), second.close())
                assert await asyncio.gather(one.wait(), two.wait()) == [0, 0]
                assert log.read_text().splitlines() == ["op-1", "op-2"]


async def run(commands: Commands, artifact: Path) -> None:
    task = asyncio.current_task()
    assert task
    # A terminated check still drops its database and stops its processes, as an interrupted one does.
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    await lookup(commands, artifact)
    print("cross-language lookups: ok", flush=True)
    # Runs share one Materialize, so they take turns.
    for name, scenario in scenarios(commands).items():
        print(f"{name}: running", flush=True)
        await check(scenario, commands, artifact)
        print(f"{name}: ok", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(prog="tests.conformance.embedded.mixed", description=__doc__.splitlines()[0])
    parser.add_argument("artifact", type=Path, help="The built shipping application")
    parser.add_argument("--workers", nargs=2, choices=WORKERS, default=("python", "java"), help="Two different workers")
    opts = parser.parse_args()
    # The workers run from the root of the repository.
    artifact = opts.artifact.resolve(strict=True)
    commands = {name: WORKERS[name] for name in opts.workers}
    if len(commands) != 2:
        parser.error("choose two different workers")
    if "python" in commands and app.build_artifact() != artifact.read_bytes():
        parser.error(f"the Python application does not build {opts.artifact}")
    asyncio.run(run(commands, artifact))


if __name__ == "__main__":
    main()
