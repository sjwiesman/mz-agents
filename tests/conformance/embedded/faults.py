"""Kill, freeze and stop real worker processes at chosen moments, and check that nothing is lost or done twice.

The simulator strikes at any moment, but its workers live in one process and speak through a fake network. Here
the signals, the sockets, Materialize and the worker are real. A relay between them reads each frame, so it can
strike right before or after the one that matters. Every order meets its own fault:

    A  killed while it runs the workflow. The next worker is told to stop when the call to the carrier arrives
    B  killed when the call to the carrier arrives, before it reaches the carrier
    C  killed when the carrier has acted and the runtime does not know
    D  frozen while it runs the workflow, and resumed at the end
    E  frozen when the carrier has acted, and resumed at the end

The worker that is told to stop makes that call, reports the receipt and ends with status 0.

All workers share the log of the carrier, like processes that call one service. No order may appear there twice.
A lookup finds what C and E booked. Nobody can tell whether B was booked, so it has to stay unknown until a
person writes down what happened, as this check does.

At last the journal of the runtime runs again, and has to send the same frames.
"""

import argparse
import asyncio
import os
import signal
from collections import defaultdict
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory

from websockets.asyncio.client import connect
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.engine import Effect, Send
from mz_workflows_runtime.replay import replay
from tests.conformance.embedded.check import START, STEP, scratch
from tests.conformance.embedded.mixed import MAX_FRAME, WORKERS, launched, until
from tests.conformance.standalone.check import FAILURES, OUTPUT, POOLS, RUNTIME

FAULTS = {
    "A": (("run", signal.SIGKILL), ("call", signal.SIGTERM)),
    "B": (("call", signal.SIGKILL),),
    "C": (("acted", signal.SIGKILL),),
    "D": (("run", signal.SIGSTOP),),
    "E": (("acted", signal.SIGSTOP),),
}
# Workers that are up at the same time. A frozen one keeps its slot until its lease ends, so there are more slots.
CREW, SLOTS = 2, 5
# A job may take 30 seconds. After that the runtime gives up on a frozen worker, and another one starts over.
PATIENCE = START + 60
HISTORY = "SELECT owner, action, subkey, result FROM mw.operation_history WHERE status = 'result' ORDER BY owner"
UNKNOWN = "SELECT operation, owner FROM mw.unknown_outcomes"
# The receipt that a person writes down for B.
HAND = '"by hand"'


class Relay:
    """Passes the frames between each worker and the runtime, and strikes at the moments of each order."""

    def __init__(self, runtime: str):
        self.runtime = runtime
        self.pending = {order: list(strikes) for order, strikes in FAULTS.items()}
        self.processes: dict[str, asyncio.subprocess.Process] = {}
        self.frozen: list[asyncio.subprocess.Process] = []
        self.stopped: list[asyncio.subprocess.Process] = []
        # What the runtime sent on each connection.
        self.received: list[list[bytes]] = []
        self.resumed = asyncio.Event()

    def strikes(self, name: str, moment: str, owner: str) -> bool:
        strikes = self.pending.get(owner.removeprefix("ship:"))
        if not strikes or strikes[0][0] != moment:
            return False
        _, fault = strikes.pop(0)
        process = self.processes[name]
        os.killpg(process.pid, fault)
        if fault == signal.SIGSTOP:
            self.frozen.append(process)
        if fault == signal.SIGTERM:
            self.stopped.append(process)
        return True

    async def accept(self, worker: ServerConnection) -> None:
        assert worker.request
        name = worker.request.path.removeprefix("/")
        received: list[bytes] = []
        self.received.append(received)
        owner = moment = ""

        async def frames() -> None:
            nonlocal owner, moment
            async for raw in runtime:
                assert isinstance(raw, bytes)
                received.append(raw)
                frame = pb.Frame.FromString(raw)
                match frame.WhichOneof("message"):
                    case "invoke":
                        owner, moment = frame.invoke.owner, "run"
                    case "act":
                        owner, moment = frame.act.owner, "call"
                    case _:
                        moment = ""
                struck = moment and self.strikes(name, moment, owner)
                with suppress(ConnectionClosed):
                    await worker.send(raw)
                if struck and self.processes[name] in self.frozen:
                    await silence()

        async def silence() -> None:
            # The process answers no pings, so neither does the relay that stands in for it.
            runtime.transport.pause_reading()
            await self.resumed.wait()
            runtime.transport.resume_reading()

        async with connect(self.runtime, max_size=MAX_FRAME, ping_interval=None) as runtime:
            reader = asyncio.create_task(frames())
            # The runtime closes the connection of a worker that it gave up on.
            reader.add_done_callback(lambda _: asyncio.ensure_future(worker.close(1001)))
            try:
                async for raw in worker:
                    assert isinstance(raw, bytes)
                    if pb.Frame.FromString(raw).HasField("outcome") and self.strikes(name, "acted", owner):
                        if self.processes[name] not in self.frozen:
                            break
                        await silence()
                    # A frozen worker sends its answer after all, but nobody listens any more.
                    with suppress(ConnectionClosed):
                        await runtime.send(raw)
            except ConnectionClosed:
                pass  # A killed worker leaves without a close frame.
            finally:
                reader.cancel()


@asynccontextmanager
async def crew(relay: Relay, language: str, artifact: Path, address: str, log: Path) -> AsyncGenerator[None]:
    """Keep workers up as a supervisor does, with a new process for each one that is dead or frozen."""

    async def station(number: int, stack: AsyncExitStack) -> None:
        for attempt in range(sum(map(len, FAULTS.values())) + 1):
            name = f"{number}-{attempt}"
            command = (*WORKERS[language], str(artifact), f"{address}/{name}", str(log))
            process = await stack.enter_async_context(launched(*command))
            relay.processes[name] = process
            while process.returncode is None and process not in relay.frozen:
                await asyncio.sleep(0.05)
        raise AssertionError("workers end without a fault")

    async with AsyncExitStack() as stack:
        tasks = [asyncio.create_task(station(i, stack)) for i in range(CREW)]
        try:
            yield
        finally:
            # A failed check has not resumed the frozen workers, and their connections would never end.
            relay.resumed.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


async def rerun(journal: Path, received: list[list[bytes]]) -> None:
    """The runtime decides the same from its journal alone. A dead worker may have missed the last frames."""
    sent: dict[int, list[bytes]] = defaultdict(list)

    def see(effect: Effect) -> None:
        if isinstance(effect, Send):
            sent[effect.socket].append(effect.data)

    await replay(journal, see)
    for frames in filter(None, received):
        assert any(again[: len(frames)] == frames for again in sent.values()), "the replay sent other frames"


async def check(language: str, artifact: Path) -> None:
    with TemporaryDirectory() as directory, scratch() as (db, url):
        log, journal = Path(directory) / "carrier.log", Path(directory) / "journal"
        db.execute("DROP TABLE app.orders")
        db.execute("CREATE TABLE app.orders (id text, boxes int, zone text)")
        db.execute("INSERT INTO app.rates VALUES ('West', 4)")
        async with launched(*RUNTIME, "install", str(artifact), "--url", url) as install:
            assert await install.wait() == 0
        command = [*RUNTIME, "run", "--port", "0", "--workers", str(SLOTS), "--journal", str(journal), "--url", url]
        async with launched(*command, stdout=asyncio.subprocess.PIPE) as runtime:
            assert runtime.stdout
            async with asyncio.timeout(START):
                relay = Relay((await runtime.stdout.readline()).decode().strip())
            async with serve(relay.accept, "127.0.0.1", 0, max_size=MAX_FRAME, ping_interval=None) as server:
                address = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
                async with crew(relay, language, artifact, address, log):
                    db.execute("INSERT INTO app.orders SELECT chr(65 + i), 1, 'West' FROM generate_series(0, 4) i")
                    outputs = [(order, f"truck-{order}/4") for order in FAULTS if order != "B"]
                    alive = {"runtime": runtime}
                    await until(lambda: db.execute(OUTPUT).fetchall() == outputs, alive, PATIENCE, f"{outputs}")
                    assert not any(relay.pending.values()), f"no strike for {relay.pending}"
                    async with asyncio.timeout(STEP):
                        assert [await process.wait() for process in relay.stopped] == [0]
                    [(operation, owner)] = db.execute(UNKNOWN).fetchall()
                    assert owner == "ship:B" and operation not in log.read_text()
                    db.execute("INSERT INTO mw.settlements (operation, receipt) VALUES (%s, %s)", (operation, HAND))
                    outputs = sorted([*outputs, ("B", "by hand/4")])
                    await until(lambda: db.execute(OUTPUT).fetchall() == outputs, alive, STEP, f"{outputs}")
                    for process in relay.frozen:
                        os.killpg(process.pid, signal.SIGCONT)
                    relay.resumed.set()
                    # What the resumed workers still say has this long to do damage.
                    await asyncio.sleep(2)
                    receipts = {order: f'"truck-{order}"' for order in FAULTS} | {"B": HAND}
                    booked = [(f"ship:{order}", "book", order, receipt) for order, receipt in receipts.items()]
                    assert db.execute(HISTORY).fetchall() == booked
                    assert db.execute(OUTPUT).fetchall() == outputs
                    assert db.execute(POOLS).fetchall() == [("trucks", "all", 5, 5)]
                    assert db.execute(FAILURES).fetchall() == []
                    calls = log.read_text().splitlines()
                    assert len(calls) == len(set(calls)) == len(FAULTS) - 1, f"the carrier got {calls}"
                    assert runtime.returncode is None
                    runtime.send_signal(signal.SIGINT)
                    await runtime.wait()
        await rerun(journal, relay.received)


async def run(languages: list[str], artifact: Path) -> None:
    task = asyncio.current_task()
    assert task
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    for language in languages:
        print(f"{language}: running", flush=True)
        await check(language, artifact)
        print(f"{language}: ok", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(prog="tests.conformance.embedded.faults", description=__doc__.splitlines()[0])
    parser.add_argument("artifact", type=Path, help="The built shipping application")
    parser.add_argument("--workers", nargs="+", choices=WORKERS, default=list(WORKERS), help="The languages to check")
    opts = parser.parse_args()
    asyncio.run(run(opts.workers, opts.artifact.resolve(strict=True)))


if __name__ == "__main__":
    main()
