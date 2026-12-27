"""Worker processes and their sockets.

A process that is killed never runs again. One that is cut off keeps running, cancels the call that it has
started and connects again. The runtime sees the same closed connection in both cases.
"""

import asyncio
from collections import deque
from collections.abc import Callable
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

from websockets.exceptions import ConnectionClosedError

from mz_workflows import App
from mz_workflows.sdk.worker import serve
from mz_workflows_contracts.protocol import runtime_pb2 as pb

from .clock import Jitter, now, sleep
from .corrupt import corrupt
from .schedule import Fault, Schedule, Worker

# The process in which the current code runs.
PROCESS: ContextVar["Process"] = ContextVar("process")
# How the runtime sends a worker away that never got a slot.
REFUSED = ("no slot is free", "build ", "another worker runs other code")


def closed() -> ConnectionClosedError:
    return ConnectionClosedError(None, None)


class Lane:
    """One direction of a connection. Frames keep their order and take time."""

    def __init__(self, jitter: Jitter, label: str):
        self.jitter, self.label = jitter, label
        self.queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self.flying: deque[bytes | None] = deque()
        self.due = 0.0
        self.lost = False
        self.ended = False

    def put(self, data: bytes | None):
        loop = asyncio.get_running_loop()
        self.due = max(self.due, loop.time() + self.jitter.ms(self.label, 1, 15) / 1000)
        # Timers of the same time fire in any order, so a timer does not carry its frame.
        self.flying.append(data)
        loop.call_at(self.due, self._deliver)

    def _deliver(self):
        data = self.flying.popleft()
        if not self.lost:
            self.queue.put_nowait(data)

    def end(self):
        """Report the end of the connection, and nothing that was still on its way."""
        if not self.lost:
            self.lost = True
            self.queue.put_nowait(None)

    async def get(self) -> bytes:
        data = None if self.ended else await self.queue.get()
        if data is None:
            self.ended = True
            raise closed()
        return data


class End:
    """What either side holds of a connection. It has the interface of a websocket."""

    request = SimpleNamespace(path="/connect")

    def __init__(self, wire: "Wire", inward: Lane, outward: Lane):
        self.wire, self.inward, self.outward = wire, inward, outward

    async def recv(self) -> bytes:
        return await self.inward.get()

    async def send(self, data: bytes):
        if self.wire.open and not self.inward.ended:
            self.outward.put(data)
        elif self is not self.wire.server or not self.wire.dropped or self.inward.ended:
            raise closed()
        # Otherwise the runtime has not heard yet, and sends into the void.

    async def close(self, code: int = 1000, reason: str = ""):
        if self.wire.open:
            self.wire.open = False
            self.wire.reason = reason
            # What was sent before the close still arrives.
            self.outward.put(None)
            self.inward.end()

    def __aiter__(self):
        return self

    async def __anext__(self) -> bytes:
        try:
            return await self.recv()
        except ConnectionClosedError:
            raise StopAsyncIteration from None


class Wire:
    def __init__(self, jitter: Jitter, name: str):
        self.open = True
        self.dropped = False
        self.reason = ""
        up, down = Lane(jitter, f"{name} up"), Lane(jitter, f"{name} down")
        self.server, self.client = End(self, up, down), End(self, down, up)

    def drop(self, hear: int = 0):
        """Lose the connection. The runtime hears of it after a while."""
        if self.open:
            self.open, self.dropped = False, True
            self.client.inward.end()
            self.server.inward.lost = True
            asyncio.get_running_loop().call_later(hear / 1000, self.server.inward.queue.put_nowait, None)


class Network:
    """Every worker of a run, and the address at which the runtime listens."""

    def __init__(self, schedule: Schedule, jitter: Jitter, reached: Callable[[str], None]):
        self.schedule, self.jitter, self.reached = schedule, jitter, reached
        self.handler: Callable[[Any], Any] | None = None
        self.processes: list[Process] = []
        self.tasks: list[asyncio.Task] = []
        self.refusals: list[str] = []
        # The workers that were asked to leave, had no fault of their own and still lost something.
        self.rude: list[str] = []
        self.calm = False

    @asynccontextmanager
    async def serve(self, handler, host: str, port: int, **_):
        self.handler = handler
        yield SimpleNamespace(sockets=[SimpleNamespace(getsockname=lambda: (host, 1))])
        self.handler = None

    @asynccontextmanager
    async def connect(self, url: str, **_):
        process = PROCESS.get()
        if self.handler is None:
            raise closed()
        wire = process.wire = Wire(self.jitter, f"worker {process.number}")
        self.tasks.append(asyncio.create_task(self._accept(self.handler, wire)))
        try:
            yield Socket(process, wire.client)
        finally:
            await wire.client.close()

    async def _accept(self, handler, wire: Wire):
        await handler(wire.server)
        await wire.server.close()

    def crash(self, number: int):
        """What a segmentation fault or an endless allocation in user code does. No frame leaves after it."""
        self.processes[number].act(Fault(number, "code", 0, "kill"))

    def start(self, number: int, app: App, peer: Worker, faults: tuple[Fault, ...]):
        process = Process(self, number, app, peer, faults)
        self.processes.append(process)
        process.task = asyncio.create_task(process.run())
        self.tasks.append(asyncio.create_task(process.watch()))
        if peer.until:
            self.tasks.append(asyncio.create_task(process.leave()))


class Socket:
    """The worker's side, where faults strike."""

    def __init__(self, process: "Process", end: End):
        self.process, self.end = process, end

    async def send(self, data: bytes):
        for frame in await self.process.send(data):
            await self.end.send(frame)
        self.process.follow()

    async def recv(self) -> bytes:
        data = await self.end.recv()
        if self.process.stop.is_set() and pb.Frame.FromString(data).WhichOneof("message") in ("invoke", "act"):
            self.process.network.reached("a job reached a worker that was leaving")
        await self.process.strike("recv")
        return data

    def __aiter__(self):
        return self

    async def __anext__(self) -> bytes:
        try:
            return await self.recv()
        except ConnectionClosedError:
            raise StopAsyncIteration from None


class Process:
    """One worker that a supervisor starts again whenever it ends, until somebody removes it."""

    def __init__(self, network: Network, number: int, app: App, peer: Worker, faults: tuple[Fault, ...]):
        self.network, self.number, self.app, self.peer, self.faults = network, number, app, peer, faults
        # Set once the worker shall go for good.
        self.stop = asyncio.Event()
        # Whether a fault hit the current life.
        self.hurt = False
        self.counts: dict[str, int] = {}
        self.wire: Wire | None = None
        self.sent: list[bytes] = []
        self.killed = False
        self.task: asyncio.Task

    async def run(self):
        PROCESS.set(self)
        while not self.stop.is_set():
            self.killed = self.hurt = False
            batch, code = self.network.schedule.batch, str(self.peer.code)
            life = asyncio.create_task(serve(self.app, "sim", batch_size=batch, code=code, stop=self.stop))
            self.life = life
            await asyncio.wait([life])
            if not life.cancelled() and (error := life.exception()):
                self.network.reached(f"worker ended by {type(error).__name__}")
            reason = self.wire.reason if self.wire else ""
            if reason and reason != "goodbye":
                self.network.refusals.append(reason)
            failed = life.cancelled() or life.exception() is not None or reason != "goodbye"
            if self.stop.is_set() and not self.hurt and not reason.startswith(REFUSED) and failed:
                self.network.rude.append(f"worker {self.number} ended with {life!r} and {reason!r}")
            with suppress(TimeoutError):
                await asyncio.wait_for(self.stop.wait(), self.network.schedule.restart / 1000)

    async def leave(self):
        """Go for good at the time of the schedule. Nobody starts the process again."""
        await sleep(max(self.peer.until - now(), 0))
        if self.peer.killed:
            self.act(Fault(self.number, "until", 0, "kill"))
        self.stop.set()

    async def watch(self):
        """Carry out the faults that have a time instead of an event."""
        for fault in sorted((f for f in self.faults if f.event == "at"), key=lambda f: f.nth):
            await sleep(max(fault.nth - now(), 0))
            if not self.network.calm:
                self.act(fault)

    def act(self, fault: Fault):
        self.network.reached(f"{fault.action} at {fault.event}")
        self.hurt = True
        if fault.action == "kill":
            self.killed = True
            if self.wire:
                self.wire.drop(fault.ms)
            self.life.cancel()
        elif fault.action == "cut" and self.wire:
            self.wire.drop(fault.ms)

    def follow(self):
        """Carry out the faults that come some time after a frame. The frame still arrives."""
        for fault in self.faults:
            if (fault.event, fault.nth) == ("sent", self.counts["send"]):
                asyncio.get_running_loop().call_later(fault.ms / 1000, self.late, replace(fault, ms=0))

    def late(self, fault: Fault):
        if not self.network.calm:
            self.act(fault)

    async def strike(self, event: str) -> list[Fault]:
        """Count one event. Return the faults that change a frame, after carrying out the others."""
        if self.killed:
            await asyncio.get_running_loop().create_future()
        n = self.counts[event] = self.counts.get(event, 0) + 1
        due = [] if self.network.calm else [f for f in self.faults if (f.event, f.nth) == (event, n)]
        for fault in due:
            self.act(fault)
            if fault.action == "kill":
                # The cancellation arrives here, so nothing after this line happens.
                await asyncio.get_running_loop().create_future()
            if fault.action == "stall":
                await sleep(fault.ms)
        return due

    async def send(self, data: bytes) -> list[bytes]:
        frames = [data]
        for fault in await self.strike("send"):
            match fault.action:
                case "garbage":
                    frames = [b"\xff\xff\xff\xff"]
                case "empty":
                    frames = [b""]
                case "truncate":
                    frames = [data[: len(data) // 2]]
                case "corrupt":
                    frames = [corrupt(data, fault.ms)]
                case "repeat":
                    frames = [data, data]
                case "previous" if self.sent:
                    frames = [self.sent[-1], data]
        self.sent.append(data)
        return frames
