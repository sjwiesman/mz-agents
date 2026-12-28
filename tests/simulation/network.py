"""Worker processes, their workers and the sockets.

A process is that of the SDK, with one connection for all of its workers. Here its workers can also come and go one
by one, which gives the runtime more orders than the SDK does. All of them run in the event loop of the simulator,
so nothing here shows a mistake between threads.

A process that is killed says nothing more. One that is cut off lets its jobs end, although nobody hears of it. The
runtime sees the same closed connection in both cases. A supervisor starts either of them again.
"""

import asyncio
from collections import defaultdict, deque
from collections.abc import Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import replace
from itertools import count
from types import SimpleNamespace
from typing import Any

from websockets.exceptions import ConnectionClosedError

from mz_workflows import App
from mz_workflows.sdk.process import Process, Seat, Tasks
from mz_workflows.sdk.worker import _work
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import LEAVE, SUBPROTOCOL
from mz_workflows_host import host_pb2 as host
from mz_workflows_runtime.journal import Connected

from .clock import Jitter, now, sleep
from .corrupt import choices, corrupt
from .proposals import Frame
from .schedule import Fault, Schedule, Worker

# The worker for which the current code runs.
PEER: ContextVar["Peer"] = ContextVar("peer")
# Its place in the process. Code can outlive its place, when a job takes too long.
CHAIR: ContextVar["Chair"] = ContextVar("chair")
# The process for which the current code runs, on either side of its connection.
LIFE: ContextVar["Life"] = ContextVar("life")
# How the runtime sends a worker away that never got a slot.
REFUSED = (host.Over.CAUSE_REFUSED, host.Over.CAUSE_FULL)


# With a rate, whoever writes waits while the other side has not read this much.
BUFFER = 256


def closed() -> ConnectionClosedError:
    return ConnectionClosedError(None, None)


class Lane:
    """One direction of a connection. Frames keep their order and take time."""

    def __init__(self, jitter: Jitter, label: str, rate: int):
        self.jitter, self.label, self.rate = jitter, label, rate
        self.queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self.flying: deque[bytes | None] = deque()
        self.due = 0.0
        # The bytes that nobody has read, and whether there is room for more.
        self.size = 0
        self.room = asyncio.Event()
        self.room.set()
        self.lost = False
        self.ended = False

    def put(self, data: bytes | None):
        loop = asyncio.get_running_loop()
        self.due = max(self.due, loop.time() + self.jitter.ms(self.label, 1, 15) / 1000)
        if self.rate and data:
            self.due += len(data) / self.rate / 1000
            self.size += len(data)
            if self.size > BUFFER:
                self.room.clear()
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
        if self.rate:
            self.size -= len(data)
            if self.size <= BUFFER:
                self.room.set()
        return data


class End:
    """What either side holds of a connection. It has the interface of a websocket."""

    request = SimpleNamespace(path="/connect")
    subprotocol = SUBPROTOCOL

    def __init__(self, wire: "Wire", inward: Lane, outward: Lane):
        self.wire, self.inward, self.outward = wire, inward, outward

    @property
    def transport(self):
        return SimpleNamespace(abort=self._abort)

    def _abort(self):
        self.wire.aborted = self.wire.open
        self.wire.drop()

    async def thaw(self):
        # All workers share these gates. The provider and the server keep running.
        while self is self.wire.client and now() < self.wire.frozen_until:
            await sleep(self.wire.frozen_until - now())

    async def recv(self) -> bytes:
        try:
            await self.thaw()
            data = await self.inward.get()
            await self.thaw()
            return data
        except ConnectionClosedError:
            self.outward.room.set()
            raise

    async def send(self, data: bytes):
        await self.thaw()
        if self.wire.open and not self.inward.ended:
            self.outward.put(data)
            await self._room()
        elif self is not self.wire.server or not self.wire.dropped or self.inward.ended:
            raise closed()
        # Otherwise the runtime has not heard yet, and sends into the void.

    async def _room(self):
        """Wait like a socket whose buffer is full, until this side hears that the connection is over."""
        if not self.outward.room.is_set():
            self.wire.reached(f"{'the runtime' if self is self.wire.server else 'a process'} waited to write")
            await self.outward.room.wait()
            if self.inward.ended or not self.wire.open:
                raise closed()

    async def close(self, code: int = 1000, reason: str = ""):
        if self.wire.open:
            self.wire.open = False
            self.wire.reason = reason
            # What was sent before the close still arrives.
            self.outward.put(None)
            self.outward.room.set()
            self.inward.end()

    def __aiter__(self):
        return self

    async def __anext__(self) -> bytes:
        try:
            return await self.recv()
        except ConnectionClosedError:
            raise StopAsyncIteration from None


class Wire:
    def __init__(self, jitter: Jitter, name: str, rate: int, reached: Callable[[str], None]):
        self.reached = reached
        self.frozen_until = 0
        self.open = True
        self.dropped = False
        # Whether the runtime has given up on the process.
        self.aborted = False
        self.reason = ""
        up, down = Lane(jitter, f"{name} up", rate), Lane(jitter, f"{name} down", rate)
        self.server, self.client = End(self, up, down), End(self, down, up)

    def drop(self, hear: int = 0):
        """Lose the connection. The runtime hears of it after a while."""
        if self.open:
            self.open, self.dropped = False, True
            self.client.inward.end()
            self.client.outward.room.set()
            self.server.inward.lost = True
            asyncio.get_running_loop().call_later(hear / 1000, self.server.inward.queue.put_nowait, None)


class Network:
    """Every worker of a run, and the address at which the runtime listens."""

    def __init__(
        self,
        schedule: Schedule,
        jitter: Jitter,
        reached: Callable[[str], None],
        broke: Callable[[str, str], None],
    ):
        self.schedule, self.jitter, self.reached, self.broke = schedule, jitter, reached, broke
        self.handler: Callable[[Any], Any] | None = None
        self.peers: list[Peer] = []
        self.houses: dict[int, House] = {}
        # Each life of a process gets the next number.
        self.numbers = count(1)
        # The life in which every worker was that the listener ever saw, by the number that the listener gave it.
        self.homes: dict[int, int] = {}
        self.tasks: list[asyncio.Task] = []
        self.refusals: list[str] = []
        # The workers that were asked to leave, had no fault of their own and still lost something.
        self.rude: list[str] = []
        self.calm = False
        # Each lane of the listener, by the number that the listener gave it.
        self.chairs: dict[int, Chair] = {}
        # The frames that a fault changed. Each says how far it got.
        self.altered: list[Frame] = []
        self.fired: set[tuple[int, Fault]] = set()
        # What each worker wanted to write, over all its lives.
        self.sent: defaultdict[int, list[bytes]] = defaultdict(list)
        self.points: list[tuple[int, str, int]] = []
        self.forged: set[tuple[str, str]] = set()

    @asynccontextmanager
    async def serve(self, handler, host: str, port: int, **_):
        self.handler = handler
        yield SimpleNamespace(sockets=[SimpleNamespace(getsockname=lambda: (host, 1))])
        self.handler = None

    @asynccontextmanager
    async def connect(self, url: str, **_):
        life = LIFE.get()
        if self.handler is None:
            raise closed()
        wire = life.wire = Wire(self.jitter, f"process {life.house.number}", self.schedule.rate, self.reached)
        self.tasks.append(asyncio.create_task(self._accept(self.handler, life, wire)))
        try:
            yield wire.client
        finally:
            await wire.client.close()

    def connected(self, worker: int, process: int) -> Connected:
        # Lanes open in one order on both sides.
        life = LIFE.get()
        self.homes[worker] = life.number
        self.chairs[worker] = life.opened.popleft()
        return Connected(worker, process)

    async def _accept(self, handler, life: "Life", wire: Wire):
        await handler(wire.server)
        if wire.aborted and not life.hurt:
            self.broke("connected", f"process {life.house.number} read everything in time and was cut off")
        await wire.server.close()

    def crash(self, number: int):
        """What a segmentation fault or an endless allocation in user code does. No frame leaves after it."""
        # They are in the order in which they started.
        [peer] = [peer for peer in self.peers if peer.number == number]
        peer.act(Fault(number, "code", 0, "kill"))

    def start(self, number: int, app: App, worker: Worker, faults: tuple[Fault, ...]):
        # A worker without a process number gets a process of its own.
        of = worker.process or -number - 1
        if of not in self.houses:
            self.houses[of] = House(self, of)
        peer = Peer(self.houses[of], number, app, worker, faults)
        self.peers.append(peer)
        peer.house.move_in(peer)
        self.tasks.append(asyncio.create_task(peer.watch()))
        if worker.until:
            self.tasks.append(asyncio.create_task(peer.leave()))


class House:
    """A supervisor that runs one process, and starts it again whenever it ends."""

    def __init__(self, network: Network, number: int):
        self.network, self.number = network, number
        self.peers: list[Peer] = []
        self.life: Life | None = None
        self.arrived = asyncio.Event()
        network.tasks.append(asyncio.create_task(self.run()))

    def move_in(self, peer: "Peer"):
        self.peers.append(peer)
        self.arrived.set()
        if self.life:
            self.life.hire()

    @property
    def staying(self) -> list["Peer"]:
        return [peer for peer in self.peers if not peer.stop.is_set()]

    async def run(self):
        while True:
            await self.arrived.wait()
            if not self.staying:
                self.arrived.clear()
                continue
            life = self.life = Life(self)
            LIFE.set(life)
            life.task = asyncio.create_task(life.run())
            # A process that is dead does not wait for its own cleanup.
            dead = asyncio.create_task(life.dead.wait())
            await asyncio.wait([life.task, dead], return_when=asyncio.FIRST_COMPLETED)
            dead.cancel()
            self.life = None
            if life.task.done() and not life.task.cancelled() and (error := life.task.exception()):
                self.network.reached(f"process ended by {type(error).__name__}")
            for peer in self.peers:
                if peer.chair and peer.stop.is_set() and not life.hurt and not peer.hurt:
                    self.network.rude.append(f"worker {peer.number} was leaving, and its process ended")
                peer.chair = None
            await sleep(self.network.schedule.restart)


class Life(Process):
    """One process from its start to its end."""

    def __init__(self, house: House):
        super().__init__("sim", self.employ, workers=len(house.staying), spawn=Tasks())
        self.house, self.network = house, house.network
        self.number = next(self.network.numbers)
        self.wire: Wire | None = None
        self.task: asyncio.Task[None]
        self.dead = asyncio.Event()
        # Whether a fault hit the process.
        self.hurt = False
        # The lanes of which the runtime has not heard yet.
        self.opened: deque[Chair] = deque()

    def open(self, seat: Seat, hello: bytes, goodbye: bytes):
        super().open(seat, hello, goodbye)
        if seat.number:
            assert isinstance(seat, Chair)
            self.opened.append(seat)

    async def employ(self, seat: Seat):
        assert isinstance(seat, Chair)
        PEER.set(seat.peer)
        CHAIR.set(seat)
        await _work(seat.peer.app.bindings, str(seat.peer.worker.code), self.network.schedule.batch, seat)

    def hire(self, initial: bool = False):
        """The first worker without a place takes it."""
        self.workers = max(len(self.house.staying), 1)
        if self.draining or not (free := [peer for peer in self.house.staying if not peer.chair]):
            return
        peer = free[0]
        peer.chair, peer.hurt = Chair(self, initial, peer), False
        self.seat(peer.chair)

    def finished(self, seat: Seat, error: BaseException | None):
        # The rest of a dead process ends without a word, and so does everything at the end of a run.
        if self.dead.is_set() or isinstance(error, asyncio.CancelledError):
            self.seats.discard(seat)
            self.changed.set()
            return
        super().finished(seat, error)
        self.vacate(seat)

    def _over(self, seat: Seat, over: host.Over):
        assert isinstance(seat, Chair)
        if over.reason and over.cause != host.Over.CAUSE_LEFT:
            self.network.refusals.append(over.reason)
        healthy = not self.hurt and not seat.peer.hurt
        # It leaves with nothing in its hands.
        goodbye = over.cause == host.Over.CAUSE_LEFT and not seat.busy
        if seat.leaving and healthy and not goodbye and over.cause not in REFUSED:
            self.network.rude.append(f"worker {seat.peer.number} was leaving and ended with {over.reason!r}")
        super()._over(seat, over)
        self.vacate(seat)

    def vacate(self, seat: Seat):
        assert isinstance(seat, Chair)
        if seat.over and seat.peer.chair is seat:
            seat.peer.chair = None

    def die(self, ms: int):
        if len(self.numbered) > 1:
            self.network.reached("a process died with several workers")
        self.hurt = True
        if self.wire:
            self.wire.drop(ms)
        for seat in self.seats:
            assert isinstance(seat, Chair)
            seat.dead = True
            if seat.task:
                seat.task.cancel()
        self.task.cancel()
        self.dead.set()


class Chair(Seat):
    """The place of one worker, where faults strike."""

    def __init__(self, life: Life, initial: bool, peer: "Peer"):
        super().__init__(life, initial)
        self.life, self.peer = life, peer
        self.dead = False
        # What it wrote and the runtime has not read.
        self.written: deque[Frame] = deque()

    async def open(self, hello: bytes, goodbye: bytes):
        first, *others = await self.peer.send(hello)
        self.written.append(first)
        await super().open(first.data, goodbye)
        for frame in others:
            await self._write(frame)
        self.peer.follow()

    async def send(self, message: bytes, /):
        for frame in await self.peer.send(message):
            await self._write(frame)
        self.peer.follow()

    async def _write(self, frame: Frame):
        self.written.append(frame)
        await super().send(frame.data)

    def heard(self, data: bytes) -> Frame | None:
        """Which message the runtime has read. The process itself says goodbye."""
        if data == LEAVE:
            return None
        frame = self.written.popleft()
        assert frame.data == data, "the simulator took one lane for another"
        frame.outcome = "ignored"
        return frame

    async def recv(self) -> bytes:
        data = await super().recv()
        if self.leaving and pb.Frame.FromString(data).WhichOneof("message") in ("invoke", "act"):
            self.life.network.reached("a job reached a worker that was leaving")
        await self.peer.strike("recv")
        return data


class Peer:
    """One worker of the schedule. Whenever it ends another one takes its place, until somebody removes it."""

    def __init__(self, house: House, number: int, app: App, worker: Worker, faults: tuple[Fault, ...]):
        self.house, self.network = house, house.network
        self.number, self.app, self.worker, self.faults = number, app, worker, faults
        # Set once the worker shall go for good.
        self.stop = asyncio.Event()
        # Its place in the process, until the runtime has ended it.
        self.chair: Chair | None = None
        # Whether a fault hit it in this place.
        self.hurt = False
        self.counts: dict[str, int] = {}
        self.sent = self.network.sent[number]

    async def leave(self):
        """Go for good at the time of the schedule. Nobody starts it again."""
        await sleep(max(self.worker.until - now(), 0))
        self.stop.set()
        life = self.house.life
        if life and life.wire and self.network.schedule.rate and not self.worker.killed:
            self.network.reached("a worker left on a slow connection")
            if not life.wire.client.outward.room.is_set() or not life.wire.server.outward.room.is_set():
                self.network.reached("a worker left with a full buffer")
        if self.worker.killed:
            self.act(Fault(self.number, "until", 0, "kill"))
        elif life and not self.house.staying:
            life.drain()
        elif life and self.chair:
            life.release(self.chair)

    async def watch(self):
        """Carry out the faults that have a time instead of an event."""
        for fault in sorted((f for f in self.faults if f.event == "at"), key=lambda f: f.nth):
            await sleep(max(fault.nth - now(), 0))
            if not self.network.calm:
                self.act(fault)

    def act(self, fault: Fault):
        self.network.reached(f"{fault.action} at {fault.event}")
        if (life := self.house.life) is None or life.dead.is_set():
            return
        self.hurt = True
        if fault.action == "kill":
            self.network.reached("killed a live process")
            life.die(fault.ms)
        elif fault.action == "freeze" and life.wire and life.wire.open and fault.ms:
            life.hurt = True
            life.wire.frozen_until = max(now() + fault.ms, life.wire.frozen_until)
            self.network.reached("froze a shared connection" if len(life.numbered) > 1 else "froze a connection")
        elif fault.action == "cut" and life.wire and life.wire.open:
            self.network.reached("cut a live connection")
            life.hurt = True
            life.wire.drop(fault.ms)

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
        if CHAIR.get().dead:
            await asyncio.get_running_loop().create_future()
        n = self.counts[event] = self.counts.get(event, 0) + 1
        if not self.network.calm:
            self.network.points.append((self.number, event, n))
        due = [] if self.network.calm else [f for f in self.faults if (f.event, f.nth) == (event, n) and not f.field]
        self.network.fired.update((self.number, fault) for fault in due)
        for fault in due:
            self.act(fault)
            if fault.action == "kill":
                # The cancellation arrives here, so nothing after this line happens.
                await asyncio.get_running_loop().create_future()
            if fault.action == "stall":
                await sleep(fault.ms)
        if (wire := CHAIR.get().life.wire) is not None:
            await wire.client.thaw()
        return due

    def named(self, data: bytes) -> list[Fault]:
        """The faults that name a change, once this is the nth message that allows it."""
        wanted = [] if self.network.calm else [fault for fault in self.faults if fault.field]
        found = []
        possible = choices(data) if wanted else {}
        for field in {fault.field for fault in wanted} & possible.keys():
            n = self.counts[field] = self.counts.get(field, 0) + 1
            found += [replace(f, ms=possible[field]) for f in wanted if (f.field, f.nth) == (field, n)]
            self.network.fired.update((self.number, f) for f in wanted if (f.field, f.nth) == (field, n))
        return found

    async def send(self, data: bytes) -> list[Frame]:
        if self.network.schedule.workload == "keys":
            from .keys import old_worker

            old = old_worker(data)
            # The runtime may end a worker for what it says, even one that is about to leave.
            self.hurt = self.hurt or old != data
            data = old
        if len(data) > 1 << 16:
            self.network.reached("a worker sent a multi-piece frame")
        if len(data) > 1 << 20:
            self.network.reached("a worker exceeded its initial credit")
        frames, label = [data], ""
        due = await self.strike("send")
        self.sent.append(data)
        for fault in [*due, *self.named(data)]:
            match fault.action:
                case "garbage":
                    frames = [b"\xff\xff\xff\xff"]
                case "empty":
                    frames = [b""]
                case "truncate":
                    frames = [data[: len(data) // 2]]
                case "corrupt":
                    changed, label = corrupt(data, fault.ms)
                    frames = [changed]
                case "repeat":
                    frames = [data, data]
                case "previous" if len(self.sent) > 1:
                    frames = [self.sent[-2], data]
                case _:
                    continue
            label = label if fault.action == "corrupt" else fault.action
            if frames == [data]:
                self.network.reached("a fault left the bytes alone")
        if frames == [data]:
            return [Frame(data, data, self.counts["send"])]
        self.network.reached("altered a frame")
        if label not in ("garbage", "empty", "truncate", "repeat", "previous"):
            hello, sent = pb.Frame.FromString(frames[0]).hello, pb.Frame.FromString(data)
            if sent.HasField("hello") and hello.code and hello.code != str(self.worker.code):
                self.network.forged.add((hello.manifest, hello.code))
        written = []
        for i, frame in enumerate(frames):
            # The good copy of a pair stays good. The other one is what the fault added.
            extra = len(frames) == 1 or i == (1 if label == "repeat" else 0)
            written.append(Frame(data, frame, self.counts["send"], label if extra else ""))
        self.network.altered.extend(frame for frame in written if frame.change)
        return written
