"""Run the workers of one process over one connection.

The process owns the socket. Each worker owns an event loop, a session of the core and one job at a time.

    connection loop                     loop of worker 1        loop of worker 2
    reader   socket -> link    ──tell──▶ Seat.deliver            Seat.deliver
    writer   link -> socket    ◀──tell── Process.send            Process.send

`tell` is the only way from one side to the other, so the link and everything else in Process belong to the
connection loop, and everything in Seat to the loop of its worker. A single worker shares the loop of the
connection. tell is then a plain call and the process has no other thread.

A worker that blocks its loop holds up nobody else. Python code that never lets go of the interpreter lock does.
"""

import asyncio
import faulthandler
import logging
import os
import sys
import threading
import traceback
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine, Generator
from contextlib import contextmanager, suppress
from contextvars import copy_context
from decimal import getcontext, setcontext
from typing import Any

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, ConnectionClosedOK
from websockets.typing import Subprotocol

from mz_workflows_contracts.protocol.session import SUBPROTOCOL, ProtocolError
from mz_workflows_host import _native, host_pb2 as pb

log = logging.getLogger(__name__)

# The runtime accepts no more from one process.
MAX_WORKERS = 1024
# The runtime sends no larger message.
MESSAGE = 65 << 10
# How long to wait before another worker takes the place of one that failed, or that the runtime had no room for.
PAUSE = 1.0
FULL = 10.0
# How long the jobs may go on when nobody can hear their answers any more, and then their cleanup.
GRACE = 10.0
CLEANUP = 1.0
# How long the connection may stand still while another thread has the interpreter lock.
FROZEN = 60.0


class Refused(ConnectionError):
    """The runtime takes no worker with this build or code."""


class WorkerFailed(RuntimeError):
    """The workers of this process keep failing, or do not stop."""


class Over(Exception):
    """The runtime has ended this worker."""


def tell(loop: asyncio.AbstractEventLoop | None, what: Callable[..., object], *args: Any) -> None:
    """Call a function in the event loop that owns its data, in the order of the calls."""
    if loop is None:
        return  # A worker that has not begun asks as soon as it does.
    try:
        here = asyncio.get_running_loop()
    except RuntimeError:
        here = None
    if here is loop:
        what(*args)
    else:
        # A loop that has ended needs to know nothing.
        with suppress(RuntimeError):
            loop.call_soon_threadsafe(what, *args)


class Seat:
    """One worker's side of the connection. It has the methods of a socket that a job needs."""

    def __init__(self, process: "Process", initial: bool):
        self.process = process
        # These belong to the process. number is that of the link, and quiet says for each frame that is on its
        # way whether the worker knows nothing of it.
        self.initial = initial
        self.number = 0
        self.goodbye = b""
        self.quiet: deque[bool] = deque()
        self.over = self.finished = self.busy = self.leaving = False
        # These belong to the worker.
        self.loop: asyncio.AbstractEventLoop | None = None
        self.task: asyncio.Task[None] | None = None
        self.frames: deque[bytes] = deque()
        self.unsent = 0
        self.end: Exception | None = None
        self.waiter: asyncio.Future[None] | None = None

    # The worker calls these.

    async def open(self, hello: bytes, goodbye: bytes) -> None:
        """Enter with this frame. goodbye is the one that asks for leave."""
        tell(self.process.loop, self.process.open, self, hello, goodbye)

    async def send(self, message: bytes, /) -> None:
        """Hand a frame over once the one before it has left."""
        while self.unsent and self.end is None:
            await self._wait()
        if self.end is not None:
            raise self.end
        self.unsent += 1
        tell(self.process.loop, self.process.send, self, message)

    async def recv(self) -> bytes:
        while not self.frames:
            if self.end is not None:
                raise self.end
            await self._wait()
        return self.frames.popleft()

    def job(self, busy: bool) -> None:
        """Say that a job starts, or that it has ended well and its last frames follow."""
        tell(self.process.loop, self.process.job, self, busy)

    async def _wait(self) -> None:
        self.waiter = asyncio.get_running_loop().create_future()
        await self.waiter

    # The process tells these.

    def deliver(self, frame: bytes) -> None:
        self.frames.append(frame)
        self._wake()

    def sent(self) -> None:
        self.unsent -= 1
        self._wake()

    def stop(self, why: Exception) -> None:
        self.end = self.end or why
        self._wake()

    def _wake(self) -> None:
        if self.waiter and not self.waiter.done():
            self.waiter.set_result(None)


type Spawn = Callable[[Coroutine[Any, Any, None]], None]


class Tasks:
    """Run the workers in the loop of the connection."""

    def __init__(self):
        self.running: set[asyncio.Task[None]] = set()

    def __call__(self, worker: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(worker)
        self.running.add(task)
        task.add_done_callback(self.running.discard)


NAME = "mz-worker"


def threads(worker: Coroutine[Any, Any, None]) -> None:
    """Run a worker in a thread and an event loop of its own."""

    def run() -> None:
        # A copy of the settings still shares this object, and arithmetic changes it.
        setcontext(getcontext().copy())
        asyncio.run(worker)

    # A new thread has no settings of its own, such as the precision of decimals. Without these the same code
    # could give another answer. A thread that hangs must not keep the process alive.
    thread = threading.Thread(target=copy_context().run, args=(run,), name=NAME, daemon=True)
    thread.start()


def watch(loop: asyncio.AbstractEventLoop) -> None:
    """Say where the process is stuck, and end it, if one thread keeps the interpreter lock.

    Nothing else can run then, not even the answer to a ping. The timer is a thread without that lock.
    """
    faulthandler.dump_traceback_later(FROZEN, exit=True)
    loop.call_later(FROZEN / 10, watch, loop)


@contextmanager
def leaving_threads_behind() -> Generator[None]:
    """End the process without waiting for workers that hang. Python cannot stop a thread.

    Use this around the last thing that a process does.
    """
    status = 0
    try:
        yield
    except SystemExit as exc:
        status = exc.code if isinstance(exc.code, int) else 1
        raise
    except BaseException:
        status = 1
        raise
    finally:
        faulthandler.cancel_dump_traceback_later()
        workers = [thread for thread in threading.enumerate() if thread.name == NAME]
        for thread in workers:
            # One that has ended closes its loop.
            thread.join(CLEANUP / len(workers))
        if stuck := [thread for thread in workers if thread.is_alive()]:
            if status == 1:
                traceback.print_exc()
            print(f"Leaving {len(stuck)} workers behind that do not stop", file=sys.stderr)
            logging.shutdown()
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(status)


class Process:
    """The connection, and who sits at it.

    The runtime ends a worker with a cause, which decides what happens here.

        left                 it had asked for that. Nobody takes its place
        full                 another worker tries later
        failed, expired      another worker takes its place after a pause. If that goes on and no job ends, the
                             process drains and fails, so that whoever supervises it notices
        refused              no other worker of this process would do better. It drains and fails

    To drain, every worker asks for leave and finishes its job.
    """

    def __init__(
        self,
        url: str,
        work: Callable[[Seat], Awaitable[None]],
        *,
        workers: int = 1,
        stop: asyncio.Event | None = None,
        spawn: Spawn | None = None,
    ):
        """work runs one worker. It opens its seat and returns or raises when the worker is over."""
        self.url, self.work, self.workers, self.stop = url, work, workers, stop
        self.spawn = spawn or (Tasks() if workers == 1 else threads)
        self.link = _native.Link()
        self.seats: set[Seat] = set()
        self.numbered: dict[int, Seat] = {}
        # How many workers failed since a job ended well.
        self.failures = 0
        self.draining = False
        self.error: BaseException | None = None
        self.timers: set[asyncio.TimerHandle] = set()

    async def run(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.ready, self.changed, self.done = asyncio.Event(), asyncio.Event(), asyncio.Event()
        lost: ConnectionClosed | None = None
        try:
            async with connect(self.url, max_size=MESSAGE, subprotocols=[Subprotocol(SUBPROTOCOL)]) as socket:
                if socket.subprotocol != SUBPROTOCOL:
                    raise ProtocolError("this runtime is older than the worker")
                tasks = [asyncio.create_task(self._read(socket)), asyncio.create_task(self._write(socket))]
                tasks.append(asyncio.create_task(self.done.wait()))
                if self.stop:
                    tasks.append(asyncio.create_task(self._leave(self.stop)))
                try:
                    for _ in range(self.workers):
                        self.hire(initial=True)
                    ended, _ = await asyncio.wait(tasks[:3], return_when=asyncio.FIRST_COMPLETED)
                    for task in ended:
                        task.result()
                except ConnectionClosed as closed:
                    lost = closed
                finally:
                    for task in tasks:
                        task.cancel()
                    # Two of them can fail for the same reason.
                    await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            interrupted = any(seat.busy for seat in self.seats if not seat.over and not seat.finished)
            await self._dismiss(lost or Over("the process is stopping"))
        if self.error:
            raise self.error
        # A runtime that stops closes an idle connection normally, and then nothing has gone wrong.
        if lost and (interrupted or not isinstance(lost, ConnectionClosedOK)):
            raise lost

    # The socket

    def step(self, **given: Any) -> pb.LinkOutput:
        output = pb.LinkOutput.FromString(self.link.step(pb.LinkInput(**given).SerializeToString()))
        if output.HasField("broken"):
            raise ProtocolError(output.broken)
        return output

    async def _read(self, socket: ClientConnection) -> None:
        while True:
            message = await socket.recv()
            if not isinstance(message, bytes):
                raise ProtocolError("expected a binary message")
            output = self.step(received=message)
            match output.WhichOneof("output"):
                case "frame":
                    seat = self.numbered[output.frame.worker]
                    tell(seat.loop, seat.deliver, output.frame.frame)
                case "failed":
                    seat = self.numbered[output.failed]
                    tell(seat.loop, seat.stop, ProtocolError("the runtime sent too long a frame"))
                case "over":
                    self._over(self.numbered.pop(output.over.worker), output.over)
            # It can have given credit.
            self.ready.set()

    async def _write(self, socket: ClientConnection) -> None:
        while True:
            output = self.step(next=pb.Next())
            if not output.HasField("message"):
                self.ready.clear()
                await self.ready.wait()
                continue
            await socket.send(output.message.data)
            if (seat := self.numbered.get(output.message.sent)) and not seat.quiet.popleft():
                tell(seat.loop, seat.sent)

    # The workers tell these.

    def open(self, seat: Seat, hello: bytes, goodbye: bytes) -> None:
        if self.done.is_set():
            tell(seat.loop, seat.stop, Over("the process is stopping"))
            return
        seat.number, seat.goodbye = self.step(open=hello).opened, goodbye
        self.numbered[seat.number] = seat
        self.ready.set()
        if seat.leaving:
            self._dispatch(seat, goodbye, quiet=True)

    def send(self, seat: Seat, frame: bytes) -> None:
        self._dispatch(seat, frame, quiet=False)

    def _dispatch(self, seat: Seat, frame: bytes, quiet: bool) -> None:
        if seat.over or seat.finished:
            return
        if self.step(send=pb.Carried(worker=seat.number, frame=frame)).HasField("failed"):
            tell(seat.loop, seat.stop, ProtocolError("a frame is too long"))
            return
        seat.quiet.append(quiet)
        self.ready.set()

    def job(self, seat: Seat, busy: bool) -> None:
        seat.busy = busy
        if not busy:
            self.failures = 0

    def finished(self, seat: Seat, error: BaseException | None) -> None:
        """The code of a worker has ended."""
        seat.finished = True
        self.changed.set()
        if seat.over:
            self.seats.discard(seat)
        elif seat.number:
            if error and not self.done.is_set():
                log.error("A worker failed", exc_info=error)
            # What it said before goes out first. The runtime answers, and that frees its place.
            self.step(end=seat.number)
            self.ready.set()
        else:
            seat.over = True
            self.seats.discard(seat)
            if seat.initial:
                self.error = self.error or error
                self.done.set()
            else:
                log.error("A worker did not start", exc_info=error)
                self._replace()
                self._settle()

    # Who works here

    def hire(self, initial: bool = False) -> None:
        self.seat(Seat(self, initial))

    def seat(self, seat: Seat) -> None:
        self.seats.add(seat)
        self.spawn(self._life(seat))

    def release(self, seat: Seat) -> None:
        """Let this worker finish its job and go."""
        seat.leaving = True
        # One that has not opened yet asks as soon as it does.
        if seat.number:
            self._dispatch(seat, seat.goodbye, quiet=True)

    async def _life(self, seat: Seat) -> None:
        seat.loop, seat.task = asyncio.get_running_loop(), asyncio.current_task()
        error: BaseException | None = None
        try:
            await self.work(seat)
        except (Over, ConnectionClosed):
            pass  # The process has seen it first.
        except BaseException as exc:  # noqa: BLE001
            # The process decides what this means.
            error = exc
        tell(self.loop, self.finished, seat, error)

    def _over(self, seat: Seat, over: pb.Over) -> None:
        seat.over = True
        if seat.finished:
            self.seats.discard(seat)
        else:
            tell(seat.loop, seat.stop, Over(over.reason))
        match over.cause:
            case pb.Over.CAUSE_LEFT:
                pass
            case pb.Over.CAUSE_REFUSED:
                self.fail(Refused(over.reason))
            case pb.Over.CAUSE_FULL:
                log.warning("The runtime has no room for another worker: %s. Trying again later", over.reason)
                self._later(FULL)
            case _:
                if over.reason:
                    log.warning("The runtime ended a worker: %s", over.reason)
                self._replace()
        self._settle()

    def _replace(self) -> None:
        self.failures += 1
        # One slow service can hit all of them at once.
        if self.failures > 2 * self.workers:
            self.fail(WorkerFailed(f"{self.failures} workers failed one after the other"))
        else:
            self._later(PAUSE)

    def _later(self, seconds: float) -> None:
        def hire() -> None:
            self.timers.discard(timer)
            if self.draining:
                return
            hang = sum(seat.over and not seat.finished for seat in self.seats)
            if hang >= self.workers:
                self.fail(WorkerFailed(f"{hang} workers do not stop"))
            else:
                self.hire()

        timer = self.loop.call_later(seconds, hire)
        self.timers.add(timer)

    def fail(self, error: Exception) -> None:
        self.error = self.error or error
        self.drain()

    async def _leave(self, stop: asyncio.Event) -> None:
        await stop.wait()
        self.drain()

    def drain(self) -> None:
        """Let every worker finish its job, and hire nobody. The connection ends with the last one."""
        if self.draining:
            return
        self.draining = True
        for seat in self.seats:
            if not seat.leaving:
                self.release(seat)
        self._settle()

    def _settle(self) -> None:
        if self.draining and all(seat.over for seat in self.seats):
            self.done.set()

    async def _dismiss(self, why: Exception) -> None:
        """Nobody can hear the workers any more. End them, and give up on those that hang.

        A handler that is under way may finish what it does, although nobody will know.
        """
        self.done.set()
        for timer in self.timers:
            timer.cancel()
        cancelled = (task := asyncio.current_task()) is not None and task.cancelling()
        # One whose code has ended only waited for the runtime to say so.
        self.seats = {seat for seat in self.seats if not seat.finished}
        hang = {seat for seat in self.seats if seat.over}
        for seat in self.seats - hang:
            seat.over = True
            tell(seat.loop, seat.stop, why)
        for cancel, seconds in ((False, GRACE), (True, CLEANUP)):
            if cancel:
                # An inline worker can finish during this loop.
                for seat in list(self.seats):
                    if seat.task:
                        tell(seat.loop, seat.task.cancel)
            elif cancelled:
                continue
            with suppress(TimeoutError):
                async with asyncio.timeout(seconds):
                    while self.seats - (set() if cancel else hang):
                        self.changed.clear()
                        await self.changed.wait()
