"""The runtime's end of a worker process's connection, on a real socket and without an engine.

test_packets.py covers what the two ends say. This covers what a socket adds: it is lost at any moment, its buffers
fill up, and nobody may wait for the wrong thing meanwhile.
"""

import asyncio
import random
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from itertools import count
from typing import Any

import pytest
from websockets.asyncio import client, server
from websockets.exceptions import ConnectionClosed

from mz_workflows_contracts.protocol.packet_pb2 import Cause, Data, Ended, Packet
from mz_workflows_runtime.connections import Connection, Socket
from mz_workflows_runtime.engine import Close, Send
from mz_workflows_runtime.inbox import Inbox
from mz_workflows_runtime.journal import Connected, Disconnected, Entry, Gone, Received
from mz_workflows_runtime.packets import MESSAGE, PIECE

# The socket compresses what it can, and only bytes that have to leave can get stuck.
LONG = random.Random(1).randbytes(8 << 20)


class Runtime:
    """It takes entries like the engine, one at a time, and a test says what it answers."""

    def __init__(self, timeout: float = 30, patience: float = 30):
        self.timeout, self.patience = timeout, patience
        self.inbox = Inbox()
        self.log: list[Entry] = []
        self.connections: dict[int, Connection] = {}
        self.numbers, self.processes = count(1), count(1)
        # The engine is busy while this is not set.
        self.free = asyncio.Event()
        self.free.set()
        self.answer: Callable[[Entry], None] = lambda entry: None
        self.address = ""

    # Its answers leave at once.
    due = full = False

    async def start(self):
        """The inbox starts its engine."""

    async def steps(self, entries):
        for entry in entries:
            await self.step(entry)

    async def step(self, entry: Entry):
        self.log.append(entry)
        self.answer(entry)
        await self.free.wait()

    def emit(self, effect: Send | Close):
        self.connections[effect.peer].emit(effect)

    async def serve(self, socket: server.ServerConnection):
        assert isinstance(socket, Socket)
        await Connection(
            socket, self.inbox, next(self.processes), self.numbers, self.connections, self, self.timeout
        ).run()

    async def until(self, *entries: Entry):
        while not set(entries) <= set(self.log):
            await asyncio.sleep(0.005)


@asynccontextmanager
async def running(**options: float) -> AsyncGenerator[Runtime]:
    runtime = Runtime(**options)
    engine: Any = runtime
    async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
        drive = tasks.create_task(runtime.inbox.drive(engine, None))
        async with server.serve(runtime.serve, "127.0.0.1", 0, create_connection=Socket, max_size=MESSAGE) as sockets:
            runtime.address = f"ws://127.0.0.1:{sockets.sockets[0].getsockname()[1]}"
            yield runtime
        drive.cancel()


@asynccontextmanager
async def connect(runtime: Runtime, **options: Any) -> AsyncGenerator[client.ClientConnection]:
    """It vanishes at the end. A test that leaves something unread could not close it."""
    async with client.connect(runtime.address, **options) as socket:
        try:
            yield socket
        finally:
            socket.transport.abort()


def packet(worker: int, **kind) -> bytes:
    return Packet(worker=worker, **kind).SerializeToString()


def frame(worker: int, piece: bytes, more: bool = False) -> bytes:
    return packet(worker, data=Data(piece=piece, more=more))


async def say(socket: client.ClientConnection, *messages: bytes):
    for message in messages:
        await socket.send(message)


def test_whatever_arrived_before_a_loss_counts_and_the_process_ends_once():
    async def main():
        async with running() as runtime, connect(runtime) as socket:
            runtime.free.clear()
            await say(socket, packet(1, open=b"a"), packet(2, open=b"b"), packet(3, open=b"c"))
            await say(socket, frame(1, b"one"), frame(1, b"two"), frame(2, bytes(PIECE), more=True))
            await say(socket, frame(3, b"last"), packet(3, end=Ended()))
            await runtime.until(Connected(1, 1))
            # The frames are here, because the answer to a ping comes after them.
            await (await socket.ping())
            socket.transport.abort()
            await socket.wait_closed()
            runtime.free.set()
            await runtime.until(Gone(1))
            assert runtime.log.index(Gone(1)) == len(runtime.log) - 1
            of = {n: [entry for entry in runtime.log if getattr(entry, "peer", 0) == n] for n in (1, 2, 3)}
            assert of[1] == [Connected(1, 1), Received(1, b"a"), Received(1, b"one"), Received(1, b"two")]
            # Half a frame is none.
            assert of[2] == [Connected(2, 1), Received(2, b"b")]
            assert of[3] == [Connected(3, 1), Received(3, b"c"), Received(3, b"last"), Disconnected(3)]
            assert not runtime.connections

    asyncio.run(main())


def test_a_worker_with_many_frames_gets_no_more_turns_than_one_with_few():
    async def main():
        async with running() as runtime, connect(runtime) as socket:
            runtime.free.clear()
            await say(socket, packet(1, open=b"a"), packet(2, open=b"b"))
            await say(socket, *[frame(1, b"%d" % i) for i in range(200)], frame(2, b"few"))
            await (await socket.ping())
            runtime.free.set()
            await runtime.until(Received(1, b"199"))
            assert runtime.log.index(Received(2, b"few")) < 10

    asyncio.run(main())


def test_a_worker_that_does_not_read_gets_no_second_answer():
    """The next frame waits until the last answer has left, or the answers would fill the memory."""

    async def main():
        async with running() as runtime, connect(runtime, max_queue=1) as socket:

            def answer(entry: Entry):
                if isinstance(entry, Received) and entry.data == b"ask":
                    runtime.emit(Send(entry.peer, LONG))

            runtime.answer = answer
            await say(socket, packet(1, open=b"a"), *[frame(1, b"ask") for _ in range(10)])
            await runtime.until(Received(1, b"ask"))
            await asyncio.sleep(0.2)
            assert runtime.log.count(Received(1, b"ask")) == 1
            size = 0
            while size < 10 * len(LONG):
                size += len(Packet.FromString(await socket.recv(decode=False)).data.piece)
            assert runtime.log.count(Received(1, b"ask")) == 10

    asyncio.run(main())


def test_a_process_that_reads_nothing_loses_its_connection_and_no_other_does():
    async def main():
        async with (
            running(patience=0.5) as runtime,
            connect(runtime, max_queue=1) as frozen,
            connect(runtime) as healthy,
        ):
            await say(frozen, packet(1, open=b"a"))
            await runtime.until(Connected(1, 1))
            await say(healthy, packet(1, open=b"b"))
            await runtime.until(Connected(2, 2))
            frozen.transport.pause_reading()
            for _ in range(4):
                runtime.emit(Send(1, LONG))
            runtime.emit(Send(2, b"hello"))
            assert Packet.FromString(await healthy.recv(decode=False)).data.piece == b"hello"
            await runtime.until(Gone(1))
            runtime.emit(Send(2, b"still here"))
            assert Packet.FromString(await healthy.recv(decode=False)).data.piece == b"still here"
            assert Gone(2) not in runtime.log and set(runtime.connections) == {2}

    asyncio.run(main())


def test_a_process_without_a_worker_is_disconnected():
    async def main():
        async with running(timeout=0.3) as runtime:
            async with connect(runtime) as socket:
                await asyncio.wait_for(socket.wait_closed(), 5)
                assert runtime.log == [Gone(1)]
            async with connect(runtime) as socket:
                await say(socket, packet(1, open=b"a"))
                # A worker may be idle for any time.
                await asyncio.sleep(0.6)
                assert runtime.log[-1] == Received(1, b"a")
                runtime.emit(Close(1, Cause.CAUSE_EXPIRED, "enough"))
                end = Packet.FromString(await socket.recv(decode=False)).end
                assert (end.cause, end.reason) == (Cause.CAUSE_EXPIRED, "enough")
                await asyncio.wait_for(socket.wait_closed(), 5)
                assert runtime.log[-1] == Gone(2) and Disconnected(1) not in runtime.log

    asyncio.run(main())


@pytest.mark.parametrize("message", ["text", b"\xff", packet(3, open=b"a gap")])
def test_a_message_from_nobody_ends_the_connection(message):
    async def main():
        async with running() as runtime, connect(runtime) as socket:
            await say(socket, packet(1, open=b"a"), frame(1, b"counts"))
            await socket.send(message)
            with pytest.raises(ConnectionClosed) as closed:
                while True:
                    await socket.recv()
            assert closed.value.rcvd and closed.value.rcvd.code == 1008
            await runtime.until(Received(1, b"counts"), Gone(1))
            assert runtime.log[-1] == Gone(1)

    asyncio.run(main())


def test_answers_that_wait_leave_together():
    """A system call for each would take more time than everything else about a small frame."""

    async def main():
        writes = []

        def answer(entry: Entry):
            if isinstance(entry, Received) and entry.data == b"all":
                transport: Any = runtime.connections[entry.peer].socket.transport
                write = transport.write
                transport.write = lambda data: writes.append(len(data)) or write(data)
                for peer in runtime.connections:
                    runtime.emit(Send(peer, b"to %d" % peer))

        async with running() as runtime, connect(runtime) as socket:
            runtime.answer = answer
            for number in range(1, 101):
                await socket.send(Packet(worker=number, open=b"hello").SerializeToString())
            await runtime.until(*(Received(n, b"hello") for n in range(1, 101)))
            await socket.send(Packet(worker=1, data=Data(piece=b"all")).SerializeToString())
            packets = [Packet.FromString(await socket.recv(decode=False)) for _ in range(100)]
            assert {(p.worker, p.data.piece) for p in packets} == {(n, b"to %d" % n) for n in range(1, 101)}
            assert len(writes) == 1

    asyncio.run(main())
