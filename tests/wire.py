"""Either end of a worker process's connection, for tests that talk about a single worker.

Both have the methods of a WebSocket and carry whole frames, so a test can play the runtime or the worker without
knowing of packets.

    async def runtime(worker):                      async with connect(address) as runtime:
        hello = await worker.recv()                     await runtime.send(hello)
        await worker.send(frame)                        frame = await runtime.recv()
        await worker.close()

    async with serve(runtime, "127.0.0.1", 0) as server: ...

This is independent of packets.py and link.rs, and keeps no limits.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

from websockets.asyncio import client, server
from websockets.exceptions import ConnectionClosed, ConnectionClosedOK
from websockets.typing import Subprotocol

from mz_workflows_contracts.protocol.packet_pb2 import Cause, Data, Ended, Packet
from mz_workflows_contracts.protocol.session import SUBPROTOCOL

PIECE = 64 << 10


class Over(ConnectionError):
    """The runtime has ended the worker and the connection goes on."""

    def __init__(self, end: Ended):
        super().__init__(end.reason)
        self.cause, self.reason = end.cause, end.reason


class End:
    """One worker, seen from either side. The first packet of a worker brings its hello."""

    def __init__(self, socket: server.ServerConnection | client.ClientConnection, runs: bool):
        # runs says that this is the worker and not the runtime.
        self.socket, self.runs = socket, runs
        self.greeted = False

    async def send(self, frame: bytes) -> None:
        if self.runs and not self.greeted:
            self.greeted = True
            await self.socket.send(Packet(worker=1, open=frame).SerializeToString())
            return
        for start in range(0, max(len(frame), 1), PIECE):
            data = Data(piece=frame[start : start + PIECE], more=start + PIECE < len(frame))
            await self.socket.send(Packet(worker=1, data=data).SerializeToString())

    async def recv(self, decode: bool = False) -> bytes:
        assert not decode, "a frame is binary"
        frame = b""
        while True:
            packet = Packet.FromString(await self.socket.recv(decode=False))
            assert packet.worker == 1, "this test knows a single worker"
            match packet.WhichOneof("kind"):
                case "open":
                    return packet.open
                case "data":
                    frame += packet.data.piece
                    if not self.runs:
                        await self._give(len(packet.data.piece) + 64)
                    if not packet.data.more:
                        return frame
                case "end" if self.runs:
                    raise Over(packet.end)
                case "end":
                    # The worker has said everything. A process with one worker has nothing else to say.
                    await self.end()

    async def _give(self, credit: int) -> None:
        try:
            await self.socket.send(Packet(worker=1, credit=credit).SerializeToString())
        except ConnectionClosed:
            pass  # A closing connection still delivers what was on its way.

    async def end(self, cause: Cause = Cause.CAUSE_UNSPECIFIED, reason: str = "") -> None:
        await self.socket.send(Packet(worker=1, end=Ended(cause=cause, reason=reason)).SerializeToString())

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self.socket.close(code, reason)

    async def wait_closed(self) -> None:
        await self.socket.wait_closed()

    async def __aiter__(self) -> AsyncGenerator[bytes]:
        try:
            while True:
                yield await self.recv()
        except ConnectionClosedOK:
            return

    @property
    def request(self) -> Any:
        return self.socket.request

    @property
    def transport(self) -> asyncio.Transport:
        return self.socket.transport


type Handler = Callable[[Any], Awaitable[None]]


def _select(_: server.ServerConnection, offered: Any) -> Subprotocol | None:
    return Subprotocol(SUBPROTOCOL) if SUBPROTOCOL in offered else None


def serve(handler: Handler, host: str, port: int, **options: Any) -> AbstractAsyncContextManager[server.Server]:
    """Play the runtime. The handler gets each worker process as if it were its only worker."""

    async def accept(socket: server.ServerConnection) -> None:
        # The Java and TypeScript workers send their frames as messages.
        await handler(End(socket, runs=False) if socket.subprotocol else socket)

    return server.serve(accept, host, port, select_subprotocol=_select, **options)


@asynccontextmanager
async def connect(address: str, **options: Any) -> AsyncGenerator[End]:
    """Play a worker. The first frame has to be the hello."""
    async with client.connect(address, subprotocols=[Subprotocol(SUBPROTOCOL)], **options) as socket:
        yield End(socket, runs=True)
