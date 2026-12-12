"""One side of a worker connection, with or without a socket.

A `Channel` carries whole binary messages both ways. `WebSocketChannel` is one over a WebSocket, and
`memory_pair` returns two joined in memory, which carry the same bytes without a socket: tests, `Simulation`
and rollout planning use it.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, Protocol

# Close codes beyond WebSocket's own (RFC 6455: 1000 normal, 1001 going away, 1002 protocol error,
# 1012 service restart).
NOT_DEPLOYED = 4404  # The Hello's manifest is not in the deployed set.
BAD_HELLO = 4400  # The first message was not a Hello the runtime can read.
ABNORMAL = 1006  # The connection ended without a close frame.


class Closed(Exception):
    """The connection is closed. `code` and `reason` are those of its close."""

    def __init__(self, code: int = ABNORMAL, reason: str = "") -> None:
        super().__init__(f"connection closed ({code}{': ' + reason if reason else ''})")
        self.code = code
        self.reason = reason


class Channel(Protocol):
    """A connection's end. `send` hands a message to the writer without waiting and raises Closed when the
    connection is closed: a message it accepted may still be lost. `recv` returns the next message and
    raises Closed once the connection is closed and nothing is left to read."""

    @property
    def closed(self) -> bool: ...

    def send(self, data: bytes) -> None: ...

    async def recv(self) -> bytes: ...

    async def close(self, code: int = 1000, reason: str = "") -> None: ...


class MemoryChannel:
    """One end of an in-memory connection. `outgoing`, when set, sees each message before it is delivered
    and returns whether to deliver it. `incoming`, when set, sees each message before `recv` returns it,
    and returns the message to return in its place, or None to drop it."""

    def __init__(self) -> None:
        self._inbox: asyncio.Queue[bytes | Closed] = asyncio.Queue()
        self._peer: MemoryChannel | None = None
        self._closed: Closed | None = None
        self.outgoing: Callable[[bytes], bool] | None = None
        self.incoming: Callable[[bytes], bytes | None] | None = None

    @property
    def closed(self) -> bool:
        return self._closed is not None

    def send(self, data: bytes) -> None:
        if self._closed is not None:
            raise Closed(self._closed.code, self._closed.reason)
        assert self._peer is not None
        if self.outgoing is None or self.outgoing(data):
            self._peer._inbox.put_nowait(data)

    def inject(self, data: bytes) -> None:
        """Queues `data` for `recv`, as if the peer had sent it."""
        self._inbox.put_nowait(data)

    async def recv(self) -> bytes:
        while True:
            if self._closed is not None and self._inbox.empty():
                raise Closed(self._closed.code, self._closed.reason)
            item = await self._inbox.get()
            if isinstance(item, Closed):
                self._closed = self._closed or item
                raise Closed(item.code, item.reason)
            if self.incoming is not None:
                replaced = self.incoming(item)
                if replaced is None:
                    continue
                item = replaced
            return item

    def _end(self, code: int, reason: str) -> None:
        if self._closed is None:
            self._closed = Closed(code, reason)
            self._inbox.put_nowait(Closed(code, reason))

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.drop(code, reason)

    def drop(self, code: int = ABNORMAL, reason: str = "") -> None:
        """Ends the connection at once, on both ends. With the default code it ends as a reset does."""
        peer = self._peer
        self._end(code, reason)
        if peer is not None:
            peer._end(code, reason)


def memory_pair() -> tuple[MemoryChannel, MemoryChannel]:
    """Two joined channels: what one sends, the other receives."""
    a, b = MemoryChannel(), MemoryChannel()
    a._peer, b._peer = b, a
    return a, b


class WebSocketChannel:
    """A channel over a `websockets` asyncio connection, client or server. Messages queue for one writer
    task, which writes every message queued before it yields."""

    def __init__(self, ws: Any) -> None:
        self._ws = ws
        self._out: asyncio.Queue[bytes] = asyncio.Queue()
        self._closing = False
        self._writer = asyncio.create_task(self._write(), name="ws-writer")

    @property
    def closed(self) -> bool:
        from websockets.protocol import State

        return self._closing or self._ws.state is not State.OPEN

    def send(self, data: bytes) -> None:
        if self.closed:
            raise Closed(self._ws.close_code or ABNORMAL, self._ws.close_reason or "")
        self._out.put_nowait(data)

    async def _write(self) -> None:
        from websockets.exceptions import ConnectionClosed

        try:
            while True:
                data = await self._out.get()
                await self._ws.send(data)
                self._out.task_done()
        except ConnectionClosed:
            pass

    async def recv(self) -> bytes:
        from websockets.exceptions import ConnectionClosed

        try:
            data = await self._ws.recv()
        except ConnectionClosed as e:
            self._writer.cancel()  # Nothing queued can be written on a closed connection.
            raise Closed(self._ws.close_code or ABNORMAL, self._ws.close_reason or "") from e
        if isinstance(data, str):
            await self.close(1003, "messages are binary")
            raise Closed(1003, "messages are binary")
        return data

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Writes what is queued, then closes."""
        if not self._closing:
            self._closing = True
            try:
                await asyncio.wait_for(self._out.join(), timeout=5)
            except TimeoutError:
                pass
        self._writer.cancel()
        await self._ws.close(code, reason[:120])
