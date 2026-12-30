"""What surrounds a shard, or the engine: its queue, its connections and what it waits for."""

import asyncio
from collections.abc import Callable, Iterator
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from itertools import count
from typing import Any, cast

from websockets.asyncio.server import Server as Door, ServerConnection, serve
from websockets.typing import Subprotocol

from mz_workflows_contracts.protocol.session import SUBPROTOCOL

from .connections import Connection, Socket
from .engine import Close, Effect, Follow, Send
from .inbox import Inbox
from .journal import Results
from .packets import MESSAGE
from .registry import Deployed
from .server import Server


class Links:
    """The open connections, and how long each may leave a ping or a message without an answer.

    A process answers pings only while its event loop runs. A provider call that blocks the loop gets as long as
    any other call. A process whose machine has vanished ends here, even an idle one.
    """

    def __init__(self, timeout: float):
        self.timeout, self.patience = timeout, timeout
        self.sockets: set[ServerConnection] = set()

    def learn(self, deployed: Deployed):
        self.patience = max(self.patience, *(ms / 1000 for ms in deployed.leases(self.timeout).values()))
        for socket in self.sockets:
            socket.ping_timeout = self.patience

    def add(self, socket: ServerConnection):
        socket.ping_timeout = self.patience
        self.sockets.add(socket)


@dataclass
class Side:
    """What surrounds one shard, or the engine."""

    # The number of the shard.
    index: int | None
    inbox: Inbox = field(default_factory=Inbox)
    # The commits whose results it waits for. The engine bounds their number.
    following: asyncio.Queue[int] = field(default_factory=asyncio.Queue)
    connections: dict[int, Connection] = field(default_factory=dict)
    sockets: int = 0

    def emit(self, effect: Effect):
        """What a shard and the engine do in the same way."""
        match effect:
            case Send(peer) | Close(peer):
                # The connection can be lost already, and then the shard hears of it soon.
                if peer in self.connections:
                    self.connections[peer].emit(effect)
            case Follow(time):
                self.following.put_nowait(time)
            case _:
                raise ValueError(f"nobody carries out {effect}")


async def results(db: Server, following: asyncio.Queue[int], inbox: Inbox):
    """Tell the engine, or a shard, about each commit whose results are complete."""
    while True:
        time = await following.get()
        await db.follow(time)
        inbox.put(Results(time))


def door(
    choose: Callable[[], Side],
    links: Links,
    timeout: float,
    processes: Iterator[int],
    create: type[Socket] = Socket,
    **where: Any,
) -> AbstractAsyncContextManager[Door]:
    """Accept worker processes. choose says which shard gets the next one."""
    numbers = count(1)

    async def handler(socket: ServerConnection):
        if socket.request is None or socket.request.path != "/connect":
            await socket.close(1008, "wrong endpoint")
            return
        if socket.subprotocol != SUBPROTOCOL:
            await socket.close(1008, "this worker is too old for the runtime: upgrade its SDK")
            return
        links.add(socket)
        side = choose()
        side.sockets += 1
        try:
            await Connection(
                cast(Socket, socket), side.inbox, next(processes), numbers, side.connections, links, timeout
            ).run()
        finally:
            side.sockets -= 1
            links.sockets.discard(socket)

    return serve(
        handler,
        create_connection=create,
        **where,
        max_size=MESSAGE,
        # The reader of a connection never waits, and credit bounds what a worker sends.
        max_queue=None,
        # Compressing a frame of 8 MiB takes a quarter of a second, and every process would wait for that.
        compression=None,
        ping_interval=20,
        ping_timeout=links.patience,
        select_subprotocol=lambda _, offered: Subprotocol(SUBPROTOCOL) if SUBPROTOCOL in offered else None,
    )
