"""Run each shard in a process of its own, because Python uses one core for each process.

The engine accepts the connections of workers and hands each to the shard that has the fewest. After that nothing
of what the workers say passes through the engine. Two sockets lead to each shard:

    channel    messages in both directions, see messages.py. Both ends are this program, so they are pickled
    calls      the connections, as open files

No process goes on without the others. If a shard ends, the engine raises an error and ends too. If the engine ends,
the shards read the end of their channel. The next engine then recovers what all of them have left.
"""

import asyncio
import logging
import os
import pickle
import signal
import socket
import sys
from collections import deque
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from itertools import count
from typing import Any

from .connections import Socket
from .engine import Effect, Tell
from .host import Host, Window, dial
from .inbox import Inbox
from .journal import Told
from .messages import Learned, Message
from .registry import load
from .shard import Shard
from .sides import Links, Side, door, results

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Start:
    """The first message to a process."""

    session: str
    index: int
    shards: int
    # The outputs from this time on.
    since: int
    timeout: float


@dataclass(frozen=True)
class Took:
    """The shard has the next connection that was handed to it."""


@dataclass(frozen=True)
class Hung:
    """A connection of this shard is over."""


async def receive(reader: asyncio.StreamReader) -> Any:
    """The next object, or None at the end."""
    try:
        size = int.from_bytes(await reader.readexactly(8))
        return pickle.loads(await reader.readexactly(size))
    except (asyncio.IncompleteReadError, ConnectionError):
        return None


def send(writer: asyncio.StreamWriter, value: object):
    data = pickle.dumps(value, pickle.HIGHEST_PROTOCOL)
    writer.write(len(data).to_bytes(8))
    writer.write(data)


@dataclass
class Remote:
    """A shard in another process."""

    index: int
    process: asyncio.subprocess.Process
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    calls: socket.socket
    # What is on its way. macOS can break a connection that nobody has open meanwhile.
    handed: deque[socket.socket] = field(default_factory=deque)
    # The number of its connections, with those on the way.
    sockets: int = 0

    async def tell(self, message: Message | Start):
        send(self.writer, message)
        await self.writer.drain()

    async def hand(self, connection: socket.socket):
        self.sockets += 1
        while True:
            try:
                socket.send_fds(self.calls, [b"."], [connection.fileno()])
                break
            except BlockingIOError:
                await asyncio.sleep(0.01)
        self.handed.append(connection)

    async def listen(self, inbox: Inbox):
        while message := await receive(self.reader):
            if isinstance(message, Took):
                self.handed.popleft().close()
            elif isinstance(message, Hung):
                self.sockets -= 1
            else:
                inbox.put(Told(self.index, message))
        raise RuntimeError(f"the process of shard {self.index} has ended")


@asynccontextmanager
async def launched(
    shards: int, session: str, db: Host, timeout: float, inbox: Inbox, tasks: asyncio.TaskGroup
) -> AsyncGenerator[list[Remote]]:
    remotes: list[Remote] = []
    listeners = []
    try:
        for index in range(shards):
            channel, its_channel = socket.socketpair()
            calls, its_calls = socket.socketpair()
            calls.setblocking(False)
            with its_channel, its_calls:
                files = its_channel.fileno(), its_calls.fileno()
                # With -m, the classes in this file would have other names there, and pickle needs the names.
                process = await asyncio.create_subprocess_exec(
                    *(sys.executable, "-c", f"from {__name__} import run; run{files}"),
                    stdin=asyncio.subprocess.DEVNULL,
                    pass_fds=files,
                )
            remote = Remote(index, process, *await asyncio.open_connection(sock=channel), calls)
            remotes.append(remote)
            await remote.tell(Start(session, index, shards, db.epoch + 1, timeout))
            listeners.append(tasks.create_task(remote.listen(inbox)))
        yield remotes
    finally:
        for task in listeners:
            task.cancel()
        for remote in remotes:
            remote.writer.close()
            for sock in (remote.calls, *remote.handed):
                sock.close()
            if remote.process.returncode is None:
                remote.process.kill()
        await asyncio.gather(*(remote.process.wait() for remote in remotes))


@dataclass
class Hall:
    sockets: list[socket.socket] = field(default_factory=list)


@asynccontextmanager
async def welcome(host: str, port: int, remotes: list[Remote]) -> AsyncGenerator[Hall]:
    """Accept worker processes for the shards."""
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    with socket.create_server((host, port), family=family, backlog=1024) as sock:
        sock.setblocking(False)

        async def accept():
            while True:
                connection, _ = await asyncio.get_running_loop().sock_accept(sock)
                await min(remotes, key=lambda remote: remote.sockets).hand(connection)

        async with asyncio.TaskGroup() as tasks:
            accepting = tasks.create_task(accept())
            yield Hall([sock])
            accepting.cancel()


class Calls(socket.socket):
    """A listening socket whose connections another process has accepted."""

    took: Callable[[], None]

    def listen(self, backlog: int = 0, /):
        """The other process does that."""

    def accept(self) -> tuple[socket.socket, Any]:
        data, files, _, _ = socket.recv_fds(self, 1, 1)
        if not files:
            raise BlockingIOError if data else ConnectionAbortedError
        self.took()
        return socket.socket(fileno=files[0]), None


async def main(channel: int, calls: int):
    reader, writer = await asyncio.open_connection(sock=socket.socket(fileno=channel))
    start = await receive(reader)
    if start is None:
        return
    side, links = Side(start.index), Links(start.timeout)

    class Counted(Socket):
        def connection_lost(self, exc: Exception | None):
            super().connection_lost(exc)
            send(writer, Hung())

    arriving = Calls(fileno=calls)
    arriving.took = lambda: send(writer, Took())

    async def emit(effect: Effect):
        if isinstance(effect, Tell):
            send(writer, effect.message)
            await writer.drain()
        else:
            side.emit(effect)

    async def told():
        while message := await receive(reader):
            if isinstance(message, Learned):
                links.learn(load(message.artifact))
            side.inbox.put(Told(None, message))
        # The engine is gone, and so is everything that this process could still finish.
        os._exit(1)

    # No two processes of workers have the same number, whichever shard they are with.
    processes = count(start.index + 1, start.shards)
    async with (
        dial() as http,
        asyncio.TaskGroup() as tasks,
        door(lambda: side, links, start.timeout, processes, create=Counted, sock=arriving),
    ):
        db = Window(http, start.since, start.index, start.shards)
        shard = Shard(db, start.session, start.index, start.shards, False, emit)
        tasks.create_task(told())
        tasks.create_task(results(db, side.following, side.inbox))
        tasks.create_task(side.inbox.drive(shard, None))
        await asyncio.Event().wait()


def run(channel: int, calls: int):
    # A person who stops the engine from a terminal stops the shards through it.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    asyncio.run(main(channel, calls))
