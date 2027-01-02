"""One worker process as the engine sees it: some workers, and one end for all of them.

The engine knows a worker by a number that no other worker gets, and hears of it through the inbox. packets.py
says what goes over the socket.

    reader      takes what the socket has, and never waits for anything else
    feeder      one for each worker. Hands its frames to the engine, one at a time
    writer      sends what the engine says to any of the workers

The engine takes entries in the order of the inbox, and each feeder has at most one there. So a worker with a
thousand frames gets as many turns as one with two. The next frame of a worker also waits until the answers to the
last one have left. A worker that asks without reading would otherwise fill the memory with them.

What a worker said before its end counts, whatever ended it. If the connection is lost, every complete frame goes
to the engine at once and then one entry for the whole process. No cut can come between two of its workers, which
would give a job to a worker that is already gone.
"""

import asyncio
import logging
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Protocol

from websockets.asyncio.server import ServerConnection
from websockets.exceptions import ConnectionClosed

from mz_workflows_contracts.protocol.session import ProtocolError

from .engine import Close, Send
from .inbox import Inbox
from .journal import Connected, Disconnected, Entry, Gone, Received
from .packets import Arrived, Closed, Opened, Packets

log = logging.getLogger(__name__)


@dataclass
class Member:
    """One worker of the process."""

    # Its number on this connection, and its number for the engine.
    local: int
    number: int
    events: deque[Arrived | Closed] = field(default_factory=deque)
    # Something is in events.
    arrived: asyncio.Event = field(default_factory=asyncio.Event)
    # Everything that the engine said has left.
    quiet: asyncio.Event = field(default_factory=asyncio.Event)
    feeder: asyncio.Task[None] | None = None

    def add(self, event: Arrived | Closed):
        self.events.append(event)
        self.arrived.set()

    def entry(self, event: Arrived | Closed) -> Entry:
        return Received(self.number, event.frame) if isinstance(event, Arrived) else Disconnected(self.number)


# How much of what waits goes to the socket at once.
BATCH = 64 << 10


class Socket(ServerConnection):
    async def send_all(self, messages: list[bytes]):
        """The same as send for each. A system call for each small message would take most of the time."""
        async with self.send_context():
            for message in messages:
                self.protocol.send_binary(message)
            self.protocol.writes = [b"".join(self.protocol.writes)]


class Patient(Protocol):
    patience: float


class Connection:
    def __init__(
        self,
        socket: Socket,
        inbox: Inbox,
        process: int,
        numbers: Iterator[int],
        connections: dict[int, "Connection"],
        links: Patient,
        timeout: float,
    ):
        """connections has the connection of every worker that the engine can address. links says how long a
        message may take to leave, and timeout how long a process may stay without a worker."""
        self.socket, self.inbox, self.process = socket, inbox, process
        self.numbers, self.connections, self.links, self.timeout = numbers, connections, links, timeout
        self.packets = Packets()
        self.members: dict[int, Member] = {}
        self.locals: dict[int, int] = {}
        self.ready = asyncio.Event()
        self.vacancy: asyncio.Timeout | None = None

    async def run(self):
        writer = asyncio.create_task(self.write())
        try:
            async with asyncio.timeout(self.timeout) as self.vacancy:
                async for message in self.socket:
                    self.take(message)
        except ProtocolError as error:
            log.warning("Worker process %s loses its connection: %s", self.process, error)
            await self.socket.close(1008, str(error))
        except (ConnectionClosed, TimeoutError):
            pass
        finally:
            writer.cancel()
            for member in self.members.values():
                if member.feeder:
                    member.feeder.cancel()
                for event in member.events:
                    self.inbox.put(member.entry(event))
                del self.connections[member.number]
            self.inbox.put(Gone(self.process))

    def take(self, message: str | bytes):
        event = self.packets.receive(message)
        if isinstance(event, Opened):
            member = Member(event.worker, next(self.numbers))
            self.members[member.local], self.locals[member.number] = member, member.local
            self.connections[member.number] = self
            if self.vacancy:
                self.vacancy.reschedule(None)
            self.inbox.put(Connected(member.number, self.process))
            member.add(Arrived(member.local, event.hello, 0))
            member.feeder = asyncio.create_task(self.feed(member))
        elif event:
            self.members[event.worker].add(event)

    async def feed(self, member: Member):
        while True:
            await member.arrived.wait()
            # Nothing waits between these two lines, so a frame is always in one of the two places.
            event = member.events.popleft()
            offer = self.inbox.offer(member.entry(event))
            if not member.events:
                member.arrived.clear()
            if not await offer:
                return
            if isinstance(event, Closed):
                self.packets.end(member.local)
                self.ready.set()
                return
            self.packets.consumed(event)
            self.ready.set()
            if self.packets.waits(member.local):
                await member.quiet.wait()

    def emit(self, effect: Send | Close):
        """Carry out what the engine says to one of the workers."""
        local = self.locals[effect.peer]
        if isinstance(effect, Send):
            self.packets.send(local, effect.data)
        else:
            self.packets.end(local, effect.cause, effect.reason)
        self.members[local].quiet.clear()
        self.ready.set()

    async def write(self):
        """A process that reads nothing gets no ping either, because that waits behind the data. So this has a
        limit of its own."""
        try:
            while True:
                locals, messages, size = set(), [], 0
                while size < BATCH and (following := self.packets.next()):
                    local, message = following
                    locals.add(local)
                    messages.append(message)
                    size += len(message)
                if not messages:
                    self.ready.clear()
                    await self.ready.wait()
                    continue
                async with asyncio.timeout(self.links.patience):
                    await self.socket.send_all(messages)
                for local in locals:
                    if local not in self.packets.lanes:
                        self.forget(local)
                    elif not self.packets.waits(local):
                        self.members[local].quiet.set()
        except TimeoutError:
            log.warning("Worker process %s loses its connection: it reads nothing", self.process)
            self.socket.transport.abort()
        except ConnectionClosed:
            pass  # The reader reports it.

    def forget(self, local: int):
        """This worker is over, and the process knows."""
        member = self.members.pop(local)
        del self.locals[member.number], self.connections[member.number]
        if member.feeder:
            member.feeder.cancel()
        if not self.members and self.vacancy:
            self.vacancy.reschedule(asyncio.get_running_loop().time() + self.timeout)
