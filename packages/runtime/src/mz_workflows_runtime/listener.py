"""Connect the engine to the world: sockets, Materialize and one random session ID.

Everything that happens becomes an entry in one queue. The order of that queue is the only order there is.
The engine takes one entry at a time, after the entry is in the journal, and this module carries out the
effects. A decision made here would escape both the journal and the simulator, so there are none.
"""

import asyncio
import logging
from base64 import b64decode
from collections.abc import AsyncGenerator, Iterable
from contextlib import aclosing, asynccontextmanager
from itertools import count
from pathlib import Path
from typing import cast
from uuid import uuid4

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed
from websockets.typing import Subprotocol

from mz_workflows_contracts.protocol.packet_pb2 import Cause
from mz_workflows_contracts.protocol.session import SUBPROTOCOL

from .bridge import cuts, insert
from .connections import Connection
from .deployment import installed
from .engine import INPUTS, PROGRAM, Claim, Close, Effect, Engine, Fence, Publish, Send, Settled
from .inbox import Inbox
from .journal import Boot, Connected, Fenced, Gone, Idle, Received, writer
from .prefix import connect
from .registry import Deployed, load
from .server import Server, server

log = logging.getLogger(__name__)


class SessionError(RuntimeError):
    """Another session has used this database, and its receipts are gone."""

    def __init__(self):
        super().__init__(
            "An earlier session has used this database. Its receipts were in its memory, so this session would "
            "repeat completed actions. Install the application in a new database. Use --allow-repeats only if "
            "every action can safely happen again."
        )


class Drain:
    """Wait until an embedded runtime has nothing left to do."""

    inbox: Inbox
    server: Server

    def __init__(self):
        self.tokens = count(1)
        self.waiting: dict[int, asyncio.Future[None]] = {}

    async def witnesses(self, source: str):
        rows = await self.server.peek("witnesses", self.server.epoch, source)
        return {v[0]: (v[1], v[2]) for r in rows if isinstance(v := r.value, tuple)}

    async def wait(self):
        token = next(self.tokens)
        done = self.waiting[token] = asyncio.get_running_loop().create_future()
        self.inbox.put(Idle(token))
        await done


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


async def subscribe(url: str, inbox: Inbox, links: Links):
    # An open stream holds the lock of its connection, and closing the connection needs that lock.
    query = "SUBSCRIBE source_events WITH (PROGRESS)"
    async with (
        await connect(url) as db,
        aclosing(cast(AsyncGenerator[tuple], db.cursor().stream(query))) as stream,
    ):
        async for cut in cuts(stream):
            for channel, row in cut.rows:
                if channel == "builds" and row.diff > 0:
                    links.learn(load(b64decode(str(row.value))))
            if not await inbox.offer(cut):
                return


async def database_time(mirror: AsyncConnection) -> int:
    """A strict serializable read. It is at or after every write that was committed before it began."""
    cursor = await mirror.execute("SELECT mz_now()::text FROM installed")
    [(stamp,)] = await cursor.fetchall()
    return int(stamp)


async def transact(mirror: AsyncConnection, outbox: asyncio.Queue[Effect], inbox: Inbox, drain: Drain | None):
    """Talk to Materialize in the order of the effects. A fence therefore covers what was published before it."""
    following: Effect | None = None
    while True:
        effect, following = following or await outbox.get(), None
        while isinstance(effect, Fence) and not outbox.empty():
            # One read answers every fence that already waits for one.
            following = outbox.get_nowait()
            if not isinstance(following, Fence):
                break
            effect, following = following, None
        match effect:
            case Fence(number):
                inbox.put(Fenced(number, await database_time(mirror)))
            case Publish(_, rows, history):
                await insert(mirror, rows, history)
            case Settled(token) if drain is not None:
                drain.waiting.pop(token).set_result(None)


async def sessions(db: AsyncConnection) -> set[str]:
    return {name for (name,) in await (await db.execute("SELECT session FROM sessions")).fetchall()}


async def claim(url: str, session: str, known: Iterable[str]):
    """Refuse to continue if another session got its first worker since this one started.

    Two sessions can both see each other and both stop. They cannot both continue, because the later of the
    two reads follows both inserts.
    """
    async with await connect(url) as db:
        await db.execute("INSERT INTO sessions VALUES (%s)", (session,))
        if await sessions(db) != {session, *known}:
            raise SessionError


async def speak(socket: ServerConnection, frames: asyncio.Queue[Send | Close]):
    try:
        while isinstance(effect := await frames.get(), Send):
            await socket.send(effect.data)
        # The protocol has room for 123 bytes.
        code = 1000 if effect.cause == Cause.CAUSE_LEFT else 1008
        await socket.close(code, effect.reason.encode()[:123].decode(errors="ignore"))
    except ConnectionClosed:
        pass  # The reader reports it.


# The most workers of one build that can be connected at once, unless somebody chooses another number.
WORKERS = 256


@asynccontextmanager
async def listen(
    db_url: str,
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    timeout: float = 30,
    workers: int = WORKERS,
    dataflow_workers: int = 1,
    drain: Drain | None = None,
    allow_repeats: bool = False,
    journal: Path | None = None,
    journal_limit: int = 256 << 20,
) -> AsyncGenerator[str]:
    """Run the application that is installed in this database, and yield the address for its workers.

    workers bounds the workers of each build, so those of the next one can connect before the switch.
    """
    if min(workers, dataflow_workers) < 1:
        raise ValueError("workers must be positive")
    links = Links(timeout)
    async with await connect(db_url) as conn:
        # The subscription brings the builds again. This read finds a broken installation before anybody connects.
        for deployed in await installed(conn):
            links.learn(deployed)
        known = await sessions(conn)
    if known and not allow_repeats:
        raise SessionError
    session = uuid4().hex
    record = None
    if journal is not None:
        record = writer(journal, journal_limit)
        record(Boot(session, workers, timeout))

    inbox = Inbox()
    # The engine waits here while Materialize is slow. Nothing in transact waits for the engine.
    outbox: asyncio.Queue[Effect] = asyncio.Queue(maxsize=64)
    numbers, processes = count(1), count(1)
    speakers: dict[int, asyncio.Queue[Send | Close]] = {}
    connections: dict[int, Connection] = {}
    if drain is not None:
        drain.inbox = inbox

    async def emit(effect: Effect):
        match effect:
            case Send(peer) | Close(peer):
                # The connection can be lost already, and then the engine hears of it soon.
                if peer in connections:
                    connections[peer].emit(effect)
                elif peer in speakers:
                    speakers[peer].put_nowait(effect)
            case Claim(name):
                await claim(db_url, name, known)
            case _:
                await outbox.put(effect)

    async def handler(socket: ServerConnection):
        if socket.request is None or socket.request.path != "/connect":
            await socket.close(1008, "wrong endpoint")
            return
        if socket.subprotocol == SUBPROTOCOL:
            links.add(socket)
            try:
                await Connection(socket, inbox, next(processes), numbers, connections, links, timeout).run()
            finally:
                links.sockets.discard(socket)
            return
        number, process = next(numbers), next(processes)
        links.add(socket)
        speakers[number] = asyncio.Queue()
        speaker = asyncio.create_task(speak(socket, speakers[number]))
        # Each connection counts as a process of its own.
        inbox.put(Connected(number, process))
        try:
            async with asyncio.timeout(timeout) as hello:
                async for data in socket:
                    hello.reschedule(None)
                    # An empty frame is as wrong as a text frame.
                    if not await inbox.offer(Received(number, data if isinstance(data, bytes) else b"")):
                        break
        except (ConnectionClosed, TimeoutError):
            pass
        finally:
            speaker.cancel()
            links.sockets.discard(socket)
            del speakers[number]
            inbox.put(Gone(process))

    async with (
        await connect(db_url) as mirror,
        server(PROGRAM, INPUTS, dataflow_workers) as db,
        asyncio.TaskGroup() as tasks,
    ):
        if drain is not None:
            drain.server = db
        engine = Engine(db, session, workers, timeout, emit)
        running = [
            tasks.create_task(subscribe(db_url, inbox, links)),
            tasks.create_task(transact(mirror, outbox, inbox, drain)),
            tasks.create_task(inbox.drive(engine, record)),
        ]
        async with serve(
            handler,
            host,
            port,
            max_size=8 << 20,
            ping_interval=20,
            ping_timeout=links.patience,
            select_subprotocol=lambda _, offered: Subprotocol(SUBPROTOCOL) if SUBPROTOCOL in offered else None,
        ) as ws:
            try:
                yield f"ws://{host}:{ws.sockets[0].getsockname()[1]}/connect"
            finally:
                # The engine stops first. Otherwise it would take the closing sockets for lost workers.
                for task in running:
                    task.cancel()
                inbox.close()
