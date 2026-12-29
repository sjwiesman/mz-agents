"""Connect the engine to the world: sockets, Materialize and one random session ID.

Everything that happens becomes an entry in one queue. The order of that queue is the only order there is.
The engine takes one entry at a time, after the entry is in the journal, and this module carries out the
effects. A decision made here would escape both the journal and the simulator, so there are none.
"""

import asyncio
import logging
from base64 import b64decode
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, aclosing, asynccontextmanager
from dataclasses import dataclass, field
from itertools import count
from pathlib import Path
from typing import cast
from uuid import uuid4

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve
from websockets.typing import Subprotocol

from mz_workflows_contracts.protocol.session import SUBPROTOCOL

from .bridge import Cut, cuts, insert
from .connections import Connection
from .deployment import installed
from .engine import INPUTS, PROGRAM, Claim, Close, Effect, Engine, Fence, Publish, Send, Settled
from .host import Host, runtime
from .inbox import Inbox
from .journal import Boot, Fenced, Idle, writer
from .packets import MESSAGE
from .prefix import connect
from .recovery import HOST_INPUTS, DurableEngine, recover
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
        await feed(cuts(stream), inbox, links)


async def follow(db: Host, inbox: Inbox, links: Links):
    async with aclosing(db.cuts()) as stream:
        await feed(stream, inbox, links)


async def feed(stream: AsyncIterator[Cut], inbox: Inbox, links: Links):
    async for cut in stream:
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


async def transact(
    now: Callable[[], Awaitable[int]],
    publish: Callable[[Publish], Awaitable[None]] | None,
    outbox: asyncio.Queue[Effect],
    inbox: Inbox,
    drain: Drain | None,
):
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
                inbox.put(Fenced(number, await now()))
            case Publish() if publish is not None:
                await publish(effect)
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


# The most workers of one build that can be connected at once, unless somebody chooses another number.
WORKERS = 256


@dataclass
class Workers:
    """The side of the listener that the workers see. It is the same for every dataflow."""

    host: str
    port: int
    timeout: float
    links: Links
    inbox: Inbox = field(default_factory=Inbox)
    # The engine waits here while Materialize is slow. Nothing in transact waits for the engine.
    outbox: asyncio.Queue[Effect] = field(default_factory=lambda: asyncio.Queue(maxsize=64))
    connections: dict[int, Connection] = field(default_factory=dict)

    async def emit(self, effect: Effect):
        match effect:
            case Send(peer) | Close(peer):
                # The connection can be lost already, and then the engine hears of it soon.
                if peer in self.connections:
                    self.connections[peer].emit(effect)
            case _:
                await self.outbox.put(effect)

    @asynccontextmanager
    async def serve(self, *running: asyncio.Task[None]) -> AsyncGenerator[str]:
        """Yield the address for workers. The tasks end first when it closes."""
        numbers, processes = count(1), count(1)

        async def handler(socket: ServerConnection):
            if socket.request is None or socket.request.path != "/connect":
                await socket.close(1008, "wrong endpoint")
                return
            if socket.subprotocol != SUBPROTOCOL:
                await socket.close(1008, "this worker is too old for the runtime: upgrade its SDK")
                return
            self.links.add(socket)
            try:
                await Connection(
                    socket, self.inbox, next(processes), numbers, self.connections, self.links, self.timeout
                ).run()
            finally:
                self.links.sockets.discard(socket)

        async with serve(
            handler,
            self.host,
            self.port,
            max_size=MESSAGE,
            # Compressing a frame of 8 MiB takes a quarter of a second, and every process would wait for that.
            compression=None,
            ping_interval=20,
            ping_timeout=self.links.patience,
            select_subprotocol=lambda _, offered: Subprotocol(SUBPROTOCOL) if SUBPROTOCOL in offered else None,
        ) as ws:
            try:
                yield f"ws://{self.host}:{ws.sockets[0].getsockname()[1]}/connect"
            finally:
                # The engine stops first. Otherwise it would take the closing sockets for lost workers.
                for task in running:
                    task.cancel()
                self.inbox.close()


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

    side = Workers(host, port, timeout, links)
    if drain is not None:
        drain.inbox = side.inbox

    async def emit(effect: Effect):
        if isinstance(effect, Claim):
            await claim(db_url, effect.session, known)
        else:
            await side.emit(effect)

    async with (
        await connect(db_url) as mirror,
        server(PROGRAM, INPUTS, dataflow_workers) as db,
        asyncio.TaskGroup() as tasks,
    ):

        async def publish(effect: Publish):
            await insert(mirror, effect.rows, effect.history, effect.diagnostics)

        if drain is not None:
            drain.server = db
        engine = Engine(db, session, workers, timeout, emit)
        async with side.serve(
            tasks.create_task(subscribe(db_url, side.inbox, links)),
            tasks.create_task(transact(lambda: database_time(mirror), publish, side.outbox, side.inbox, drain)),
            tasks.create_task(side.inbox.drive(engine, record)),
        ) as address:
            yield address


@asynccontextmanager
async def resume(
    artifact: bytes,
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    timeout: float = 30,
    workers: int = WORKERS,
    drain: Drain | None = None,
    connect: Callable[..., AbstractAsyncContextManager[Host]] = runtime,
) -> AsyncGenerator[str]:
    """Run the application on the DDIR runtime that Materialize gave to this container.

    This goes on where an earlier engine has stopped, whatever stopped it. It has no connection to SQL. The rows
    of the application come from the runtime, and its results are tables of the runtime.

    The artifact says which views the application declares. It can be that of any build that shares the runtime.
    mw.activations says which build runs.
    """
    if workers < 1:
        raise ValueError("workers must be positive")
    side = Workers(host, port, timeout, Links(timeout))
    if drain is not None:
        drain.inbox = side.inbox

    async def emit(effect: Effect):
        # No session has to claim the runtime, and the tables of a cut are complete before the engine sees it.
        if not isinstance(effect, Claim | Publish):
            await side.emit(effect)

    async with connect(load(artifact), HOST_INPUTS) as db:
        found = await recover(db)
        if drain is not None:
            drain.server = db
        engine = DurableEngine(db, found, uuid4().hex, workers, timeout, emit)
        async with (
            asyncio.TaskGroup() as tasks,
            side.serve(
                tasks.create_task(follow(db, side.inbox, side.links)),
                tasks.create_task(transact(db.now, None, side.outbox, side.inbox, drain)),
                tasks.create_task(side.inbox.drive(engine, None)),
            ) as address,
        ):
            yield address
