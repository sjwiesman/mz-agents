"""Connect the engine to the world: sockets, Materialize and one random session ID.

Everything that happens becomes an entry in the queue of the engine or of one of its shards. The order of a queue
is the only order that its reader sees. It takes one entry at a time, after the entry is in the journal, and this
module carries out the effects. A decision made here would escape both the journal and the simulator, so there are none.
"""

import asyncio
import logging
from base64 import b64decode
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, aclosing, asynccontextmanager
from dataclasses import dataclass, field
from functools import partial
from itertools import count
from pathlib import Path
from typing import cast
from uuid import uuid4

from psycopg import AsyncConnection

from .bridge import Cut, cuts, insert
from .deployment import installed
from .engine import AHEAD, INPUTS, PROGRAM, Claim, Close, Effect, Engine, Fence, Follow, Publish, Send, Settled, Tell
from .host import Host, runtime
from .inbox import Inbox
from .journal import Boot, Fenced, Idle, Told, writer
from .messages import Message
from .prefix import connect
from .processes import Remote, launched, welcome
from .recovery import HOST_INPUTS, DurableEngine, recover
from .registry import load
from .server import Server, server
from .shard import Shard
from .sides import Links, Side, door, results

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
        rows = await self.server.peek("witnesses", self.server.complete, source)
        return {v[0]: (v[1], v[2]) for r in rows if isinstance(v := r.value, tuple)}

    async def wait(self):
        token = next(self.tokens)
        done = self.waiting[token] = asyncio.get_running_loop().create_future()
        self.inbox.put(Idle(token))
        await done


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


def deliver(sender: int | None, to: int | None, inbox: Inbox, message: Message):
    inbox.put(Told(sender, message))


@dataclass
class Workers:
    """The side of the listener that the workers see. It is the same for every dataflow."""

    host: str
    port: int
    timeout: float
    links: Links
    shards: int
    # The engine waits here while Materialize is slow. Nothing in transact waits for the engine.
    outbox: asyncio.Queue[Effect] = field(default_factory=lambda: asyncio.Queue(maxsize=64))
    center: Side = field(default_factory=lambda: Side(None))
    sides: list[Side] = field(init=False)
    # The shards, if each has a process of its own.
    remotes: list[Remote] = field(default_factory=list)

    def __post_init__(self):
        self.sides = [Side(i) for i in range(self.shards)]

    @property
    def inbox(self) -> Inbox:
        return self.center.inbox

    async def emit(self, side: Side, effect: Effect):
        match effect:
            case Tell(to, message) if self.remotes and to is not None:
                await self.remotes[to].tell(message)
            case Tell(to, message):
                deliver(side.index, to, (self.center if to is None else self.sides[to]).inbox, message)
            case Send() | Close() | Follow():
                side.emit(effect)
            case _:
                await self.outbox.put(effect)

    def run(
        self,
        tasks: asyncio.TaskGroup,
        engine: Engine,
        db: Server,
        record: Callable[..., None] | None = None,
        watched: bool = False,
    ) -> list[asyncio.Task[None]]:
        """Start the engine and its shards."""
        parts: list[tuple[Side, Engine | Shard, Server]] = [(self.center, engine, db)]
        for side in () if self.remotes else self.sides:
            assert side.index is not None
            window = db.window(side.index, self.shards)
            emit = partial(self.emit, side)
            parts.append((side, Shard(window, engine.session, side.index, self.shards, watched, emit), window))
        return [
            tasks.create_task(task)
            for side, part, source in parts
            for task in (
                results(source, side.following, side.inbox),
                side.inbox.drive(part, partial(record, shard=side.index) if record else None),
            )
        ]

    @asynccontextmanager
    async def serve(self, *running: asyncio.Task[None]) -> AsyncGenerator[str]:
        """Yield the address for workers. The tasks end first when it closes."""
        if self.remotes:
            opened = welcome(self.host, self.port, self.remotes)
        else:
            choose = partial(min, self.sides, key=lambda side: side.sockets)
            opened = door(choose, self.links, self.timeout, count(1), host=self.host, port=self.port)
        async with opened as found:
            try:
                yield f"ws://{self.host}:{next(iter(found.sockets)).getsockname()[1]}/connect"
            finally:
                # The engine stops first. Otherwise it would take the closing sockets for lost workers.
                for task in running:
                    task.cancel()
                for side in (self.center, *self.sides):
                    side.inbox.close()


@asynccontextmanager
async def listen(
    db_url: str,
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    timeout: float = 30,
    workers: int = WORKERS,
    ahead: int = AHEAD,
    shards: int = 1,
    dataflow_workers: int = 1,
    drain: Drain | None = None,
    allow_repeats: bool = False,
    journal: Path | None = None,
    journal_limit: int = 256 << 20,
) -> AsyncGenerator[str]:
    """Run the application that is installed in this database, and yield the address for its workers.

    workers bounds the workers of each build, so those of the next one can connect before the switch.
    """
    if min(workers, dataflow_workers, ahead, shards) < 1:
        raise ValueError("workers, ahead and shards must be positive")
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
        record(Boot(session, workers, timeout, ahead, shards), None)

    side = Workers(host, port, timeout, links, shards)
    if drain is not None:
        drain.inbox = side.inbox

    async def emit(effect: Effect):
        if isinstance(effect, Claim):
            await claim(db_url, effect.session, known)
        else:
            await side.emit(side.center, effect)

    async with (
        await connect(db_url) as mirror,
        server(PROGRAM, INPUTS, dataflow_workers) as db,
        asyncio.TaskGroup() as tasks,
    ):

        async def publish(effect: Publish):
            await insert(mirror, effect.rows, effect.history, effect.diagnostics)

        if drain is not None:
            drain.server = db
        engine = Engine(db, session, workers, timeout, ahead, shards, emit)
        async with side.serve(
            tasks.create_task(subscribe(db_url, side.inbox, links)),
            tasks.create_task(transact(lambda: database_time(mirror), publish, side.outbox, side.inbox, drain)),
            *side.run(tasks, engine, db, record, watched=True),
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
    ahead: int = AHEAD,
    shards: int = 1,
    drain: Drain | None = None,
    apart: bool = False,
    connect: Callable[..., AbstractAsyncContextManager[Host]] = runtime,
) -> AsyncGenerator[str]:
    """Run the application on the DDIR runtime that Materialize gave to this container.

    This goes on where an earlier engine has stopped, whatever stopped it. It has no connection to SQL. The rows
    of the application come from the runtime, and its results are tables of the runtime.

    The artifact says which views the application declares. It can be that of any build that shares the runtime.
    mw.activations says which build runs.

    apart gives each shard a process of its own. If one of them ends, all do.
    """
    if min(workers, ahead, shards) < 1:
        raise ValueError("workers, ahead and shards must be positive")
    side = Workers(host, port, timeout, Links(timeout), shards)
    if drain is not None:
        drain.inbox = side.inbox

    async def emit(effect: Effect):
        # No session has to claim the runtime, and the tables of a cut are complete before the engine sees it.
        if not isinstance(effect, Claim | Publish):
            await side.emit(side.center, effect)

    async with connect(load(artifact), HOST_INPUTS) as db:
        found = await recover(db)
        if drain is not None:
            drain.server = db
        engine = DurableEngine(db, found, uuid4().hex, workers, timeout, ahead, shards, emit)
        async with (
            asyncio.TaskGroup() as tasks,
            launched(shards if apart else 0, engine.session, db, timeout, side.inbox, tasks) as side.remotes,
            side.serve(
                tasks.create_task(follow(db, side.inbox, side.links)),
                tasks.create_task(transact(db.now, None, side.outbox, side.inbox, drain)),
                *side.run(tasks, engine, db),
            ) as address,
        ):
            yield address
