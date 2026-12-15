"""Run one continuous ordering feed and dispatch SQL work to stateless workers."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from psycopg import AsyncConnection
from websockets.asyncio.server import ServerConnection, serve

from mz_workflows import App
from mz_workflows.protocol.session import ProtocolError, decode
from mz_workflows.runtime import approvals, cycle
from mz_workflows.runtime.graph import one
from mz_workflows.runtime.prefix import connect, feed, relay, submit

type Hint = tuple[str, str, str, str | None]


async def subscribe(url: str, queue: asyncio.Queue[Hint]) -> None:
    async with await connect(url) as sub:
        # Progress also gives the stream a flush boundary when an owner
        # has no other notifications until this one is processed.
        changes = sub.cursor().stream("SUBSCRIBE dispatch WITH (PROGRESS)")
        async for _, progress, diff, kind, owner, resource, token in changes:
            if not progress and diff > 0:
                queue.put_nowait((kind, owner, resource, token))
        raise ConnectionError("dispatch subscription ended")


async def step(db: AsyncConnection, socket: ServerConnection, app: App, hint: Hint) -> None:
    """Re-read at a fresh pin. A hint conveys no authority to call a provider."""
    kind, owner, resource, token = hint
    if kind == "evaluate":
        proposal = await cycle.evaluate(db, socket, app, owner)
    elif kind == "expire":
        proposal = await approvals.expire(db, resource)
    elif kind == "sample":
        proposal = await cycle.sample(db, socket, app, resource)
    elif kind == "reserve":
        proposal = await cycle.reserve(db, owner, resource)
    else:
        assert kind == "deliver" and token
        reply = await cycle.deliver(db, socket, app, token)
        proposal = cycle.settle(reply) if reply else None
    if proposal:
        await submit(db, proposal)


@asynccontextmanager
async def listen(
    app: App, db_url: str, host: str = "127.0.0.1", port: int = 0, *, timeout: float = 30, workers: int = 1
) -> AsyncGenerator[str]:
    """Start the ordering feed before advertising the socket or accepting proposals."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    manifest = app.manifest
    queue = asyncio.Queue[Hint]()
    slots = asyncio.Semaphore(workers)

    async def drive(socket: ServerConnection):
        async with slots, await connect(db_url) as db:
            while True:
                hint = await queue.get()
                try:
                    async with asyncio.timeout(timeout):
                        await step(db, socket, app, hint)
                except asyncio.CancelledError:
                    # Repeating a pure function or a reservation is safe.
                    # An interrupted external call has no definitive answer.
                    if hint[0] != "deliver":
                        queue.put_nowait(hint)
                    raise

    async def handler(socket: ServerConnection) -> None:
        if socket.request is None or socket.request.path != "/connect":
            await socket.close(1008, "wrong endpoint")
            return
        hello = decode(await asyncio.wait_for(socket.recv(), timeout), "hello")
        if hello.hello.manifest != manifest:
            await socket.close(1008, "manifest mismatch")
            return
        worker = tasks.create_task(drive(socket))
        try:
            await socket.wait_closed()
        finally:
            worker.cancel()

    async with await connect(db_url) as clock:
        if await one(clock, "SELECT manifest FROM installed") != (manifest,):
            raise ProtocolError("deployment mismatch")
        async with (
            feed(db_url, guarded=bool(app.capacities or app.finalizers())) as stream,
            asyncio.TaskGroup() as tasks,
        ):
            pump = tasks.create_task(relay(clock, stream))
            sub = tasks.create_task(subscribe(db_url, queue))
            try:
                async with serve(handler, host, port, max_size=8 << 20) as server:
                    yield f"ws://{host}:{server.sockets[0].getsockname()[1]}/connect"
            finally:
                sub.cancel()
                pump.cancel()
