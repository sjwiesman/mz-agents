"""Drive the real wire one indexed decision at a time to expose admission races."""

import asyncio
from contextlib import asynccontextmanager

from psycopg.conninfo import make_conninfo
from websockets.asyncio.server import ServerConnection, serve

from examples.workflows.invoices.demo import demonstrate
from mz_workflows.protocol.session import decode
from mz_workflows.sdk import worker
from tests.reference.db import scratch


def test_demo(mz):
    with scratch(mz) as db:
        asyncio.run(demonstrate(make_conninfo(mz, dbname=db.info.dbname)))


@asynccontextmanager
async def connection(app, *, batch_size=128):
    ready = asyncio.Future[ServerConnection]()

    async def accept(socket):
        hello = decode(await socket.recv(), "hello")
        assert hello.hello.manifest == app.manifest
        ready.set_result(socket)
        await socket.wait_closed()

    async with serve(accept, "127.0.0.1", 0, max_size=8 << 20) as server:
        task = asyncio.create_task(
            worker.serve(app, f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect", batch_size=batch_size)
        )
        try:
            yield await asyncio.wait_for(ready, 5)
        finally:
            server.close()
            await task
