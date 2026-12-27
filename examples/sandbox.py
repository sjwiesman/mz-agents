"""Run a local example with a real runtime, WebSocket worker and disposable database."""

import asyncio
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import LiteralString
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from mz_workflows.sdk.worker import serve
from mz_workflows_runtime.cli import DEFAULT_URL
from mz_workflows_runtime.deployment import install, prepare
from mz_workflows_runtime.listener import Drain, listen


@dataclass
class Demo:
    db: psycopg.Connection
    workers: list[asyncio.Task]
    address: str
    drain: Drain
    # How many workers share a process. Here each process is a task.
    each: int = 1
    # Set it to let the first workers finish their jobs and go.
    stopping: asyncio.Event = field(default_factory=asyncio.Event)

    async def stop(self):
        for worker in self.workers:
            worker.cancel()
        await asyncio.gather(*self.workers, return_exceptions=True)

    async def restart(self, app):
        """Replace all WebSocket workers without retaining Python state."""
        await self.stop()
        self.workers = [asyncio.create_task(serve(app, self.address, workers=self.each)) for _ in self.workers]

    def rows(self, query: LiteralString):
        return self.db.execute(query).fetchall()

    async def outputs(self, *, invalid: tuple[str, ...] = ()):
        """Read the entire output view once the writer has no dispatchable work.

        An idle writer may still have blocked decisions. Check validity at
        the same timestamp so a stale result cannot pass as a fresh decision.
        """
        async with asyncio.timeout(90):
            await self.drain.wait()
            with self.db.transaction():
                actual = self.rows("SELECT workflow || ':' || row_key, last_value, valid FROM decision_status")
                current = dict(self.rows("SELECT owner, value FROM workflow_outputs"))
                assert current == {k: v for k, v, valid in actual if valid}
        values = {key: value for key, value, _ in actual}
        assert len(actual) == len(values), actual
        assert {key for key, _, valid in actual if not valid} == set(invalid), actual
        return values

    async def expect(self, outputs: dict, *, invalid: tuple[str, ...] = ()):
        actual = await self.outputs(invalid=invalid)
        assert actual == outputs, (actual, outputs)


@asynccontextmanager
async def sandbox(app, setup, *, workers=1, each=1):
    url = os.getenv("MZ_URL", DEFAULT_URL)
    name = f"demo_{uuid4().hex}"
    database = sql.Identifier(name)
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(database))
        try:
            with psycopg.connect(url, dbname=name, autocommit=True) as db:
                db.execute("SET transaction_isolation='strict serializable'")
                db.execute("CREATE SCHEMA app")
                # The views of an example can read the decision history, which prepare creates.
                prepare(db)
                setup(db)
                install(db, app.build_artifact())
                drain = Drain()
                address = make_conninfo(url, dbname=name)
                async with listen(address, drain=drain, timeout=40, workers=workers * each) as address:
                    demo = Demo(db, [], address, drain, each)
                    demo.workers = [
                        asyncio.create_task(serve(app, address, workers=each, stop=demo.stopping))
                        for _ in range(workers)
                    ]
                    try:
                        yield demo
                    finally:
                        await demo.stop()
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(database))
