"""Run a local example with a real runtime, WebSocket worker and disposable database."""

import asyncio
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import LiteralString
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from mz_workflows.cli import DEFAULT_URL
from mz_workflows.runtime.engine import listen
from mz_workflows.runtime.install import install
from mz_workflows.sdk.worker import serve


@dataclass
class Demo:
    db: psycopg.Connection
    workers: list[asyncio.Task]
    address: str

    async def stop(self):
        for worker in self.workers:
            worker.cancel()
        await asyncio.gather(*self.workers, return_exceptions=True)

    async def restart(self, app):
        """Replace all WebSocket workers without retaining Python state."""
        await self.stop()
        self.workers = [asyncio.create_task(serve(app, self.address)) for _ in self.workers]

    def rows(self, query: LiteralString):
        return self.db.execute(query).fetchall()

    async def outputs(self, *, invalid: tuple[str, ...] = ()):
        """Read the entire output view once the writer has no dispatchable work.

        An idle writer may still have blocked decisions. Check validity at
        the same timestamp so a stale result cannot pass as a fresh decision.
        """
        async with asyncio.timeout(90):
            while True:
                for worker in self.workers:
                    if worker.done():
                        worker.result()
                        raise RuntimeError("worker disconnected")
                with self.db.transaction():
                    # Certification retracts a hint before the corresponding
                    # write is visible. Check in-flight tickets at this pin.
                    if not self.rows("""
                        SELECT owner FROM dispatch
                        UNION ALL SELECT ticket FROM outstanding
                        UNION ALL SELECT owner FROM unresolved
                        UNION ALL SELECT owner FROM needed_calls
                        LIMIT 1
                    """):
                        actual = self.rows("""
                            SELECT workflow || ':' || row_key, value, valid
                            FROM workflow_outputs LEFT JOIN decision_status USING (workflow, row_key)
                        """)
                        break
                await asyncio.sleep(0.1)
        values = {key: value for key, value, _ in actual}
        assert len(actual) == len(values), actual
        assert {key for key, _, valid in actual if not valid} == set(invalid), actual
        return values

    async def expect(self, outputs: dict, *, invalid: tuple[str, ...] = ()):
        actual = await self.outputs(invalid=invalid)
        assert actual == outputs, (actual, outputs)


@asynccontextmanager
async def sandbox(app, setup, *, workers=1):
    url = os.getenv("MZ_URL", DEFAULT_URL)
    name = f"demo_{uuid4().hex}"
    database = sql.Identifier(name)
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(database))
        try:
            with psycopg.connect(url, dbname=name, autocommit=True) as db:
                db.execute("SET transaction_isolation='strict serializable'")
                db.execute("CREATE SCHEMA app")
                setup(db)
                install(db, app)
                async with listen(app, make_conninfo(url, dbname=name), timeout=40, workers=workers) as address:
                    demo = Demo(db, [asyncio.create_task(serve(app, address)) for _ in range(workers)], address)
                    try:
                        yield demo
                    finally:
                        await demo.stop()
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} CASCADE").format(database))
