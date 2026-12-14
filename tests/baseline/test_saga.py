"""Committed prefixes and their inverses survive replacement of every worker."""

import asyncio

from psycopg.conninfo import make_conninfo

from examples.workflows.saga.app import app, release
from mz_workflows.protocol import runtime_pb2 as pb
from tests.baseline import engine, journal
from tests.baseline.install import install
from tests.engine.test_effects import connection
from tests.reference.db import scratch


def test_interrupted_inverse(mz, monkeypatch):
    seen = []

    async def lost(op):
        seen.append(op.key)
        if len(seen) == 1:
            raise TimeoutError("lost acknowledgment")
        return op.key

    monkeypatch.setattr(release, "body", lost)

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)

        async def drain():
            for _ in range(30):
                async with await engine.connect(url) as writer, connection(app) as socket:
                    if not await engine.step(writer, socket, app, "book:orders/1"):
                        return
            raise AssertionError("did not settle")

        await drain()
        assert seen == ["orders/1/room"]
        assert not db.execute("SELECT * FROM workflow_outputs").fetchall()
        [(operation,)] = db.execute("SELECT operation FROM unresolved").fetchall()
        async with await engine.connect(url) as writer:
            await engine.resolve(writer, app, operation, pb.Outcome(result='"cancelled"'), evidence="desk")
        await drain()
        assert seen == ["orders/1/room", "orders/1/rail"]
        assert db.execute("SELECT value ->> 'status' FROM workflow_outputs").fetchall() == [("compensated",)]
        assert db.execute("SELECT count(*) FROM operation_history").fetchone() == (5,)

    with scratch(mz) as db:
        journal.install(db)
        journal.append(db, "orders", "trip", "express,inn,sold-out")
        install(db, app)
        asyncio.run(run(db))
