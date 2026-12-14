"""An unknown head stops later messages through worker loss and recovery."""

import asyncio

from psycopg.conninfo import make_conninfo

from examples.workflows.ordered.app import app, deliver
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.sdk.worker import serve
from tests.baseline import engine, journal
from tests.baseline.install import install
from tests.baseline.test_providers import until
from tests.reference.db import scratch


def test_unknown_predecessor(mz, monkeypatch):
    sent = []

    async def provider(op):
        sent.append(op.target.ordinal)
        if op.target.ordinal == 2:
            raise TimeoutError("provider applied it but lost the receipt")
        return op.target.ordinal

    monkeypatch.setattr(deliver, "body", provider)

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)

        def rows(query):
            return db.execute(query).fetchall()

        async with engine.listen(app, url) as address:
            task = asyncio.create_task(serve(app, address))
            await until(lambda: rows("SELECT attempt FROM reported WHERE status='unknown'"))
            journal.append(db, "P", "s4", "porch")
            assert not rows("SELECT * FROM dispatch")
            assert sent == [1, 2]
        await task
        [(operation,)] = rows("SELECT operation FROM unresolved")
        async with await engine.connect(url) as writer:
            await engine.resolve(writer, app, operation, pb.Outcome(result="2"), evidence="archive/2")

        async with engine.listen(app, url) as address:
            task = asyncio.create_task(serve(app, address))
            await until(lambda: rows("SELECT value FROM workflow_outputs") == [(4,)])
            assert journal.append(db, "P", "s4", "porch") == 4
            assert not rows("SELECT * FROM dispatch")
            assert sent == [1, 2, 3, 4]

            def prefix():
                return dict(
                    rows("""
                    SELECT k, eid FROM members JOIN reads_by_node USING (eid)
                    WHERE source='journal.entries' AND k IN ('P/1', 'P/2', 'P/3', 'P/4')
                """)
                )

            previous = prefix()
            assert len(previous) == 4
            journal.append(db, "P", "s5", "mailroom")
            await until(lambda: rows("SELECT value FROM workflow_outputs") == [(5,)])
            assert prefix() == previous
            assert sent == [1, 2, 3, 4, 5]
        await task

    with scratch(mz) as db:
        journal.install(db)
        for i, scan in enumerate(("depot", "van", "locker"), 1):
            journal.append(db, "P", f"s{i}", scan)
        install(db, app)
        db.execute("CREATE INDEX test_reports ON reported(status)")
        asyncio.run(run(db))
