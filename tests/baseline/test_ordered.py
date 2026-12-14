"""An unknown head stops later messages through worker loss and recovery."""

import asyncio

from psycopg.conninfo import make_conninfo

from examples.workflows.ordered.app import app, deliver
from examples.workflows.ordered.demo import setup
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.sdk.worker import serve
from tests.baseline import engine
from tests.baseline.install import install
from tests.baseline.test_providers import until
from tests.reference.db import scratch


def test_unknown_predecessor(mz, monkeypatch):
    sent = []

    async def provider(ctx, target):
        sent.append(target.ordinal)
        if target.ordinal == 2:
            raise TimeoutError("provider applied it but lost the receipt")
        return target.ordinal

    monkeypatch.setattr(deliver, "body", provider)

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)

        def rows(query):
            return db.execute(query).fetchall()

        async with engine.listen(app, url) as address:
            task = asyncio.create_task(serve(app, address))
            await until(lambda: rows("SELECT attempt FROM reported WHERE status='unknown'"))
            db.execute("INSERT INTO app.scan_events VALUES ('P',4,'porch')")
            assert not rows("SELECT * FROM dispatch")
            assert sent == [1, 2]
        await task
        [(operation,)] = rows("SELECT operation FROM unresolved")
        async with await engine.connect(url) as writer:
            await engine.resolve(writer, app, operation, pb.Outcome(result="2"), evidence="archive/2")

        async with engine.listen(app, url) as address:
            task = asyncio.create_task(serve(app, address))
            await until(lambda: rows("SELECT value FROM workflow_outputs") == [(4,)])
            db.execute("INSERT INTO app.scan_events VALUES ('P',4,'porch')")
            assert not rows("SELECT * FROM dispatch")
            assert sent == [1, 2, 3, 4]

            def prefix():
                return dict(
                    rows("""
                    SELECT k, eid FROM members JOIN reads_by_node USING (eid)
                    WHERE source='app.scans' AND k IN ('P/1', 'P/2', 'P/3', 'P/4')
                """)
                )

            previous = prefix()
            assert len(previous) == 4
            db.execute("INSERT INTO app.scan_events VALUES ('P',5,'mailroom')")
            await until(lambda: rows("SELECT value FROM workflow_outputs") == [(5,)])
            assert prefix() == previous
            assert sent == [1, 2, 3, 4, 5]
        await task

    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        setup(db)
        db.execute("INSERT INTO app.scan_events VALUES ('P',1,'depot'), ('P',2,'van'), ('P',3,'locker')")
        install(db, app)
        db.execute("CREATE INDEX test_reports ON reported(status)")
        asyncio.run(run(db))
