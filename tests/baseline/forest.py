"""Test harness for the original certification benchmark."""

from contextlib import asynccontextmanager

from psycopg.conninfo import make_conninfo

from tests.baseline import engine
from tests.baseline.install import install
from tests.baseline.maintenance import maintain
from tests.engine.test_loops import ran, sent
from tests.reference.db import scratch


@asynccontextmanager
async def lab(mz, app, size=13):
    ran.clear()
    sent.clear()
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.events (id text,rev int,value int)")
        db.execute("CREATE VIEW app.cells AS SELECT DISTINCT ON (id) id,value FROM app.events ORDER BY id,rev DESC")
        db.execute("CREATE TABLE app.jobs (size int,revision int)")
        db.execute("CREATE VIEW app.driver AS SELECT 'i'::text AS id,* FROM app.jobs ORDER BY revision DESC LIMIT 1")
        db.execute("INSERT INTO app.events SELECT i::text,0,2 FROM generate_series(0,%s) AS g(i)", (size - 1,))
        db.execute("INSERT INTO app.jobs VALUES (%s,0)", (size,))
        install(db, app)
        db.execute("CREATE INDEX test_desired ON desired (owner)")
        url = make_conninfo(mz, dbname=db.info.dbname)
        rev = 0

        def edit(changes):
            nonlocal rev
            rev += 1
            with db.transaction():
                for key, value in changes.items():
                    if key == "driver":
                        db.execute("INSERT INTO app.jobs VALUES (%s,%s)", (value, rev))
                    else:
                        db.execute("INSERT INTO app.events VALUES (%s,%s,%s)", (str(key), rev, value))

        def rows(query, *args):
            return db.execute(query, args).fetchall()

        async with await engine.connect(url) as writer:

            async def tick(worker):
                return await engine.step(writer, worker, app, "decide:i")

            async def drain(worker, limit=200, *, prune=False):
                for _ in range(limit):
                    if not await tick(worker):
                        if prune:
                            while await maintain(writer):
                                pass
                        return
                raise AssertionError((rows("SELECT * FROM work"), ran))

            yield rows, edit, tick, drain
