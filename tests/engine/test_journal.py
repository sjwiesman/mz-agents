"""Concurrent first writes share the workflow ordering feed and checkpoint."""

import asyncio
from contextlib import asynccontextmanager

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from examples.workflows.ordered.app import app
from mz_workflows.runtime import journal
from mz_workflows.runtime.cycle import checkpoint
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import connect, feed, maintain, relay
from tests.reference.db import scratch


@asynccontextmanager
async def ordering(url):
    async with await connect(url) as clock, feed(url) as stream, asyncio.TaskGroup() as group:
        pump = group.create_task(relay(clock, stream))
        try:
            yield clock
        finally:
            pump.cancel()


def test_atomic_positions(mz):
    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)

        async def compete(i):
            request = "retry" if i < 4 else str(i)
            with psycopg.connect(url, autocommit=True) as conn:
                return await journal.append(conn, "room", request, "team-" + request)

        async with ordering(url) as clock, asyncio.timeout(35):
            positions = await asyncio.gather(*(compete(i) for i in range(8)))
            assert len(set(positions[:4])) == 1
            assert sorted(positions[3:]) == [1, 2, 3, 4, 5]
            before = db.execute("SELECT * FROM journal.entries ORDER BY ordinal").fetchall()
            await checkpoint(clock)
            while await maintain(clock, 1):
                pass
            assert db.execute("SELECT * FROM journal.entries ORDER BY ordinal").fetchall() == before
            assert await journal.append(db, "room", "retry", "team-retry") == positions[0]
            with pytest.raises(ValueError, match="different"):
                await journal.append(db, "room", "retry", "other")
            assert await journal.claim(db, "stage", "x", "blue")
            assert not await journal.claim(db, "stage", "y", "red")
            assert await journal.claim(db, "stage", "x", "blue")
            with db.transaction(), pytest.raises(ValueError, match="autocommit"):
                journal.submit(db, "other", "1", "test")
            [(text,)] = db.execute(
                "EXPLAIN PLAN FOR SELECT ordinal,body FROM journal.entries WHERE stream='room' AND request_id='0'"
            ).fetchall()
            assert "journal_request_idx (lookup)" in text, text

    with scratch(mz) as db:
        journal.install(db)
        install(db, app)
        asyncio.run(run(db))
