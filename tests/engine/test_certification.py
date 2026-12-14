"""Raw intent interleavings on independent strict serializable sessions."""

import asyncio
from pathlib import Path
from typing import LiteralString, cast

from psycopg.conninfo import make_conninfo

from mz_workflows.runtime import certification as occ, engine
from mz_workflows.runtime.install import SQL
from tests.reference.db import scratch


def setup(db):
    db.execute("CREATE SCHEMA mw")
    db.execute("SET search_path=mw")
    for statement in Path(SQL, "00_certification.sql").read_text().split(";"):
        if statement.strip():
            db.execute(cast(LiteralString, statement))


def test_concurrent_proposals(mz):
    async def run(url):
        async with await engine.connect(url) as a, await engine.connect(url) as b:
            async with occ.proposal(a, {("owner", "a"), ("budget", "shared")}) as first:
                assert await occ.eligible(a, first)
                async with occ.proposal(b, {("owner", "b"), ("budget", "shared")}) as second:
                    assert not await occ.eligible(b, second)
                    # Both lose if the second arrived before either validated.
                    assert not await occ.eligible(a, first)
                async with occ.proposal(b, {("owner", "b"), ("budget", "other")}) as independent:
                    assert await occ.eligible(b, independent)
                    assert await occ.eligible(a, first)
            assert not await occ.eligible(a, first)
            assert not await engine.one(a, "SELECT * FROM outstanding")
            plan = await engine.one(a, "EXPLAIN PLAN FOR SELECT ticket FROM certified WHERE ticket=%s", first)
            assert plan and "Index Lookup" in plan[0]

    with scratch(mz) as db:
        setup(db)
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))


def test_abandoned_writer(mz):
    async def run(url):
        async with await engine.connect(url) as crashed:
            await occ.announce(crashed, "dead", {("owner", "a")})
            assert await occ.eligible(crashed, "dead")
        async with await engine.connect(url) as live:
            async with occ.proposal(live, {("owner", "a")}) as contender:
                assert not await occ.eligible(live, contender)
            async with occ.proposal(live, {("owner", "b")}) as independent:
                assert await occ.eligible(live, independent)
        async with await engine.connect(url) as recovery:
            assert await occ.recover_abandoned(recovery, "dead")
            assert not await occ.recover_abandoned(recovery, "dead")
            await occ.announce(recovery, "interrupted", {("sweep", "")})
            assert await engine.one(recovery, "SELECT stamp FROM last_sweep") == (None,)
            assert await occ.recover_abandoned(recovery, "interrupted")
            cut = await engine.one(recovery, "SELECT stamp FROM last_sweep")
            assert cut and cut[0] > 0
            assert not await engine.one(recovery, "SELECT * FROM outstanding")

    with scratch(mz) as db:
        setup(db)
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))
