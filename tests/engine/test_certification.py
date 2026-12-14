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
