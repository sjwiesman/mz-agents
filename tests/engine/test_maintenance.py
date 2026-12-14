"""Check the same retirement groups with and without signed writes."""

import asyncio
import os

import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.maintenance import can_retract, maintain
from mz_workflows.runtime.prefix import Proposal, append, connect, submit
from tests.reference.db import scratch


def test_retirement_groups(mz, monkeypatch):
    async def run(url):
        async with await connect(url) as db:
            # The rejected ticket has more accesses than one INSERT chunk.
            # Losing its read alone would make all those writes eligible.
            guard = ("cell", "guard")
            payload = ' { "x": "é" } '
            writes = {("cell", str(i)): payload for i in range(257)}
            await submit(
                db,
                Proposal("s:10", 0, writes, frozenset({guard})),
                Proposal("old", 0, {guard: "current"}),
                Proposal("live", 10, {("cell", "next"): "ok"}),
                Proposal("pending", 0, {guard: "pending"}),
            )
            await append(
                db,
                "assignments",
                [("old", 10), ("orphan", 8), ("s:10", 11), ("live", 11), (None, 10), (None, 11)],
            )
            await append(
                db,
                "checkpoints",
                [
                    (5, None, None, None, None, None),
                    (5, "first", 4, *guard, payload),
                    (10, None, None, None, None, None),
                    (10, "old", 10, *guard, "current"),
                ],
            )
            execute = db.execute
            statements = []

            async def trace(query, *args, **kwargs):
                statements.append(query.as_string(db) if isinstance(query, sql.Composable) else query)
                return await execute(query, *args, **kwargs)

            monkeypatch.setattr(db, "execute", trace)
            blind = await can_retract(db)
            if expected := os.getenv("MZ_EXPECT_REPEAT_ROW"):
                assert blind == (expected == "1")

            async def groups():
                return {key for (key,) in await (await db.execute("SELECT batch_key FROM retire_groups")).fetchall()}

            remaining = await groups()
            assert remaining == {"t:s:10", "t:old", "t:orphan", "s:10", "i:5"}
            while remaining:
                assert await maintain(db, 1) == 1
                after = await groups()
                assert after < remaining and len(after) == len(remaining) - 1
                remaining = after
                assert await (await db.execute("SELECT ticket FROM pending_tickets")).fetchall() == [("pending",)]
                assert await (await db.execute("SELECT epoch FROM closed_prefix")).fetchall() == [(11,)]
                assert dict(await (await db.execute("SELECT k,val FROM heads")).fetchall()) == {
                    "guard": "current",
                    "next": "ok",
                }
            assert not await maintain(db)
            assert await (await db.execute("SELECT * FROM retire_rows")).fetchall() == []
            assert await (await db.execute("SELECT ticket FROM survivors")).fetchall() == [("live",)]
            assert sum(s.startswith("EXPLAIN") for s in statements) == 1
            assert any("repeat_row(-1)" in s for s in statements) == blind
            assert any(s.startswith("DELETE") for s in statements) != blind
            assert any("FROM retire_rows WHERE" in s for s in statements) == blind

    with scratch(mz, str(SQL / "prefix.sql")) as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))


def test_retractions_roll_back_together(mz, monkeypatch):
    async def run(url):
        async with await connect(url) as db:
            if not await can_retract(db):
                pytest.skip("blind retractions are disabled")
            await submit(db, Proposal("bad", 1, {("cell", str(i)): "x" for i in range(257)}))
            await append(db, "assignments", [("bad", 1), (None, 1)])
            execute = db.execute
            writes = 0

            async def interrupt(query, *args, **kwargs):
                nonlocal writes
                if isinstance(query, sql.Composable) and "repeat_row(-1)" in query.as_string(db):
                    writes += 1
                    if writes == 3:
                        raise RuntimeError("interrupted batch")
                return await execute(query, *args, **kwargs)

            with monkeypatch.context() as patch:
                patch.setattr(db, "execute", interrupt)
                with pytest.raises(RuntimeError, match="interrupted batch"):
                    await maintain(db)
            assert await (await db.execute("SELECT count(*) FROM retire_rows")).fetchone() == (258,)
            assert await maintain(db) == 1
            assert not await maintain(db)

    with scratch(mz, str(SQL / "prefix.sql")) as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))
