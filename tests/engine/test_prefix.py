"""Compare closed Materialize updates to a serial oracle, including garbage collection."""

import asyncio
from random import Random
from typing import LiteralString, cast

import pytest
from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.prefix import Proposal, closed, connect, feed, maintain, publish, submit
from scripts.prefix_demo import run
from tests.engine.test_booking import close_at
from tests.reference.db import scratch, snapshot


def test_strict_frontier():
    async def updates():
        yield 10, False, 1, "b"
        yield 10, True, None, None
        yield 10, False, 1, "a"
        yield 11, False, -1, "retired"
        yield 12, False, 1, "c"
        yield 12, True, None, None
        yield 14, True, None, None
        yield 15, False, 1, "unclosed"

    async def check():
        stream = closed(updates())
        assert await anext(stream) == [("b", 10), ("a", 10)]
        assert await anext(stream) == [("c", 12)]
        with pytest.raises(ConnectionError):
            await anext(stream)

    asyncio.run(check())


def test_paused_relay(mz):
    with scratch(mz, str(SQL / "prefix.sql"), "outbox.sql") as db:
        asyncio.run(run(make_conninfo(mz, dbname=db.info.dbname)))


def test_cascade_and_cleanup(mz):
    async def check(url):
        async with asyncio.timeout(30), await connect(url) as writer, await connect(url) as clock, feed(url) as stream:
            x, y, z = ("cell", "x"), ("cell", "y"), ("cell", "z")
            # One statement forces a common native timestamp in reverse ticket order.
            await submit(
                writer,
                Proposal("D", 0, {z: "stale"}, frozenset({y})),
                Proposal("C", 0, {y: "good"}),
                Proposal("B", 0, {x: "bad", y: "bad"}),
                Proposal("A", 0, {x: "good"}),
            )
            batch = await anext(stream)
            assert len(batch) == 4 and len({epoch for _, epoch in batch}) == 1
            # Even a read after the proposal inserts sees only the published prefix.
            seen, values = await snapshot(writer, {x, y, z})
            assert seen == 0 and not values
            await submit(writer, Proposal("0", seen, {x: "late"}))
            await publish(clock, batch)
            assert db.execute("SELECT ticket FROM survivors ORDER BY ticket").fetchall() == [("A",), ("C",)]
            assert db.execute("SELECT ticket FROM losers ORDER BY ticket").fetchall() == [("B",), ("D",)]
            assert db.execute("SELECT ticket FROM pending_tickets").fetchall() == [("0",)]
            # Leave the late proposal pending while removing both earlier losers.
            first = await snapshot(writer, {x, y, z})
            assert first == (batch[0][1], {x: "good", y: "good"})
            while await maintain(clock, 1):
                assert await snapshot(writer, {x, y, z}) == first
            await publish(clock, await anext(stream))
            assert db.execute("SELECT ticket FROM losers").fetchall() == [("0",)]
            second = await snapshot(writer, {x, y, z})
            assert second[0] > first[0] and second[1] == first[1]
            while await maintain(clock, 1):
                assert await snapshot(writer, {x, y, z}) == second
            assert db.execute("SELECT ticket FROM submitted ORDER BY ticket").fetchall() == [("A",), ("C",)]
            # The prefix survives deletion of every proposal at its highest timestamp.
            await submit(writer, Proposal("retry", second[0], {x: "fresh"}))
            await publish(clock, await anext(stream))
            assert (await snapshot(writer, {x}))[1] == {x: "fresh"}

    with scratch(mz, str(SQL / "prefix.sql"), "outbox.sql") as db:
        asyncio.run(check(make_conninfo(mz, dbname=db.info.dbname)))


def test_serial_equivalence(mz):
    async def check(url):
        rng = Random(314159)
        keys = [("cell", str(i)) for i in range(10)]
        prefixes = [0]
        versions = {}
        expected = {}
        winners = set()
        async with asyncio.timeout(60), await connect(url) as writer, await connect(url) as clock, feed(url) as stream:
            for step in range(12):
                proposals = []
                for j in range(16):
                    seen = rng.choice(prefixes[-4:])
                    ticket = f"{step:02}/{j:02}"
                    writes = {k: ticket for k in rng.sample(keys, rng.randint(1, 3))}
                    reads = frozenset(rng.sample(keys, rng.randrange(4)))
                    proposals.append(Proposal(ticket, seen, writes, reads))
                rng.shuffle(proposals)
                await submit(writer, *proposals)
                batch = await anext(stream)
                assert len(batch) == len(proposals) and len({ts for _, ts in batch}) == 1
                epoch = batch[0][1]
                await publish(clock, batch)
                prefixes.append(epoch)

                # An independent serial implementation applies whole transactions
                # in order and stores only the last committed version per key.
                for p in sorted(proposals, key=lambda p: p.ticket):
                    if all(versions.get(k, 0) <= p.seen for k in p.reads | p.writes.keys()):
                        winners.add(p.ticket)
                        expected.update(p.writes)
                        versions.update(dict.fromkeys(p.writes, epoch))
                actual = dict(db.execute("SELECT ticket,accepted FROM decisions").fetchall())
                assert all(actual[p.ticket] == (p.ticket in winners) for p in proposals)
                assert {ticket for ticket, ok in actual.items() if ok} == winners
                assert await snapshot(writer, set(keys)) == (epoch, expected)
                if step % 3 == 2:
                    while await maintain(clock, 11):
                        assert {r[0] for r in db.execute("SELECT ticket FROM survivors")} == winners
                    assert await snapshot(writer, set(keys)) == (epoch, expected)
                    assert db.execute("SELECT count(*) FROM submitted").fetchone() == (len(winners),)
            assert 0 < len(winners) < 192

    with scratch(mz, str(SQL / "prefix.sql"), "outbox.sql") as db:
        asyncio.run(check(make_conninfo(mz, dbname=db.info.dbname)))


def test_alternate_writes(mz):
    x, y, z = ("cell", "x"), ("cell", "y"), ("cell", "z")
    lane = ("quota", "A")
    for invalid in ({lane: "bad"}, {z: "bad"}):
        with pytest.raises(ValueError, match="ordinary writes"):
            list(Proposal("bad", 0, {x: "ok", lane: "[1,0]"}, on_short=invalid).rows())

    async def check(url):
        async with await connect(url) as writer:
            # Only x survives the denial. It invalidates C, while y stays free for B.
            await close_at(
                writer,
                10,
                Proposal("D", 0, {z: "wait", lane: "[2,1]"}),
                Proposal("C", 0, {x: "never", lane: "[1,0]"}, on_short={x: "stale"}),
                Proposal("B", 0, {y: "ok"}),
                Proposal("A", 0, {x: "success", y: "unused", lane: "[1,0]"}, on_short={x: "fallback"}),
            )
            await close_at(writer, 20, Proposal("E", 10, {x: "new"}, bind=frozenset({x})))
            assert dict(db.execute("SELECT ticket, verdict FROM validations")) == {
                "A": "deny",
                "B": "accept",
                "C": "retry",
                "D": "wait",
                "E": "retry",
            }
            assert dict(db.execute("SELECT k, val FROM heads")) == {"x": "fallback", "y": "ok"}

    with scratch(mz, str(SQL / "prefix.sql")) as db:
        asyncio.run(check(make_conninfo(mz, dbname=db.info.dbname)))


def test_same_time_conversion(mz):
    async def check(url):
        async with await connect(url) as writer:
            book, release = ("quota", "book"), ("quota", "release")
            # Both lanes start with three units held at price two.
            await close_at(writer, 10, Proposal("hold", 0, {book: "[0,15,6,2]", release: "[0,15,6,2]"}))
            # Both quotes see the holds. The earlier ticket converts one to
            # live units and releases the other before either quote is tested.
            x, y = ("cell", "x"), ("cell", "y")
            await close_at(
                writer,
                20,
                Proposal("C", 10, {y: "fits", release: "[3,15,0,5]"}, on_short={y: "short"}),
                Proposal("B", 10, {x: "fits", book: "[1,15,0,5]"}, on_short={x: "short"}),
                Proposal("A", 10, {book: "[3,null,-6]", release: "[0,null,-6]"}),
            )
            assert dict(db.execute("SELECT k, val FROM heads WHERE scope='cell'")) == {"x": "short", "y": "fits"}
            assert db.execute("SELECT k, total, held FROM admitted_totals ORDER BY k").fetchall() == [
                ("book", 3, 0),
                ("release", 3, 0),
            ]

    with scratch(mz, str(SQL / "prefix.sql")) as db:
        asyncio.run(check(make_conninfo(mz, dbname=db.info.dbname)))


def test_indexed_paths(mz):
    with scratch(mz, str(SQL / "prefix.sql"), "outbox.sql") as db:
        for query, name in [
            ("SUBSCRIBE submitted WITH (SNAPSHOT=false, PROGRESS)", "submitted_primary_idx"),
            ("SUBSCRIBE outbox WITH (SNAPSHOT=false, PROGRESS)", "outbox_idx"),
            ("SUBSCRIBE (SELECT accepted FROM decisions WHERE ticket='a')", "decisions_idx"),
            ("SELECT epoch FROM closed_prefix", "closed_prefix_primary_idx"),
            ("SELECT val FROM heads WHERE scope='output' AND k='owner'", "heads_idx"),
            ("SELECT ticket FROM losers LIMIT 128", "losers_primary_idx"),
            ("SELECT batch_key FROM retire_groups LIMIT 128", "retire_groups_primary_idx"),
            ("SELECT * FROM retire_rows WHERE batch_key IN ('t:a','s:1')", "retire_rows_idx (lookup)"),
            ("SELECT ticket FROM retire_assignments LIMIT 128", "retire_assignments_primary_idx"),
            ("SELECT epoch FROM retire_stamps LIMIT 128", "retire_stamps_primary_idx"),
        ]:
            plan = db.execute(cast(LiteralString, "EXPLAIN PLAN FOR " + query)).fetchone()
            assert plan and name in plan[0], plan
