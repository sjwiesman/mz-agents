"""Exercise compaction against a live native ordering stream and real SDK evidence."""

import asyncio
from random import Random

from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.prefix import Proposal, connect, feed, maintain, publish, submit
from scripts.cycle_demo import Order, Policy, application, event, until
from tests.engine import test_loops as forest
from tests.engine.test_cycle import lab
from tests.engine.test_effects import connection
from tests.reference import cycle
from tests.reference.db import insert, scratch, snapshot


async def compact(writer):
    assert await cycle.checkpoint(writer) > 0
    assert await cycle.checkpoint(writer) == 0
    while await maintain(writer, 13):
        pass


def test_compacted_serial_order(mz):
    async def run(db, url):
        rng = Random(847)
        keys = [("cell", str(i)) for i in range(8)]
        epochs = [0]
        versions = {}
        state = {}
        async with await connect(url) as writer, await connect(url) as clock, feed(url) as stream:
            for turn in range(16):
                batch = []
                for i in range(8):
                    ticket = f"{turn:02}/{i}"
                    pin = epochs[-1] if i < 4 else rng.choice(epochs)
                    writes = {k: ticket for k in rng.sample(keys, rng.randint(1, 2))}
                    batch.append(Proposal(ticket, pin, writes, frozenset(rng.sample(keys, 2))))
                await submit(writer, *reversed(batch))
                if turn % 2:
                    # Entirely pending batches must survive collection.
                    await compact(clock)
                    assert await snapshot(writer, set(keys)) == (epochs[-1], state)
                    assert await cycle.verdict(url, f"{turn - 1:02}/0") is None
                    assert db.execute("SELECT count(*) FROM pending_tickets").fetchone() == (8,)
                closed = await anext(stream)
                assert len(closed) == 8
                epoch = closed[0][1]
                epochs.append(epoch)
                await publish(clock, closed)
                verdicts = dict(db.execute("SELECT ticket,accepted FROM decisions").fetchall())
                for p in batch:
                    win = all(versions.get(k, 0) <= p.seen for k in p.reads | p.writes.keys())
                    assert verdicts[p.ticket] == win
                    if win:
                        state.update(p.writes)
                        versions.update(dict.fromkeys(p.writes, epoch))
                assert await snapshot(writer, set(keys)) == (epoch, state)
            await compact(clock)
            assert db.execute("SELECT count(*) FROM frozen").fetchone() == (len(state),)
            assert not db.execute("SELECT * FROM submitted").fetchall()
            assert not db.execute("SELECT * FROM retire_images").fetchall()

    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(run(db, make_conninfo(mz, dbname=db.info.dbname)))


def test_concurrent_checkpoint_preserves_old_pins(mz):
    async def run(db, url):
        x, y, z = ("cell", "x"), ("cell", "y"), ("cell", "z")
        async with (
            await connect(url) as writer,
            await connect(url) as clock,
            await connect(url) as sweep,
            feed(url) as stream,
        ):
            await submit(writer, Proposal("A", 0, {x: "old", y: "safe"}))
            await publish(clock, await anext(stream))
            pin, _ = await snapshot(writer, {x, y})
            await submit(writer, Proposal("B", pin, {x: "new"}))
            await publish(clock, await anext(stream))
            later, _ = await snapshot(writer, set())
            await submit(writer, Proposal("C", later, {x: "old"}))
            batch = await anext(stream)
            # The image can include C or leave it in the tail. Both
            # serializations must preserve its original version.
            await asyncio.gather(cycle.checkpoint(sweep), publish(clock, batch))
            await cycle.checkpoint(sweep)
            async with asyncio.timeout(5):
                assert await cycle.verdict(url, "C") is None
            await submit(writer, Proposal("D", pin, {z: "stale"}, frozenset({x})), Proposal("E", pin, {y: "safe edit"}))
            await publish(clock, await anext(stream))
            assert dict(db.execute("SELECT ticket,accepted FROM decisions").fetchall()) == {"D": False, "E": True}
            await compact(sweep)
            assert (await snapshot(writer, {x, y, z}))[1] == {x: "old", y: "safe edit"}

    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(run(db, make_conninfo(mz, dbname=db.info.dbname)))


def test_pending_delivery_and_duplicate_settlement(mz):
    async def run():
        async with lab(mz, capacity=1) as t:
            t.policy("tea")
            t.order("a", "tea", "notice")
            await t.start_hold("a")
            request = await t.reserve("a")
            await t.win(request)
            await compact(t.clock)
            assert dict(t.rows("SELECT lane,used FROM budget_usage")) == {"business": 1, "provider": 4}
            assert t.rows("SELECT operation,authorized FROM delivery") == [(request.ticket, True)]
            reply = await t.deliver(request)
            first, late = cycle.settle(reply), cycle.settle(reply)
            assert first and late
            await t.win(first)
            await t.win(await t.evaluate("a"))
            await compact(t.clock)
            await submit(t.writer, late)
            assert not await t.close(late)
            assert await cycle.deliver(t.writer, t.socket, t.app, reply.operation) is None
            assert t.rows("SELECT value FROM workflow_outputs") == [("held-tea/sent-notice",)]
            assert dict(t.rows("SELECT lane,used FROM budget_usage")) == {"business": 1, "provider": 3}
            assert not t.rows("SELECT * FROM delivery")
            t.policy("tea", 2, False)
            await t.win(await t.evaluate("a"))
            clear = await t.reserve("a")
            await t.win(clear)
            await compact(t.clock)
            released = await t.deliver(clear)
            assert t.calls[-1].receipt == "held-tea"
            await t.win(cycle.settle(released))
            await compact(t.clock)
            # The superseded hold still contributes to the open window.
            assert dict(t.rows("SELECT lane,used FROM budget_usage")) == {"business": 1, "provider": 3, "cleanup": 1}
            assert [op.target for op in t.calls] == ["tea", "notice", None]

    asyncio.run(run())


def test_pause_and_detached_repair_survive_collection(mz):
    async def run(db, url):
        cycle.install(db, forest.app)
        async with (
            await connect(url) as writer,
            await connect(url) as clock,
            feed(url) as stream,
            connection(forest.app) as worker,
        ):

            async def tick():
                p = await cycle.evaluate(writer, worker, forest.app, "decide:i")
                assert p
                await submit(writer, p)
                await publish(clock, await anext(stream))
                await compact(clock)
                assert not db.execute("SELECT child FROM children EXCEPT SELECT eid FROM nodes").fetchall()

            insert(
                db,
                "events",
                [("app.cells", str(i), 1, forest.Cell(value=2).model_dump_json(), None) for i in range(64)],
            )
            event(db, "i", 1, forest.Driver(size=64, revision=1), source="app.driver")
            forest.ran.clear()
            await tick()
            original = set(db.execute("SELECT eid FROM members").fetchall())
            assert forest.ran == list(range(64))
            event(db, "0", 2, forest.Cell(value=0), source="app.cells")
            await tick()
            assert not db.execute("SELECT * FROM workflow_outputs").fetchall()
            assert original <= set(db.execute("SELECT eid FROM nodes").fetchall())
            assert original <= set(db.execute("SELECT eid FROM reachability WHERE NOT active").fetchall())
            assert not db.execute("SELECT eid FROM members EXCEPT SELECT eid FROM retained").fetchall()
            assert db.execute("SELECT kind FROM ready").fetchall() == [("observe",)]
            event(db, "33", 2, forest.Cell(value=4), source="app.cells")
            event(db, "0", 3, forest.Cell(value=2), source="app.cells")
            forest.ran.clear()
            await tick()
            assert forest.ran == [33]
            # A newly computed leaf must survive before its parent points
            # to it. An equal boundary still changes the proof path.
            event(db, "35", 2, forest.Cell(value=4), source="app.cells")
            await tick()
            assert db.execute("SELECT action FROM work").fetchall() == [("repair",)]
            await tick()
            assert forest.ran == [33, 35]
            assert db.execute("SELECT count(*) FROM nodes").fetchone() == (len(original),)
            assert db.execute("SELECT value FROM workflow_outputs").fetchone() == (forest.cold([2] * 64)[0],)
            assert not db.execute("SELECT * FROM hints").fetchall()

    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(run(db, make_conninfo(mz, dbname=db.info.dbname)))


def test_online_compaction_does_not_repeat_delivery(mz):
    async def run(db, url):
        calls = []
        app = application(calls)
        cycle.install(db, app)
        arrived, release = asyncio.Event(), asyncio.Event()
        hold = app.actions["hold"]
        original = hold.body
        deliveries = []

        async def pause(op):
            deliveries.append(op.id)
            arrived.set()
            await release.wait()
            return await original(op)

        hold.body = pause
        async with cycle.running(url, app, workers=2), await connect(url) as sweep:
            event(db, "tea", 1, Policy(enabled=True), source="demo.policy")
            event(db, "a", 1, Order(item="tea", notice="one"))
            await asyncio.wait_for(arrived.wait(), 15)
            await compact(sweep)
            release.set()
            await until(lambda: db.execute("SELECT value FROM workflow_outputs").fetchone() == ("held-tea/sent-one",))
            await compact(sweep)
            event(db, "tea", 2, Policy(enabled=False), source="demo.policy")
            await until(
                lambda: (
                    db.execute("SELECT count(*) FROM operations WHERE target IS NULL AND status='result'").fetchone()
                    == (1,)
                )
            )
            assert [op.target for op in calls] == ["tea", "one", None]
            assert deliveries == [calls[0].id, calls[2].id]
            assert db.execute("SELECT value FROM workflow_outputs").fetchall() == [("disabled",)]

    with scratch(mz, *cycle.SCHEMA) as db:
        asyncio.run(run(db, make_conninfo(mz, dbname=db.info.dbname)))
