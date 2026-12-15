"""Exercise local actions over real worker frames and explicitly closed native inputs."""

import asyncio
from contextlib import asynccontextmanager

from psycopg.conninfo import make_conninfo

from mz_workflows.runtime.prefix import connect, feed, publish, submit
from scripts.cycle_demo import event, until
from tests.engine.test_booking import compact
from tests.engine.test_effects import connection
from tests.reference import cycle
from tests.reference.db import scratch
from tests.reference.local_actions import schema
from tests.reference.stock_app import Cart, Order, app, calls


class Lab:
    def __init__(self, db, app, writer, stream, socket, calls):
        self.db, self.app, self.writer, self.stream, self.socket = db, app, writer, stream, socket
        self.calls = calls
        self.revision = 0

    def rows(self, query, *args):
        return self.db.execute(query, args).fetchall()

    def balances(self):
        return dict(self.rows("SELECT partition_key, available FROM capacity_usage"))

    def outputs(self):
        return dict(self.rows("SELECT owner, value FROM workflow_outputs"))

    async def advance(self):
        batch = await anext(self.stream)
        await publish(self.writer, batch)
        return batch

    async def supply(self, **amounts):
        self.revision += 1
        with self.db.transaction():
            for sku, units in amounts.items():
                self.db.execute("INSERT INTO stock_reports VALUES (%s,'main',%s,%s)", (sku, self.revision, units))
        await self.advance()

    async def drive(self, key, items=None, *, paid=False, source="orders", identity=None):
        self.revision += 1
        value = None
        if items:
            value = Cart(id=identity or key, items=items)
            if source == "orders":
                value = Order(cart=value, paid=paid)
        event(self.db, key, self.revision, value, source="app." + source)
        await self.advance()

    async def send(self, *proposals):
        await submit(self.writer, *reversed(proposals))
        batch = await self.advance()
        assert {ticket for ticket, _ in batch} == {p.ticket for p in proposals}
        return dict(self.rows("SELECT ticket,verdict FROM validations WHERE epoch=%s", batch[0][1]))

    async def request(self, key):
        owner = "fulfill:" + key
        [(resource,)] = self.rows("SELECT resource FROM ready WHERE owner=%s", owner)
        proposal = await cycle.reserve(self.writer, owner, resource)
        assert proposal
        return proposal

    async def drain(self, *, stop_before_actions=False, skip_samples=False):
        for _ in range(60):
            hints = self.rows("SELECT kind,owner,resource,ticket FROM dispatch ORDER BY owner,resource")
            proposals = []
            for kind, owner, resource, ticket in hints:
                if kind == "evaluate":
                    p = await cycle.evaluate(self.writer, self.socket, self.app, owner)
                elif stop_before_actions:
                    continue
                elif kind == "sample":
                    if skip_samples:
                        continue
                    p = await cycle.sample(self.writer, self.socket, self.app, resource)
                elif kind == "reserve":
                    p = await cycle.reserve(self.writer, owner, resource)
                else:
                    assert kind == "deliver"
                    answer = await cycle.deliver(self.writer, self.socket, self.app, ticket)
                    assert answer
                    p = cycle.settle(answer)
                assert p
                proposals.append(p)
            if not proposals:
                return
            await self.send(*proposals)
        raise AssertionError(f"did not quiesce: {hints}")


@asynccontextmanager
async def lab(mz, tmp_path, *, priority=False):
    with scratch(mz, *schema(tmp_path, priority=priority)) as db:
        calls.clear()
        cycle.install(db, app)
        if priority:
            db.execute("INSERT INTO stock_reports VALUES ('X','main',0,0),('Y','main',0,2)")
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(180),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(app) as socket,
        ):
            t = Lab(db, app, writer, stream, socket, calls)
            if priority:
                await t.advance()
            yield t


def test_lifecycle(mz, tmp_path):
    async def run():
        async with lab(mz, tmp_path) as t:
            await t.supply(X=5, Y=4)
            await t.drive("a", {"X": 4, "Y": 2})
            await t.drain()
            assert t.outputs() == {"fulfill:a": "held"}
            assert t.balances() == {"X": 1, "Y": 2}
            await t.drive("a", {"X": 7})
            await t.drain()
            assert t.outputs() == {"fulfill:a": "backordered"}
            assert t.balances() == {"X": 1, "Y": 2}
            await t.drive("b", {"X": 3}, paid=True)
            await t.drain()
            assert t.outputs()["fulfill:b"] == "rejected"
            await compact(t.writer)
            await t.supply(X=7)
            await t.drain()
            assert t.outputs() == {"fulfill:a": "held", "fulfill:b": "rejected"}
            assert t.balances() == {"X": 0, "Y": 4}
            [(acquired,)] = t.rows("SELECT operation FROM confirmed WHERE owner='fulfill:a'")
            await t.supply(X=2)
            await t.drive("a", {"X": 7}, paid=True)
            await t.drain()
            assert t.outputs()["fulfill:a"] == "committed"
            assert t.balances()["X"] == -5
            assert t.rows("SELECT kind,receipt_operation FROM confirmed WHERE owner='fulfill:a'") == [
                ("promote", acquired)
            ]
            await t.drive("a")
            await t.supply(X=15)
            await t.drain()
            assert t.outputs() == {"fulfill:b": "rejected"}
            assert t.balances()["X"] == 8
            await t.drive("c", {"X": 8})
            await t.drain()
            assert t.balances()["X"] == 0
            await t.drive("c")
            await t.drain(stop_before_actions=True)
            one, two = await t.request("c"), await t.request("c")
            assert sorted((await t.send(one, two)).values()) == ["accept", "retry"]
            await compact(t.writer)
            assert t.balances() == {"X": 8, "Y": 4}
            assert not t.rows("SELECT * FROM dispatch")
            assert not t.calls

    asyncio.run(run())


def test_live_limits_and_authority(mz, tmp_path):
    async def run():
        async with lab(mz, tmp_path) as t:
            await t.supply(X=10)
            await t.drive("a", {"X": 8}, paid=True)
            await t.drain(stop_before_actions=True)
            first = await t.request("a")
            # A single native write changes the indexed aggregate and
            # proposes an action. Source revisions win the tie.
            async with t.writer.transaction():
                await t.writer.cursor().executemany(
                    "INSERT INTO accesses VALUES (%s,%s,%s,%s,%s,%s,%s)", list(first.rows())
                )
                await t.writer.execute("INSERT INTO stock_reports VALUES ('X','main',10,3)")
            batch = await t.advance()
            assert len(batch) == 2 and len({stamp for _, stamp in batch}) == 1
            assert t.rows("SELECT verdict FROM validations WHERE ticket=%s", first.ticket) == [("retry",)]
            assert t.balances() == {"X": 3}
            stale_denial = await t.request("a")
            t.db.execute("INSERT INTO stock_reports VALUES ('X','other',1,6)")
            await t.advance()
            await compact(t.writer)
            assert await t.send(stale_denial) == {stale_denial.ticket: "retry"}
            await t.drain()
            assert t.outputs() == {"fulfill:a": "committed"}
            assert t.balances() == {"X": 1}

            # A missing or ambiguous limit cannot authorize either a
            # success or a final rejection. A release needs no supply.
            await t.supply(Y=2)
            await t.drive("b", {"Y": 2})
            await t.drain()
            t.db.execute("INSERT INTO stock_reports VALUES ('Y','main',11,NULL)")
            await t.advance()
            await t.drive("b")
            await t.drive("c", {"Y": 2}, paid=True)
            await t.drain()
            assert t.balances()["Y"] is None
            assert t.rows("SELECT used FROM capacity_usage WHERE partition_key='Y'") == [(0,)]
            assert "fulfill:c" not in t.outputs()
            t.db.execute("INSERT INTO stock_reports VALUES ('Y','main',12,2),('Y','main',12,2)")
            assert not t.rows("SELECT * FROM inventory WHERE sku='Y'")
            t.db.execute("INSERT INTO stock_reports VALUES ('Y','main',13,2)")
            await t.advance()
            pending = await t.request("c")
            # The proposal is still at the last worker proof. A driver
            # withdrawal must fence it even before a worker has rerun.
            await t.drive("c")
            assert await t.send(pending) == {pending.ticket: "retry"}
            await t.drain()
            assert t.balances()["Y"] == 2
            assert t.outputs() == {"fulfill:a": "committed"}

            # The absence of a separate input was part of the worker's proof.
            await t.drive("d", {"Y": 2}, paid=True)
            await t.drain(stop_before_actions=True)
            proposed = await t.request("d")
            await t.drive("d", {"Y": 2}, source="blocks")
            assert await t.send(proposed) == {proposed.ticket: "retry"}
            await t.drain()
            assert t.outputs()["fulfill:d"] == "blocked"
            assert t.balances()["Y"] == 2

    asyncio.run(run())


def test_composition(mz, tmp_path):
    async def run():
        async with lab(mz, tmp_path) as t:
            await t.supply(X=2, Y=0, Z=4)
            await t.drive("p", {"Y": 1}, source="parallel")
            await t.drain()
            assert t.outputs()["pack:p"] == "short"
            assert t.calls == ["p"]
            await t.supply(Y=1)
            await t.drain()
            assert t.outputs()["pack:p"] == "p/p" and t.calls == ["p"]
            await t.drive("l", {"X": 1, "Y": 1}, source="lots")
            await t.drain()
            assert t.outputs()["pick:l"] == 1
            await t.drive("p", source="parallel")
            await t.drain()
            assert t.outputs() == {"pick:l": 2}
            assert t.balances() == {"X": 1, "Y": 0, "Z": 4}
            assert t.rows("SELECT count(*) FROM operations WHERE subkey='l/X'") == [(1,)]
            await t.drive("l", source="lots")
            await t.drain()
            assert t.balances() == {"X": 2, "Y": 1, "Z": 4}

            await t.drive("deny", {"Z": 5}, source="shipments")
            await t.drain()
            assert t.outputs()["ship:deny"]["failed_action"] == "stock"
            assert t.calls == ["p"]
            await t.drive("bad1", {"Z": 4}, source="shipments")
            await t.drain()
            assert t.outputs()["ship:bad1"]["status"] == "compensated"
            assert t.calls == ["p", "bad1"]
            assert t.balances()["Z"] == 4
            await compact(t.writer)
            # Reusing another command's acquisition confers no right
            # to compensate it, even if this command fails downstream.
            await t.drive("owner", {"Z": 4}, paid=True, identity="bad2")
            await t.drain()
            await t.drive("bad2", {"Z": 4}, source="shipments")
            await t.drain()
            assert t.calls == ["p", "bad1", "bad2"]
            assert t.outputs()["ship:bad2"]["status"] == "compensated"
            assert t.balances()["Z"] == 0
            assert t.rows("SELECT count(*) FROM operations WHERE action='stock$compensate'") == [(1,)]
            assert not t.rows("SELECT * FROM dispatch")

    asyncio.run(run())


def test_competition_and_starvation(mz, tmp_path):
    async def run():
        async with lab(mz, tmp_path) as t:
            await t.supply(X=0)
            for key in ("a", "b", "c"):
                await t.drive(key, {"X": 1})
            await t.drain()
            assert set(t.outputs().values()) == {"backordered"}
            await t.supply(X=1)
            contenders = [await t.request(k) for k in "abc"]
            verdicts = await t.send(*contenders)
            assert sorted(verdicts.values()) == ["accept", "deny", "deny"]
            assert verdicts[min(verdicts)] == "accept"
            await t.drain()
            held = next(k for k, v in t.outputs().items() if v == "held")
            others = sorted(k for k, v in t.outputs().items() if v == "backordered")
            assert len(others) == 2 and t.balances()["X"] == 0
            assert t.rows("SELECT count(*) FROM current_refusals") == [(2,)]
            await t.drive(held.split(":")[1])
            await t.drain()
            assert sorted(t.outputs().values()) == ["backordered", "held"]
            assert t.balances()["X"] == 0
            # Repeatable starvation witness. The oldest ready request
            # participates in every round, but each new writer goes first.
            occupant = next(k for k, v in t.outputs().items() if v == "held")
            waiter = next(k for k, v in t.outputs().items() if v == "backordered")
            for i in range(3):
                newcomer = f"other{i}"
                await t.drive(newcomer, {"X": 1})
                await t.drain()
                await t.drive(occupant.split(":")[1])
                await t.drain(stop_before_actions=True)
                release = await t.request(occupant.split(":")[1])
                await t.send(release)
                older = await t.request(waiter.split(":")[1])
                newer = await t.request(newcomer)
                assert (await t.send(newer))[newer.ticket] == "accept"
                assert (await t.send(older))[older.ticket] == "deny"
                await t.drain()
                occupant = "fulfill:" + newcomer
                assert t.outputs() == {waiter: "backordered", occupant: "held"}
                assert t.balances()["X"] == 0
            await t.drive(occupant.split(":")[1])
            await t.drain()
            assert t.outputs() == {waiter: "held"}

    asyncio.run(run())


def test_oldest_feasible_priority(mz, tmp_path):
    async def run():
        async with lab(mz, tmp_path, priority=True) as t:
            assert t.balances() == {"X": 0, "Y": 2}
            await t.drive("large", {"X": 3})
            await t.drive("old", {"X": 1})
            await t.drive("new", {"X": 1})
            await t.drain()
            await t.drive("independent", {"Y": 2})
            await t.drain(stop_before_actions=True)
            await t.supply(X=1)
            assert set(t.rows("SELECT owner FROM ready")) == {("fulfill:old",), ("fulfill:independent",)}
            await t.drain()
            assert t.outputs() == {
                "fulfill:old": "held",
                "fulfill:new": "backordered",
                "fulfill:large": "backordered",
                "fulfill:independent": "held",
            }
            await t.drive("old")
            await t.drain()
            assert t.outputs()["fulfill:new"] == "held"
            assert t.outputs()["fulfill:large"] == "backordered"
            await t.supply(X=4)
            await t.drain()
            assert set(t.outputs().values()) == {"held"}
            assert t.balances() == {"X": 0, "Y": 0}

    asyncio.run(run())


def test_live_dispatch(mz, tmp_path):
    """The continuous dispatch and ordering loops drive the full lifecycle."""

    async def run(db):
        cycle.install(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        cart = Cart(id="live", items={"X": 2})
        db.execute("INSERT INTO stock_reports VALUES ('X','main',1,1)")
        event(db, "live", 1, Order(cart=cart), source="app.orders")

        def output():
            return db.execute("SELECT value FROM workflow_outputs WHERE owner='fulfill:live'").fetchone()

        async with cycle.running(url, app, workers=2):
            await until(lambda: output() == ("backordered",))
            db.execute("INSERT INTO stock_reports VALUES ('X','main',2,2)")
            await until(lambda: output() == ("held",))
            event(db, "live", 2, Order(cart=cart, paid=True), source="app.orders")
            await until(lambda: output() == ("committed",))
            assert db.execute("SELECT used FROM capacity_usage WHERE partition_key='X'").fetchone() == (2,)
            assert db.execute("SELECT kind,status FROM operations ORDER BY epoch").fetchall() == [
                ("maintain", "refusal"),
                ("maintain", "result"),
                ("promote", "result"),
            ]

    with scratch(mz, *schema(tmp_path)) as db:
        asyncio.run(run(db))
