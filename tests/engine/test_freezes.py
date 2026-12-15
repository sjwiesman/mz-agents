"""Local freeze research on real workflow proofs, resolver order and worker messages."""

import asyncio
from contextlib import asynccontextmanager
from typing import LiteralString, cast

from psycopg.conninfo import make_conninfo

from mz_workflows import Ctx
from mz_workflows.runtime import cycle, prefix
from scripts.cycle_demo import event, until
from tests.engine.test_agents import Input
from tests.engine.test_effects import connection
from tests.engine.test_lifecycle import application
from tests.reference import freezes
from tests.reference.db import scratch


def decisions(events):
    app = application(events)
    orders = app.view("app.orders", "id", Input)
    prices = app.view("app.prices", "id", Input)

    @app.workflow(over=prices)
    async def price(ctx: Ctx, item: Input) -> str:
        return item.mode

    @app.compute(reads=[price])
    async def lookup(ctx: Ctx, key: str) -> str | None:
        return ctx.rows(price).get(key)

    @app.workflow(over=orders, calls=[lookup], reads=[price])
    async def checkout(ctx: Ctx, order: Input) -> str | None:
        if order.id == "both":
            live = await ctx.compute(lookup, order.mode)
            return f"{live}/{await ctx.step(lookup, order.mode)}"
        if order.id == "guard" and ctx.rows(price)[order.mode] != "first":
            return "withdrawn"
        return await ctx.step(lookup, order.mode)

    return app


class Lab:
    def __init__(self, db, writer, stream, socket, app, events):
        self.db, self.writer, self.stream, self.socket = db, writer, stream, socket
        self.app, self.events = app, events
        self.rev = 0

    def rows(self, query: LiteralString, *args):
        return self.db.execute(query, args).fetchall()

    def change(self, source, key, mode, *, expires=None):
        self.rev += 1
        value = Input(id=key, mode=mode) if mode is not None else None
        event(self.db, key, self.rev, value, source="app." + source, expires=expires)

    async def stage(self, *ps):
        await prefix.submit(self.writer, *ps)
        batch = await anext(self.stream)
        assert {k for k, _ in batch} == {p.ticket for p in ps}
        return batch

    async def win(self, *ps):
        await freezes.stamp(self.writer, await self.stage(*ps))
        for p in ps:
            assert self.accepted(p)

    def accepted(self, p):
        [(ok,)] = self.rows("SELECT accepted FROM decisions WHERE ticket=%s", p.ticket)
        return ok

    async def evaluate(self, owner):
        p = await cycle.evaluate(self.writer, self.socket, self.app, owner)
        assert p, (owner, self.rows("SELECT owner,action FROM work"), self.rows("SELECT * FROM step_values"))
        return p

    def resource(self, owner):
        [(resource,)] = self.rows("SELECT resource FROM ready WHERE owner=%s", owner)
        return resource

    async def reserve(self, owner):
        p = await cycle.reserve(self.writer, owner, self.resource(owner))
        assert p, (owner, self.rows("SELECT owner,action FROM work"), self.rows("SELECT * FROM step_values"))
        return p

    async def freeze(self, owner, **kwargs):
        return await freezes.propose(self.writer, owner, self.resource(owner), **kwargs)

    async def holds(self, *keys):
        for k in keys:
            self.change("driver", k, "hold " + k)
        owners = ["manage:" + k for k in keys]
        await self.win(*[await self.evaluate(o) for o in owners])
        ps = [await self.reserve(o) for o in owners]
        await self.win(*ps)
        replies = []
        for p in ps:
            result = await cycle.deliver(self.writer, self.socket, self.app, p.ticket)
            assert result
            replies.append(cycle.settle(result))
        await self.win(*replies)
        for k in keys:
            self.change("driver", k, "buy " + k)
        await self.win(*[await self.evaluate(o) for o in owners])

    async def orders(self, *keys):
        self.change("prices", "item", "first")
        await self.win(await self.evaluate("price:item"))
        for k in keys:
            self.change("orders", k, "item")
        await self.win(*[await self.evaluate("checkout:" + k) for k in keys])

    async def compact(self):
        assert await cycle.checkpoint(self.writer)
        while await prefix.maintain(self.writer):
            pass


@asynccontextmanager
async def experiment(mz):
    events = []
    app = decisions(events)
    with scratch(mz) as db:
        freezes.deploy(db, app)
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(90),
            await prefix.connect(url) as writer,
            prefix.feed(url) as stream,
            connection(app) as socket,
        ):
            yield Lab(db, writer, stream, socket, app, events)


def test_shared_copy_and_atomic_equivalence(mz):
    async def run():
        async with experiment(mz) as t:
            for query in (
                "SELECT ticket,authorized FROM freeze_checks WHERE ticket IN ('a','b')",
                "SELECT scope,k FROM freeze_reads WHERE proof='a'",
                "SELECT * FROM local_copies WHERE operation='a'",
            ):
                assert "Index Lookup" in t.rows(cast(LiteralString, "EXPLAIN PLAN FOR " + query))[0][0]
            await t.orders("stock", "copy", "atomic")
            await t.holds("stock", "copy", "atomic")
            receipts = dict(t.rows("SELECT owner,operation FROM confirmed"))
            charges = t.rows("SELECT count(*) FROM charges")
            stock = [await t.reserve(o + ":stock") for o in ("checkout", "manage")]
            shared = [await t.reserve(o + ":copy") for o in ("checkout", "manage")]
            atomic = [await t.freeze(o + ":atomic") for o in ("checkout", "manage")]
            assert [len(p.writes) for p in atomic] == [3, 3]
            await t.win(*stock, *shared, *atomic)
            assert {r[0] for r in t.rows("SELECT operation FROM delivery")} == {p.ticket for p in stock + shared}
            assert t.rows("SELECT result FROM step_values") == [('"first"',)]
            assert t.rows("SELECT owner FROM confirmed WHERE kind='promote'") == [("manage:atomic",)]
            replies = []
            for p in stock:
                result = await cycle.deliver(t.writer, t.socket, t.app, p.ticket)
                assert result
                replies.append(cycle.settle(result))
            await t.win(*replies, *[await freezes.copy(t.writer, p.ticket) for p in shared])
            assert not t.rows("SELECT * FROM delivery")
            await t.compact()
            assert t.rows("SELECT result FROM step_values") == [('"first"',)] * 3
            assert (
                dict(t.rows("SELECT a.owner,r.operation FROM confirmed a JOIN effect_results r USING (resource)"))
                == receipts
            )
            assert t.rows("SELECT count(*) FROM charges") == charges
            assert len(t.events) == 3
            t.change("prices", "item", "second")
            # The superseded producer can stay invalid until after consumption.
            consumers = t.rows("SELECT owner FROM work WHERE workflow='checkout' AND fn='checkout'")
            assert len(consumers) == 3
            await t.win(*[await t.evaluate(owner) for (owner,) in consumers])
            assert t.rows("SELECT value FROM workflow_outputs WHERE workflow='checkout'") == [("first",)] * 3
            await t.win(await t.evaluate("price:item"))
            for _ in range(10):
                active = t.rows("SELECT owner FROM work")
                if not active:
                    break
                await t.win(*[await t.evaluate(owner) for (owner,) in active])
            assert not t.rows("SELECT * FROM dispatch")
            assert sorted(t.rows("SELECT value FROM workflow_outputs WHERE workflow='checkout'")) == [("first",)] * 3
            assert set(t.rows("SELECT value FROM workflow_outputs WHERE workflow='manage'")) == {
                ("receipt/" + k,) for k in ("stock", "copy", "atomic")
            }

    asyncio.run(run())


def test_authorization_windows(mz):
    async def run():
        async with experiment(mz) as t:
            await t.holds("copy", "unsafe", "guarded", "late", "stock")
            await t.orders("copy", "unsafe", "guarded", "late", "stock")
            shared = [await t.reserve(fn + ":copy") for fn in ("checkout", "manage")]
            await t.win(*shared)
            proposals = {}
            for key in ("unsafe", "guarded", "late"):
                proposals[key] = [await t.freeze(fn + ":" + key) for fn in ("checkout", "manage")]
            # No new engine proposal changes the root or resource versions.
            # The application retracts the authority while the relay is paused.
            batch = await t.stage(*proposals["unsafe"])
            t.change("prices", "item", "second")
            for key in ("unsafe", "guarded", "copy"):
                t.change("driver", key, "off")
            await freezes.stamp(t.writer, batch, recheck=False)
            assert all(t.accepted(p) for p in proposals["unsafe"])
            assert t.rows("SELECT result FROM step_values") == [('"first"',)]
            assert t.rows("SELECT owner FROM confirmed WHERE kind='promote'") == [("manage:unsafe",)]
            await freezes.stamp(t.writer, await t.stage(*proposals["guarded"]))
            assert not any(t.accepted(p) for p in proposals["guarded"])
            await t.win(*[await freezes.copy(t.writer, p.ticket) for p in shared])
            assert t.rows("SELECT count(*) FROM operations WHERE status='skipped'") == [(2,)]
            # After the relay pin there is no post-admission cancellation.
            t.change("prices", "item", "first")
            paired = [await t.reserve(fn + ":stock") for fn in ("checkout", "manage")]
            await t.win(*proposals["late"], *paired)
            t.change("prices", "item", "second")
            t.change("driver", "late", "off")
            t.change("driver", "stock", "off")
            for p in paired:
                skipped = await cycle.deliver(t.writer, t.socket, t.app, p.ticket)
                assert skipped and skipped.status == "skipped"
                await t.win(cycle.settle(skipped))
            assert t.rows("SELECT kind FROM confirmed WHERE owner='manage:stock'") == [("maintain",)]
            assert t.rows("SELECT kind FROM confirmed WHERE owner='manage:late'") == [("promote",)]
            assert t.rows("SELECT count(*) FROM step_values") == [(2,)]
            assert t.rows("SELECT count(*) FROM confirmed WHERE kind='promote'") == [(2,)]
            assert not t.rows("SELECT * FROM delivery")

    asyncio.run(run())


def test_earlier_hidden_producer_and_retry(mz):
    async def run():
        async with experiment(mz) as t:
            await t.orders("weak", "guarded")
            weak = await t.freeze("checkout:weak", guards=False)
            guarded = await t.freeze("checkout:guarded")
            assert ("proof", "price:item") in guarded.reads
            t.change("prices", "item", "second")
            earlier = await t.stage(await t.evaluate("price:item"))
            t.change("prices", "item", "first")
            later = await t.stage(weak, guarded)
            assert max(s for _, s in earlier) < min(s for _, s in later)
            assert t.rows(
                "SELECT authorized FROM freeze_checks WHERE ticket IN (%s,%s)", weak.ticket, guarded.ticket
            ) == [(True,), (True,)]
            await freezes.stamp(t.writer, earlier + later)
            assert t.accepted(weak) and not t.accepted(guarded)
            assert not t.rows("SELECT owner FROM workflow_outputs WHERE owner='price:item'")
            assert t.rows("SELECT result FROM step_values") == [('"first"',)]
            # The guarded reader waits until the producer repairs. A new pin
            # can certify it even though the old attempt was rejected.
            await t.win(await t.evaluate("price:item"))
            assert t.rows("SELECT ticket FROM dispatch WHERE owner='checkout:guarded'") == [(guarded.ticket,)]
            await t.win(await t.freeze("checkout:guarded"))
            assert t.rows("SELECT count(*) FROM step_values") == [(2,)]

    asyncio.run(run())


def test_time_and_resource_races(mz):
    async def run():
        async with experiment(mz) as t:
            await t.holds("a", "b", "timed")
            stale = await t.freeze("manage:a")
            t.change("driver", "a", "off")
            await t.win(await t.evaluate("manage:a"))
            release = await t.reserve("manage:a")
            first, second = await t.freeze("manage:b"), await t.freeze("manage:b")
            batch = await t.stage(stale, release, first, second)
            await freezes.stamp(t.writer, batch)
            assert not t.accepted(stale) and t.accepted(release)
            assert t.accepted(first) != t.accepted(second)
            assert t.rows("SELECT operation FROM delivery") == [(release.ticket,)]
            reply = await cycle.deliver(t.writer, t.socket, t.app, release.ticket)
            assert reply
            await t.win(cycle.settle(reply))
            assert t.events[-1] == ("undo", "a", "receipt/a")
            assert t.rows("SELECT owner FROM confirmed WHERE kind='promote'") == [("manage:b",)]
            t.change("driver", "timed", "1 timed")
            await t.win(await t.evaluate("manage:timed"))
            [(before,)] = t.rows("SELECT eid FROM latest WHERE owner='manage:timed'")
            await t.win(await t.freeze("manage:timed"))
            assert t.rows("SELECT eid FROM latest WHERE owner='manage:timed'") == [(before,)]
            assert t.rows("SELECT value FROM workflow_outputs WHERE owner='manage:timed'") == [("receipt/timed",)]
            assert t.rows("SELECT kind FROM confirmed WHERE owner='manage:timed'") == [("promote",)]
            # A negative workflow read is a real step result, including a
            # successful JSON null. Eligibility can expire on time alone.
            t.change("orders", "n", "missing")
            await t.win(await t.evaluate("checkout:n"))
            n = await t.freeze("checkout:n")
            assert ("proof", "price:missing") in n.reads
            await t.win(n)
            assert t.rows("SELECT result FROM step_values") == [("null",)]
            await t.orders("ttl")
            ttl = await t.freeze("checkout:ttl")
            now = int(t.rows("SELECT mz_now()::text FROM closed_prefix")[0][0])
            t.change("prices", "item", "first", expires=now + 1500)
            pending = await t.stage(ttl)
            assert t.rows("SELECT authorized FROM freeze_checks") == [(True,)]
            await until(lambda: t.rows("SELECT authorized FROM freeze_checks") == [(False,)])
            await freezes.stamp(t.writer, pending)
            assert not t.accepted(ttl)
            assert t.rows("SELECT result FROM step_values") == [("null",)]
            await t.compact()
            assert t.rows("SELECT result FROM step_values") == [("null",)]

    asyncio.run(run())


def test_seal_wakes_only_the_terminal_use(mz):
    async def run():
        async with experiment(mz) as t:
            await t.orders("both", "guard", "single")
            owners = ["checkout:" + k for k in ("both", "guard", "single")]
            requests = [await t.reserve(o) for o in owners]
            await t.win(*requests)
            for request in requests:
                answer = await cycle.deliver(t.writer, t.socket, t.app, request.ticket)
                assert answer and answer.result == '"first"'
                await t.win(cycle.settle(answer))
            t.change("prices", "item", "second")
            assert t.rows("SELECT owner FROM work WHERE workflow='checkout'") == [("checkout:single",)]
            await t.win(await t.evaluate("checkout:single"))
            await t.win(await t.evaluate("price:item"))
            for _ in range(6):
                active = t.rows("SELECT owner FROM work")
                if not active:
                    break
                await t.win(*[await t.evaluate(owner) for (owner,) in active])
            assert dict(t.rows("SELECT owner,value FROM workflow_outputs WHERE workflow='checkout'")) == {
                "checkout:single": "first",
                "checkout:both": "second/first",
                "checkout:guard": "withdrawn",
            }
            assert not t.rows("SELECT * FROM dispatch")

    asyncio.run(run())
