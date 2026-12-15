"""Freeze the first eligible view row and account for its effects through compaction."""

import asyncio
from dataclasses import replace

from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from examples.workflows.trading.app import Limit, Resolution, Trade, app as trading
from mz_workflows import App, Ctx, EffectFailed, Until
from mz_workflows.runtime.prefix import Proposal, connect, feed, submit
from scripts.cycle_demo import event
from tests.engine.test_booking import compact
from tests.engine.test_effects import connection
from tests.engine.test_local_actions import Lab
from tests.reference import cycle
from tests.reference.db import scratch


def test_first_eligible_row(mz):
    """No allocation, timer, or worker callback is required to resolve a delivery."""

    class Package(BaseModel):
        tracking: str

    class Status(BaseModel):
        outcome: str

    app = App("shipping")
    orders = app.view("app.orders", "id", Package)
    statuses = app.view("app.statuses", "admission", Status)

    @app.workflow(over=orders, reads=[statuses], final=True)
    async def ship(ctx: Ctx, order: Package) -> str | None:
        return ctx.finalize("done", pending=Until(statuses, accept="delivered", release={"lost": None}))

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(90),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(app) as socket,
        ):
            t = Lab(db, app, writer, stream, socket, [])
            with db.transaction():
                for key in ("a", "b"):
                    event(db, key, 1, Package(tracking=key), source="app.orders")
            await t.advance()
            await t.drain()
            ids = dict(t.rows("SELECT row_key, admission_id FROM pending_decisions"))

            def status(key, rev, label):
                row = Status(outcome=label) if label else None
                event(db, ids[key], rev, row, source=statuses.name)

            # A null key blocks the entire source, including a valid
            # label on b. Only the rows visible once ready can compete.
            with db.transaction():
                event(db, None, 1, Status(outcome="blocked"), source=statuses.name)
                status("b", 1, "delivered")
            await t.advance()
            assert not t.rows("SELECT * FROM final_outputs")
            with db.transaction():
                event(db, None, 2, None, source=statuses.name)
                status("b", 2, None)
                status("a", 1, "in transit")
            await t.advance()
            assert not t.rows("SELECT * FROM final_outputs")
            # Let the source replace and withdraw the winner before the
            # relay consumes it. A losing candidate shares a timestamp
            # with b's first result and must not abort that publication.
            status("a", 2, "delivered")
            with db.transaction():
                status("a", 3, "lost")
                status("b", 3, "lost")
            status("a", 4, None)
            await submit(writer, Proposal("barrier", 0, {("test", "end"): "null"}))
            while "barrier" not in dict(await t.advance()):
                pass
            await compact(writer)
            assert t.rows("SELECT row_key, value FROM final_outputs ORDER BY row_key") == [("a", "done"), ("b", None)]
            assert t.rows("SELECT count(*) FROM heads WHERE scope='final'") == [(2,)]

    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        asyncio.run(run(db))


def test_review_conflicts(mz):
    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(160),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(trading) as socket,
        ):
            t = Lab(db, trading, writer, stream, socket, [])

            price = 1

            async def mark(revision, mark_price):
                nonlocal price
                price = mark_price
                with db.transaction():
                    for k in ("X/buy", "X/sell"):
                        event(db, k, revision, Limit(price=price, ceiling=100), source="app.limits")
                await t.advance()

            async def trade(k, quantity, review=False):
                event(
                    db,
                    k,
                    1,
                    Trade(
                        symbol="X",
                        quantity=quantity,
                        price=price,
                        ceiling=100,
                        threshold=0 if review else 1000,
                        review_ms=600000 if review else None,
                    ),
                    source="app.next_requests",
                )
                await t.advance()
                p = await cycle.evaluate(writer, socket, trading, "book:" + k)
                assert p
                return p

            def outcomes():
                return dict(t.rows("SELECT row_key, value->>'status' FROM final_outputs"))

            # An absent mark suspends without guessing a business outcome.
            await t.send(await trade("a", 40))
            assert not outcomes() and not t.rows("SELECT * FROM dispatch")
            await mark(1, 1)
            await t.drain()
            assert outcomes() == {"a": "booked"}
            old = await trade("b", 50, True)
            await mark(2, 2)
            assert await t.send(old) == {old.ticket: "retry"}
            await t.drain()
            assert outcomes()["b"] == "insufficient"
            assert not t.rows("SELECT * FROM pending_decisions")
            await mark(3, 1)
            hold = await trade("h", 50, True)
            await t.send(hold)
            assert t.balances() == {"X/buy": 10, "X/sell": 140}
            assert t.rows("SELECT admission_id FROM pending_decisions") == [(hold.ticket,)]
            await mark(4, 2)
            assert t.balances() == {"X/buy": -30, "X/sell": 180}
            await t.send(await trade("reduce", -20))
            assert t.balances() == {"X/buy": 10, "X/sell": 140}
            await compact(writer)
            event(db, "h", 2, None, source="app.next_requests")
            await t.advance()
            # An approval changes the exposure. A previously fitting
            # increase sees the converted position in the same prefix.
            quote = await trade("increase", 5)

            def resolve(proposal, revision, outcome):
                row = Resolution(outcome=outcome, reviewer="desk", vote_id=str(revision))
                event(db, proposal.ticket, revision, row, source="app.trade_resolutions")

            resolve(hold, 1, "approved")
            await t.advance()
            assert await t.send(quote) == {quote.ticket: "deny"}
            await t.drain()
            assert outcomes()["increase"] == "insufficient" and outcomes()["h"] == "booked"
            assert t.balances() == {"X/buy": -40, "X/sell": 240}
            resolve(hold, 2, "rejected")
            await t.advance()
            assert outcomes()["h"] == "booked"

            first = await trade("first", -50, True)
            second = await trade("second", -50, True)
            await t.send(first, second)
            denial = await trade("more", -60)
            assert t.balances()["X/sell"] == 40
            # Independent outcomes change the same lanes in one timestamp.
            with db.transaction():
                for p in (first, second):
                    resolve(p, 1, "rejected")
            await t.advance()
            assert await t.send(denial) == {denial.ticket: "accept"}
            await t.drain()
            assert outcomes()["more"] == "booked"
            assert outcomes()["first"] == outcomes()["second"] == "rejected"
            saved = outcomes()
            await compact(writer)
            resolve(first, 2, "approved")
            await t.advance()
            assert outcomes() == saved and t.balances() == {"X/buy": 80, "X/sell": 120}

    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, trading)
        asyncio.run(run(db))


class Transfer(BaseModel):
    source: str
    destination: str
    units: int


def test_transfer(mz):
    app = App("movement")
    limits = app.view("app.stock", "key", Limit)
    requests = app.view("app.moves", "key", Transfer)
    orders = app.view("app.orders", "key", Transfer)
    stock = app.capacity(over=limits, limit="ceiling")

    def transfer(move: Transfer):
        yield stock.consume(move.source, move.units)
        yield stock.credit(move.destination, move.units)

    @app.workflow(over=requests, final=True, allocation=transfer)
    async def move(ctx: Ctx, row: Transfer) -> str:
        return ctx.finalize("sent", otherwise="short")

    @app.allocation(key=lambda row: row.source)
    def acquire(row: Transfer):
        yield stock.consume(row.source, row.units)

    @app.workflow(over=orders, commit=[acquire])
    async def purchase(ctx: Ctx, row: Transfer) -> str:
        try:
            await ctx.commit(acquire, row)
            return "sold"
        except EffectFailed:
            return "short"

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(120),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(app) as socket,
        ):
            t = Lab(db, app, writer, stream, socket, [])
            with db.transaction():
                for key, n in (("A", 4), ("B", 0)):
                    event(db, key, 1, Limit(price=1, ceiling=n), source="app.stock")
            await t.advance()

            async def prepare(k, src, dst, n):
                event(db, k, 1, Transfer(source=src, destination=dst, units=n), source="app.moves")
                await t.advance()
                p = await cycle.evaluate(writer, socket, app, "move:" + k)
                assert p
                return replace(p, ticket=k)

            over = await prepare("a", "A", "A", 5)
            first = await prepare("b", "A", "B", 4)
            reverse = await prepare("c", "B", "A", 2)
            assert await t.send(over, first, reverse) == {"a": "deny", "b": "accept", "c": "accept"}
            assert t.balances() == {"A": 2, "B": 2}
            assert dict(t.rows("SELECT row_key,value FROM final_outputs")) == {"a": "short", "b": "sent", "c": "sent"}
            for key, n in (("A", 3), ("B", 2)):
                event(db, key, 1, Transfer(source=key, destination=key, units=n), source="app.orders")
                await t.advance()
            await t.drain()
            assert t.outputs() == {"purchase:A": "short", "purchase:B": "sold"}
            await compact(writer)
            assert t.balances() == {"A": 2, "B": 0}

    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        asyncio.run(run(db))


class Rate(BaseModel):
    price: int
    ceiling: int


def test_priced_maintenance(mz):
    """The accepted receipt counts units through repricing, replacement and release."""
    app = App("priced")
    rates = app.view("app.rates", "key", Rate)
    orders = app.view("app.orders", "key", Transfer)
    room = app.capacity(over=rates, limit="ceiling", price="price")

    @app.allocation(key=lambda row: row.destination)
    def acquire(row: Transfer):
        yield room.consume(row.source, row.units)

    @app.workflow(over=orders, maintain=[acquire], commit=[acquire])
    async def hold(ctx: Ctx, row: Transfer) -> str:
        try:
            if row.destination == "paid":
                await ctx.commit(acquire, row)
            else:
                await ctx.maintain(acquire, row)
            return "held"
        except EffectFailed:
            return "short"

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(120),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(app) as socket,
        ):
            t = Lab(db, app, writer, stream, socket, [])

            async def rate(revision, price):
                event(db, "X", revision, Rate(price=price, ceiling=10), source="app.rates")
                await t.advance()

            async def request(key, revision, units):
                row = Transfer(source="X", destination=key, units=units) if units else None
                event(db, key, revision, row, source="app.orders")
                await t.advance()
                await t.drain()

            await rate(1, 3)
            await request("cart", 1, 3)
            assert t.balances() == {"X": 1}
            await request("too-much", 1, 1)
            assert t.outputs()["hold:too-much"] == "short"
            await request("too-much", 2, None)

            # Existing units revalue without a worker or a new reservation.
            await rate(2, 4)
            assert t.balances() == {"X": -2}
            await request("cart", 2, 2)
            assert t.balances() == {"X": 2}

            # An invalid configured price blocks new usage but permits a release.
            await rate(3, 0)
            await request("cart", 3, None)
            await request("paid", 1, 2)
            assert "hold:paid" not in t.outputs() and t.balances() == {"X": None}
            await rate(4, 5)
            await t.drain()
            assert t.outputs()["hold:paid"] == "held"
            assert t.balances() == {"X": 0}
            await compact(writer)
            await rate(5, 2)
            assert t.balances() == {"X": 6}

    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        asyncio.run(run(db))
