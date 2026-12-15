"""Race decisions, reviewer answers and timeouts through the installed resolver."""

import asyncio
import json
from dataclasses import replace

from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from examples.workflows.trading.app import Limit, Trade, app as trading
from mz_workflows import App, Ctx, EffectFailed
from mz_workflows.runtime import approvals
from mz_workflows.runtime.install import SQL
from mz_workflows.runtime.prefix import Proposal, connect, feed
from scripts.cycle_demo import event
from tests.engine.test_booking import close_at, compact
from tests.engine.test_effects import connection
from tests.engine.test_local_actions import Lab
from tests.reference import cycle
from tests.reference.db import scratch


def test_deadline(mz):
    async def run(db):
        async with await connect(make_conninfo(mz, dbname=db.info.dbname)) as writer:

            def decision(key):
                body = dict(
                    workflow="book",
                    owner="book:" + key,
                    key=key,
                    encoded='"yes"',
                    rejected='"no"',
                    expired='"late"',
                    within_ms=10,
                    request="{}",
                )
                return Proposal(key, 0, {("final", "book:" + key): json.dumps(body)})

            await close_at(writer, 10, *(decision(k) for k in ("a", "b", "c")))
            assert not db.execute("SELECT * FROM final_outputs").fetchall()
            yes = approvals._answer("a", None, True, "one")
            no = approvals._answer("a", None, False, "two")
            await close_at(writer, 19, replace(no, ticket="f"), replace(yes, ticket="e"))
            await close_at(
                writer, 20, approvals._answer("b", None, True, "late"), approvals._answer("a", None, False, None)
            )
            await close_at(writer, 21, approvals._answer("c", None, False, "late"))
            assert db.execute("SELECT row_key, value, epoch FROM final_outputs ORDER BY row_key").fetchall() == [
                ("a", "yes", 19),
                ("b", "late", 20),
                ("c", "late", 21),
            ]
            assert db.execute("SELECT reviewer FROM approvals WHERE row_key='a'").fetchone() == ("one",)

    with scratch(mz, str(SQL / "prefix.sql")) as db:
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
            assert not t.rows("SELECT * FROM approvals")
            await mark(3, 1)
            hold = await trade("h", 50, True)
            await t.send(hold)
            assert t.balances() == {"X/buy": 10, "X/sell": 140}
            assert await approvals.expire(writer, hold.ticket) is None
            await mark(4, 2)
            assert t.balances() == {"X/buy": -30, "X/sell": 180}
            await t.send(await trade("reduce", -20))
            assert t.balances() == {"X/buy": 10, "X/sell": 140}
            await compact(writer)
            event(db, "h", 2, None, source="app.next_requests")
            await t.advance()
            # An approval changes the exposure. A previously fitting
            # increase must retry against the converted position.
            quote = await trade("increase", 5)
            vote = await approvals.respond(writer, hold.ticket, approved=True, reviewer="desk")
            assert vote
            await t.advance()
            assert await t.send(quote) == {quote.ticket: "retry"}
            await t.drain()
            assert outcomes()["increase"] == "insufficient" and outcomes()["h"] == "booked"
            assert t.balances() == {"X/buy": -40, "X/sell": 240}
            assert await approvals.respond(writer, hold.ticket, approved=False, reviewer="other") is None

            first = await trade("first", -50, True)
            second = await trade("second", -50, True)
            await t.send(first, second)
            denial = await trade("more", -60)
            assert t.balances()["X/sell"] == 40
            answers = []
            for p in (first, second):
                [(legs,)] = t.rows("SELECT changes FROM pending_approvals WHERE approval_id=%s", p.ticket)
                answers.append(approvals._answer(p.ticket, legs, False, "desk"))
            # Independent answers signal the same lanes, even in one timestamp.
            assert sorted((await t.send(*answers)).values()) == ["accept", "accept"]
            assert await t.send(denial) == {denial.ticket: "retry"}
            await t.drain()
            assert outcomes()["more"] == "booked"
            assert outcomes()["first"] == outcomes()["second"] == "rejected"
            saved = outcomes()
            await compact(writer)
            assert await t.send(replace(answers[0], ticket="again")) == {"again": "retry"}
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
