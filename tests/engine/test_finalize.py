"""Exercise permanent returns through the native frontier and real workers."""

import asyncio
from dataclasses import replace

from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from mz_workflows import App, Ctx, FinalPage, Until
from mz_workflows.runtime.install import install
from mz_workflows.runtime.prefix import connect, feed
from scripts.cycle_demo import event, until
from tests.engine.test_booking import compact
from tests.engine.test_effects import connection
from tests.engine.test_local_actions import Lab
from tests.reference import cycle
from tests.reference.db import scratch


class Request(BaseModel):
    id: str
    qty: int


class Page(BaseModel):
    orders: list[Request]


class Rule(BaseModel):
    limit: int


def application():
    app = App("decisions")
    requests = app.view("app.requests", "id", Request)
    pages = app.view("app.pages", "symbol", Page)
    rules = app.view("app.rules", "region", Rule)

    @app.workflow(over=requests, reads=[rules], final=True)
    async def quote(ctx: Ctx, order: Request) -> list[int]:
        rule = ctx.rows(rules).get("é:1")
        return ctx.finalize([order.qty, rule.limit] if rule else [])

    @app.workflow(over=pages, reads=[rules], final=FinalPage(items="orders", key="id", limit=2))
    async def screen(ctx: Ctx, page: Page) -> list[bool]:
        limit = ctx.rows(rules)["é:1"].limit
        return ctx.finalize([order.qty <= limit for order in page.orders])

    @app.workflow(over=requests, reads=[screen, quote])
    async def receipt(ctx: Ctx, order: Request) -> tuple[bool | None, list[int] | None]:
        return ctx.rows(screen).get(order.id), ctx.rows(quote).get(order.id)

    return app


def test_atomic_publication(mz):
    app = application()

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(120),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(app) as socket,
        ):
            t = Lab(db, app, writer, stream, socket, [])

            async def evaluate(owner):
                proposal = await cycle.evaluate(writer, socket, app, owner)
                assert proposal
                return proposal

            def outputs():
                return t.rows("SELECT workflow,row_key,value,ticket,epoch FROM final_outputs ORDER BY 1,2")

            order = Request(id="a:1", qty=2)
            event(db, order.id, 1, order, source="app.requests")
            await t.advance()
            before = await evaluate("quote:a:1")
            await t.send(await evaluate("receipt:a:1"))
            assert t.outputs() == {"receipt:a:1": [None, None]}
            # Even a missing read participates in the native frontier.
            event(db, "é:1", 1, Rule(limit=1), source="app.rules")
            await t.advance()
            assert await t.send(before) == {before.ticket: "retry"}
            assert not outputs()
            assert t.rows("SELECT ticket FROM dispatch WHERE owner='quote:a:1'") == [(before.ticket,)]
            # Withdrawal before publication cancels the decision.
            cancelled = await evaluate("quote:a:1")
            event(db, order.id, 2, None, source="app.requests")
            await t.advance()
            assert await t.send(cancelled) == {cancelled.ticket: "retry"}
            assert not outputs()
            event(db, order.id, 3, order, source="app.requests")
            await t.advance()
            await t.drain()
            assert outputs()[0][:3] == ("quote", "a:1", [2, 1])
            assert t.outputs() == {"receipt:a:1": [None, [2, 1]]}

            page = Page(orders=[order, Request(id="b", qty=3)])
            event(db, "X", 1, page, source="app.pages")
            await t.advance()
            stale = await evaluate("screen:X")
            # A readiness change invalidates the whole vector. A blocked
            # evaluation may suspend without exposing a provisional result.
            event(db, None, 1, Rule(limit=0), source="app.rules")
            await t.advance()
            assert await t.send(stale) == {stale.ticket: "retry"}
            await t.drain()
            assert len(outputs()) == 1
            event(db, "é:1", 2, Rule(limit=2), source="app.rules")
            await t.advance()
            event(db, None, 2, None, source="app.rules")
            await t.advance()
            # Two partitions can propose overlapping pages in the same timestamp.
            # The loser contributes nothing, even for its uncontested key.
            mixed = Page(orders=[order, Request(id="c", qty=2)])
            event(db, "Y", 1, mixed, source="app.pages")
            await t.advance()
            first = replace(await evaluate("screen:X"), ticket="a")
            second = replace(await evaluate("screen:X"), ticket="b")
            overlap = replace(await evaluate("screen:Y"), ticket="c")
            assert await t.send(first, second, overlap) == {"a": "accept", "b": "retry", "c": "retry"}
            await t.drain()
            saved = outputs()
            assert [r[:3] for r in saved] == [("quote", "a:1", [2, 1]), ("screen", "a:1", True), ("screen", "b", False)]
            assert saved[1][3:] == saved[2][3:]
            assert t.outputs() == {"receipt:a:1": [True, [2, 1]]}
            await compact(writer)
            assert outputs() == saved

            # Replaying at a newer pin cannot overwrite even one existing key.
            [(pin,)] = t.rows("SELECT epoch FROM closed_prefix")
            replay = replace(overlap, ticket="newer", seen=pin)
            assert await t.send(replay) == {"newer": "retry"}
            event(db, "X", 2, mixed, source="app.pages")
            await t.advance()
            assert not t.rows("SELECT owner FROM work WHERE owner='screen:X'")
            event(db, order.id, 4, None, source="app.requests")
            await t.advance()
            await t.drain()
            assert not t.outputs() and outputs() == saved

    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        asyncio.run(run(db))


def test_next_page_with_two_workers(mz):
    app = application()

    def setup(db):
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.requests (id text, qty int)")
        db.execute('CREATE TABLE app.rules (region text, "limit" int)')
        db.execute("""
            CREATE VIEW app.pages AS
            SELECT 'X'::text AS symbol,
                   jsonb_agg(jsonb_build_object('id',id,'qty',qty) ORDER BY id) AS orders
            FROM (
                SELECT * FROM app.requests r WHERE NOT EXISTS (
                    SELECT 1 FROM mw.final_outputs f WHERE f.workflow='screen' AND f.row_key=r.id
                ) ORDER BY id LIMIT 2
            ) pending HAVING count(*) > 0
        """)

    with scratch(mz) as db:
        install(db, app, setup=setup)
        db.execute("INSERT INTO app.rules VALUES ('é:1',2)")
        db.execute("INSERT INTO app.requests VALUES ('a',1),('b',2),('c',3),('d',4),('e',5)")

        async def run():
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with cycle.running(url, app, workers=2):
                await until(lambda: db.execute("SELECT count(*) FROM final_outputs").fetchone() == (10,))
                await until(
                    lambda: (
                        db.execute(
                            "SELECT count(*) FROM workflow_outputs "
                            "WHERE value->0 <> 'null'::jsonb AND value->1 <> 'null'::jsonb"
                        ).fetchone()
                        == (5,)
                    )
                )
                rows = db.execute(
                    "SELECT row_key,value,ticket FROM final_outputs WHERE workflow='screen' ORDER BY row_key"
                ).fetchall()
                assert [r[1] for r in rows] == [True, True, False, False, False]
                assert rows[0][2] == rows[1][2] and rows[2][2] == rows[3][2]
                assert len({r[2] for r in rows}) == 3

        asyncio.run(run())


def test_final_dependencies(mz):
    """Admission, resolution and an absent read all contend on the same business key."""

    class Outcome(BaseModel):
        outcome: str

    app = App("shipping")
    orders = app.view("app.orders", "id", Request)
    decisions = app.view("app.decisions", "ticket", Outcome)
    shipments = app.view("app.shipments", "id", Request)
    limits = app.view("app.limits", "id", Rule)
    room = app.capacity(over=limits, limit="limit")

    @app.workflow(over=orders, reads=[decisions], final=True)
    async def authorize(ctx: Ctx, order: Request) -> bool:
        return ctx.finalize(True, pending=Until(decisions, accept="send", release={"cancel": False}))

    @app.workflow(over=shipments, reads=[authorize], final=True)
    async def route(ctx: Ctx, order: Request) -> str:
        return ctx.finalize("ship" if ctx.rows(authorize).get(order.id) else "stop")

    @app.allocation(key=lambda order: order.id)
    def reserve(order: Request):
        yield room.consume("warehouse", order.qty)

    @app.workflow(over=shipments, reads=[authorize], commit=[reserve])
    async def allocate(ctx: Ctx, order: Request) -> str:
        if ctx.rows(authorize).get(order.id):
            return "approved"
        await ctx.commit(reserve, order)
        return "reserved"

    async def run(db):
        url = make_conninfo(mz, dbname=db.info.dbname)
        async with (
            asyncio.timeout(150),
            await connect(url) as writer,
            feed(url, guarded=True) as stream,
            connection(app) as socket,
        ):
            t = Lab(db, app, writer, stream, socket, [])
            key = "parcel:one"
            order = Request(id=key, qty=1)
            with db.transaction():
                event(db, key, 1, order, source=orders.name)
                event(db, key, 1, order, source=shipments.name)
                event(db, "warehouse", 1, Rule(limit=5), source=limits.name)
            await t.advance()

            async def propose(name):
                p = await cycle.evaluate(writer, socket, app, name + ":" + key)
                assert p
                return p

            absent = await propose("route")
            admission = await propose("authorize")
            await t.send(admission)
            assert await t.send(absent) == {absent.ticket: "retry"}
            pending = await propose("route")
            await t.send(await propose("allocate"))
            owner = "allocate:" + key
            [(resource,)] = t.rows("SELECT resource FROM ready WHERE owner=%s", owner)
            stale = await cycle.reserve(writer, owner, resource)
            assert stale and ("final", "authorize:" + key) in stale.reads
            event(db, admission.ticket, 1, Outcome(outcome="send"), source=decisions.name)
            await t.advance()
            await compact(writer)
            assert await t.send(pending, stale) == {pending.ticket: "retry", stale.ticket: "retry"}
            await t.drain()
            assert t.outputs() == {owner: "approved"}
            assert t.balances() == {"warehouse": 5}
            assert dict(t.rows("SELECT workflow,value FROM final_outputs")) == {"authorize": True, "route": "ship"}
            assert t.rows("SELECT count(*) FROM heads WHERE scope='final'") == [(2,)]

    with scratch(mz, *cycle.SCHEMA) as db:
        cycle.install(db, app)
        asyncio.run(run(db))
