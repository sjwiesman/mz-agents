"""A permanent result must never depend on an obsolete read or a partial transfer."""

import asyncio
from datetime import UTC, datetime

import pytest
from pydantic import BaseModel

from examples.sandbox import sandbox
from examples.workflows.trading import app as trading, schema
from mz_workflows import App, DecisionCtx, Review
from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, PROGRAM
from mz_workflows.ddir.server import pulse, server
from mz_workflows.sdk import worker
from tests.ddir.test_quote import Order, Rate, running, wait
from tests.sdk.test_finalize import application, contract


def test_aba_before_binding(mz, monkeypatch):
    async def run():
        app = App("bind")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate)
        calls = []

        @app.decision(over=orders, reads=[rates])
        def issue(ctx: DecisionCtx, order: Order) -> int:
            rate = ctx.rows(rates)[order.zone]
            calls.append(rate.price)
            return ctx.finalize(rate.price)

        ready = asyncio.Event()
        release = asyncio.Event()
        original = worker.evaluate

        async def delay(*args):
            value = await original(*args)
            if not ready.is_set():
                ready.set()
                await release.wait()
            return value

        monkeypatch.setattr(worker, "evaluate", delay)
        async with running(mz, app) as db:
            await ready.wait()
            for price in [9, 4]:
                db.execute("UPDATE app.rates SET price=%s WHERE zone='West'", (price,))
            release.set()
            await wait(db, "SELECT value FROM mw.final_outputs", [(4,)])
            assert calls == [4, 4]

    asyncio.run(run())


def test_overlapping_pages_are_indivisible(mz):
    def setup(db):
        db.execute("CREATE TABLE app.pages(symbol text, orders jsonb)")
        db.execute("""INSERT INTO app.pages VALUES
          ('a','[{"id":"x"},{"id":"y"}]'),
          ('b','[{"id":"y"},{"id":"z"}]'),
          ('c','[{"id":"w"},{"id":"w"}]')""")

    async def run():
        app, _ = application(contract)
        async with sandbox(app, setup, workers=2) as demo:
            async with asyncio.timeout(30):
                await demo.drain.wait()
            rows = demo.rows("SELECT row_key, value, ticket FROM final_outputs")
            assert len(rows) == 2 and len({t for _, _, t in rows}) == 1
            assert {k for k, v, _ in rows if k == v} in ({"x", "y"}, {"y", "z"})

    asyncio.run(run())


@pytest.mark.parametrize("workers", [1, 4])
def test_ordered_admission_and_fleeting_vote(workers):
    async def run():
        async with server(PROGRAM, INPUTS, workers) as db:
            rows = [
                ("clock", Update((), 100)),
                ("rows", Update(("cap", "x"), "value")),
                ("limits", Update(("cap", "x"), ("x", 10, 1))),
            ]
            await db.advance(rows)
            edits = []
            # First ticket cannot fund its own gross debit with its credit.
            # Its denial leaves enough for a hold but not for the last request.
            for t, units, credit in [(1, 11, 6), (2, 6, 0), (3, 5, 0)]:
                key = ("claim", str(t))
                edits.extend(pulse("accesses", (t, key, 1), (1, 2, ""), 2))
                edits.extend(pulse("proposals", t, (key, str(t), "{}", "yes", "no"), 2))
                edits.extend(pulse("legs", t, ("x", units, credit), 2))
            edits.extend(pulse("reviews", 2, ("vote", "no", 0, 0, "", ""), 2))
            await db.advance(edits)
            assert [r.value for r in await db.peek("balances", 2)] == [(10, 1, 0, 6)]
            assert sorted(
                (r.key, r.value[3], r.value[4]) for r in await db.peek("bindings", 2) if isinstance(r.value, tuple)
            ) == [
                (("claim", "1"), "no", 0),
                (("claim", "2"), "yes", 1),
                (("claim", "3"), "no", 0),
            ]
            # There are no worker slots. The row lives for exactly one epoch.
            await db.advance([*pulse("rows", ("vote", "2"), "ok", 3), *pulse("responses", ("vote", "2"), (1, "ok"), 3)])
            await db.advance()
            assert [r.value for r in await db.peek("balances", 4)] == [(10, 1, 6, 0)]
            assert [r.value[5] for r in await db.peek("bindings", 4, ("claim", "2")) if isinstance(r.value, tuple)] == [
                "ok"
            ]

    asyncio.run(run())


def test_desk_withdrawal_and_vote_tie(mz):
    def setup(db):
        schema.simulate(db, "scripted.sql")
        db.execute("UPDATE sim.listings SET window_ms=60000")

    async def run():
        async with sandbox(trading.app, setup) as demo, asyncio.timeout(45):
            schema.script(demo.db, "outputs.sql")
            demo.db.execute("INSERT INTO sim.orders(id,symbol,quantity) VALUES ('A','ABC',50)")
            while not (pending := demo.rows("SELECT review_id FROM app.trades WHERE status='pending'")):
                await asyncio.sleep(0.05)
            demo.db.execute("DELETE FROM sim.orders")
            demo.db.execute(
                """INSERT INTO sim.reviews VALUES
                (%s,'b','second',true,true),(%s,'a','first',false,true)""",
                pending[0] * 2,
            )
            await wait(demo.db, "SELECT value->>'status' FROM final_outputs", [("rejected",)])
            assert demo.rows("SELECT resolution->>'reviewer' FROM final_bindings") == [("first",)]
            assert demo.rows("SELECT buy_room,sell_room,order_slots FROM app.positions") == [(100, 100, 3)]

    asyncio.run(run())


def test_local_saga_returns_only_its_own_units(mz):
    from tests.reference.stock_app import app

    def setup(db):
        db.execute("CREATE TABLE app.inventory(sku text,supply int)")
        db.execute("INSERT INTO app.inventory VALUES ('a',10)")
        db.execute("CREATE TABLE app.orders(id text,cart jsonb,paid bool)")
        db.execute("CREATE TABLE app.blocks(id text,items jsonb)")
        db.execute("CREATE TABLE app.parallel(id text,items jsonb)")
        db.execute("CREATE TABLE app.shipments(id text,items jsonb)")
        db.execute("CREATE TABLE app.lots(id text,items jsonb)")

    async def run():
        async with sandbox(app, setup) as demo, asyncio.timeout(40):
            demo.db.execute("""INSERT INTO app.shipments VALUES ('bad-1','{"a":3}')""")
            await wait(demo.db, "SELECT value->>'status' FROM workflow_outputs", [("compensated",)])
            assert demo.rows("SELECT available FROM capacity_usage") == [(10,)]
            assert demo.rows("SELECT count(*) FROM operation_history") == [(3,)]

    asyncio.run(run())


def test_review_time_precedence_and_exact_release():
    """Drive the source clock directly so equality is deterministic."""

    async def run():
        async with server(PROGRAM, INPUTS) as db:
            await db.advance([("clock", Update((), 100)), *pulse("internal", "x", (3, 0), 1)])
            edits = []
            # The first offer is already late. Two deadlines coincide and
            # a third is still in the future when all the votes arrive.
            for t, absolute, duration in [(1, 100, 0), (2, 120, 0), (3, 0, 20), (4, 121, 0)]:
                key = ("claim", str(t))
                edits.extend(pulse("accesses", (t, key, 1), (1, 2, ""), 2))
                edits.extend(pulse("proposals", t, (key, str(t), "{}", "yes", "no"), 2))
                edits.extend(pulse("legs", t, ("x", 1, 0), 2))
                edits.extend(pulse("reviews", t, ("vote", "rejected", absolute, duration, "timeout", ""), 2))
            await db.advance(edits)

            async def results(epoch):
                return {
                    r.key[1]: (r.value[3], r.value[4], r.value[7])
                    for r in await db.peek("bindings", epoch)
                    if isinstance(r.key, tuple) and isinstance(r.value, tuple)
                }

            assert await results(2) == {
                "1": ("timeout", 0, 100),
                "2": ("yes", 1, 120),
                "3": ("yes", 1, 120),
                "4": ("yes", 1, 121),
            }
            assert [r.value for r in await db.peek("balances", 2)] == [(3, 1, 0, 3)]
            assert [r.value for r in await db.peek("next_timer", 2)] == [120]
            changes = [("clock", Update((), 100, -1)), ("clock", Update((), 120))]
            for key, approved in [("2", 1), ("3", 0), ("4", 1)]:
                changes.extend(pulse("rows", ("vote", key), "proof", 3))
                changes.extend(pulse("responses", ("vote", key), (approved, "proof"), 3))
            # A new ticket in this cut can immediately use both released units.
            changes.extend(pulse("accesses", (1, ("claim", "5"), 1), (2, 3, ""), 3))
            changes.extend(pulse("proposals", 1, (("claim", "5"), "5", "{}", "won", "lost"), 3))
            changes.extend(pulse("legs", 1, ("x", 2, 0), 3))
            await db.advance(changes)
            assert await results(3) == {
                "1": ("timeout", 0, 100),
                "2": ("timeout", 0, 120),
                "3": ("timeout", 0, 120),
                "4": ("yes", 0, 121),
                "5": ("won", 0, 0),
            }
            assert [r.value for r in await db.peek("balances", 3)] == [(3, 1, 3, 0)]
            assert not await db.peek("next_timer", 3)
            await db.advance([("clock", Update((), 120, -1)), ("clock", Update((), 130))])
            assert await results(4) == await results(3)

    asyncio.run(run())


def test_unpriced_request_wakes_at_absolute_deadline():
    async def run():
        async with server(PROGRAM, INPUTS) as db:
            key = ("claim", "A")
            await db.advance(
                [
                    ("clock", Update((), 100)),
                    ("rows", Update(("orders", "A"), "{}")),
                    ("bindings", Update("orders", ("claim", "@claim"))),
                    ("members", Update(key, key)),
                    ("final_names", Update("claim")),
                ]
            )
            await db.advance(
                [
                    *pulse("accesses", (1, key, 1), (1, 2, ""), 2),
                    *pulse("proposals", 1, (key, "id", "{}", "yes", "no"), 2),
                    *pulse("legs", 1, ("missing", 1, 0), 2),
                    *pulse("reviews", 1, ("vote", "no", 110, 0, "timeout", ""), 2),
                    ("slots", Update(1)),
                    *pulse("tick", (), 2, 2),
                ]
            )
            assert not await db.peek("bindings", 2)
            assert not await db.peek("assigned", 2)
            assert [r.value for r in await db.peek("next_timer", 2)] == [110]
            await db.advance([("clock", Update((), 100, -1)), ("clock", Update((), 110)), *pulse("tick", (), 3, 3)])
            assert len(await db.peek("assigned", 3)) == 1
            assert not await db.peek("next_timer", 3)

    asyncio.run(run())


def test_expired_review_never_takes_a_hold(mz):
    class Vote(BaseModel):
        approved: bool

    app = App("deadline")
    orders = app.view("app.orders", "id", Order)
    votes = app.view("app.votes", "review_id", Vote)
    room = app.resource("room", limit=1)

    def cost(order: Order):
        return room.consume(order.boxes)

    @app.decision(over=orders, reads=[votes], admission=cost)
    def book(ctx: DecisionCtx, order: Order) -> str:
        return ctx.finalize(
            "booked",
            otherwise="full",
            review=Review(
                from_view=votes,
                on_rejected="declined",
                expires_at=datetime(1970, 1, 1, tzinfo=UTC),
                on_expired="expired",
            ),
        )

    def setup(db):
        db.execute("CREATE TABLE app.orders(id text, boxes int, zone text)")
        db.execute("CREATE TABLE app.votes(review_id text, approved bool)")
        db.execute("INSERT INTO app.orders VALUES ('A',2,'West')")

    async def run():
        async with sandbox(app, setup) as demo, asyncio.timeout(30):
            await wait(demo.db, "SELECT value FROM final_outputs", [("expired",)])
            assert demo.rows("SELECT expires_at_ms FROM final_bindings") == [(0,)]
            assert not demo.rows("SELECT review_id FROM pending_decisions")
            assert demo.rows("SELECT available FROM capacity_usage") == [(1,)]

    asyncio.run(run())
