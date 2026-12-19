"""A permanent result must never depend on an obsolete read or a partial transfer."""

import asyncio

import pytest

from examples.sandbox import sandbox
from examples.workflows.trading import app as trading, schema
from mz_workflows import App, Ctx
from mz_workflows.runtime.codec import Update
from mz_workflows.runtime.engine import output_batches
from mz_workflows.runtime.server import pulse, server
from mz_workflows.sdk import worker
from research.ddir.direct import INPUTS, program
from tests.ddir.test_quote import Order, Rate, running, wait
from tests.sdk.test_finalize import application, contract


@pytest.mark.parametrize("edit", ["replace", "delete", "readiness"])
def test_aba_before_binding(mz, monkeypatch, edit):
    async def run():
        app = App("bind")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate, readiness="app.coverage")
        calls = []

        @app.workflow(over=orders, reads=[rates], final=True)
        async def issue(ctx: Ctx, order: Order) -> int:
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
            if edit == "delete":
                db.execute("DELETE FROM app.rates WHERE zone='West'")
                db.execute("INSERT INTO app.rates VALUES ('West',4)")
            elif edit == "readiness":
                db.execute("UPDATE app.coverage SET ready=false")
                db.execute("UPDATE app.coverage SET ready=true")
            else:
                for price in [9, 4]:
                    db.execute("UPDATE app.rates SET price=%s WHERE zone='West'", (price,))
            release.set()
            await wait(db, "SELECT value FROM mw.final_outputs", [(4,)])
            assert calls == [4, 4]

    asyncio.run(run())


def test_revision_outlives_newer_assignment(mz, monkeypatch):
    """A newer assignment cannot retire a revision that an older pin still has to check."""

    async def run():
        app = App("outlive")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate, readiness="app.coverage")
        calls = []

        @app.workflow(over=orders, reads=[rates], final=True)
        async def issue(ctx: Ctx, order: Order) -> int:
            rate = ctx.rows(rates)[order.zone]
            calls.append((order.zone, rate.price))
            return ctx.finalize(rate.price)

        ready = asyncio.Event()
        release = asyncio.Event()
        original = worker.evaluate

        # Hold the first West evaluation at its pin until East has run after the edit.
        async def delay(*args):
            value = await original(*args)
            if calls == [("West", 4)] and not ready.is_set():
                ready.set()
                await release.wait()
            return value

        monkeypatch.setattr(worker, "evaluate", delay)
        async with running(mz, app, workers=2) as db:
            await ready.wait()
            for price in [9, 4]:
                db.execute("UPDATE app.rates SET price=%s WHERE zone='West'", (price,))
            db.execute("INSERT INTO app.orders VALUES ('B9',1,'East')")
            await wait(db, "SELECT row_key, value FROM mw.final_outputs WHERE row_key='B9'", [("B9", 8)])
            release.set()
            await wait(db, "SELECT row_key, value FROM mw.final_outputs ORDER BY row_key", [("A17", 4), ("B9", 8)])
            assert calls == [("West", 4), ("East", 8), ("West", 4)]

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


def test_ordered_admission_and_fleeting_vote():
    async def run():
        async with server(program(1), INPUTS) as db:
            rows = [("rows", Update(("cap", "x"), "value")), ("limits", Update(("cap", "x"), ("", 10, 1)))]
            rows.extend([("final_names", Update("claim")), ("bindings", Update("driver", ("claim", "@claim")))])
            rows.extend(("rows", Update(("driver", str(i)), "driver")) for i in range(1, 4))
            await db.advance(rows)
            edits = list(pulse("done", (1, 1), (), 2))
            # First ticket cannot fund its own gross debit with its credit.
            # Its denial leaves enough for a hold but not for the last request.
            for t, units, credit, pending in [(1, 11, 6, 0), (2, 6, 0, 1), (3, 5, 0, 0)]:
                key = ("claim", str(t))
                edits.extend(pulse("replies", t, key, 2))
                review = ("vote", "approve", "{}") if pending else ("", "", "")
                edits.extend(pulse("proposals", t, (str(t), 1, 1, review, "no"), 2))
                edits.extend(pulse("results", t, (1, "yes"), 2))
                for i, amount in enumerate([units // 2, units - units // 2]):
                    edits.extend(pulse("legs", t, (i, ("", "x"), amount, 0), 2))
                if credit:
                    edits.extend(pulse("legs", t, (2, ("", "x"), credit, 1), 2))
            edits.extend(pulse("branches", 2, ("deny", "no"), 2))
            await db.advance(edits)
            assert [r.value for r in await db.peek("balances", 2)] == [(10, 1, 0, 6)]
            assert sorted(
                (r.key, r.value[3], r.value[4]) for r in await db.peek("bindings", 2) if isinstance(r.value, tuple)
            ) == [
                (("claim", "1"), "no", "direct"),
                (("claim", "2"), "yes", "pending"),
                (("claim", "3"), "no", "direct"),
            ]
            # There are no worker slots. The row lives for exactly one epoch.
            await db.advance(
                [*pulse("rows", ("vote", "2"), "ok", 3), *pulse("labels", ("vote", "2"), ("approve", "ok"), 3)]
            )
            await db.advance()
            assert [r.value for r in await db.peek("balances", 4)] == [(10, 1, 6, 0)]
            [binding] = await db.peek("bindings", 4, ("claim", "2"))
            assert isinstance(binding.value, tuple)
            assert (binding.value[1], binding.value[5], binding.value[6]) == (2, "ok", 3)

    asyncio.run(run())


def test_desk_withdrawal_and_vote_tie(mz):
    def setup(db):
        schema.simulate(db, "scripted.sql")
        db.execute("UPDATE sim.listings SET window_ms=60000")

    async def run():
        async with sandbox(trading.app, setup) as demo, asyncio.timeout(45):
            schema.script(demo.db, "outputs.sql")
            demo.db.execute("INSERT INTO sim.orders(id,symbol,quantity) VALUES ('A','ABC',50)")
            while not (pending := demo.rows("SELECT approval_id FROM app.trades WHERE status='pending'")):
                await asyncio.sleep(0.05)
            demo.db.execute("DELETE FROM sim.orders")
            demo.db.execute(
                """INSERT INTO sim.reviews VALUES
                (%s,'b','second',true,true),(%s,'a','first',false,true)""",
                pending[0] * 2,
            )
            await wait(demo.db, "SELECT value->>'status' FROM final_outputs", [("rejected",)])
            assert demo.rows("SELECT resolution->>'reviewer' FROM final_bindings") == [("first",)]
            [(body,)] = demo.rows("SELECT body FROM final_bindings")
            assert body["status"] == "resolved" and body["accept"] == "approved"
            assert set(body["release"]) == {"expired", "rejected"}
            assert body["encoded"] == body["release"]["rejected"]
            assert demo.rows("SELECT buy_room,sell_room FROM app.positions") == [(100, 100)]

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


def test_source_projections(mz):
    """Only integer JSON numbers in range can supply a capacity."""
    from mz_workflows.runtime.deployment import install
    from tests.reference.db import scratch
    from tests.sdk.test_resolution import Item

    app, _ = application(contract)
    inventory = app.view("app.inventory", "id", Item)
    app.capacity(over=inventory, limit="units", price="price")
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.pages(symbol text, orders jsonb)")
        db.execute("CREATE TABLE app.inventory(id text, units jsonb, price jsonb)")
        db.execute("""INSERT INTO app.inventory VALUES
            ('max','9223372036854775807','1'), ('over','9223372036854775808','1'),
            ('zero','0','2'), ('negative','-1','1'), ('fraction','3.5','1'),
            ('string','"1"','1'), ('boolean','true','1'), ('null','null','1'),
            ('bad price','1','0'), ('absent','1',NULL), ('large','1','9223372036854775808')""")
        db.execute("""INSERT INTO app.pages VALUES
            ('a','[{"id":"x"}, {}, {"id":2}]'), ('b','{}'), ('c',NULL)""")
        install(db, app)
        assert db.execute("SELECT k,n,p FROM source_events WHERE channel='limits' ORDER BY k").fetchall() == [
            ("max", 2**63 - 1, 1),
            ("zero", 0, 2),
        ]
        assert db.execute("SELECT k,n,p,payload FROM source_events WHERE channel='members' ORDER BY n").fetchall() == [
            ("a", 1, 3, "x"),
            ("a", 2, 3, ""),
            ("a", 3, 3, ""),
        ]


def test_credit_backing_per_ticket_and_capacity():
    """Equal legs retain multiplicity, including totals larger than one bigint."""

    async def run():
        probe = program(1) + '\n\noutput "totals" = legs;'
        async with server(probe, INPUTS) as db:
            errors = await db.tail("policy_errors")
            rows = []
            large = 2**62
            for ticket, entries in [
                (1, [("a", "x", 2, 0), ("a", "x", 2, 0), ("a", "y", 4, 1)]),
                (2, [("a", "x", 5, 0), ("b", "x", 5, 1)]),
                (3, [("a", "x", large, 0), ("a", "y", large, 0), ("a", "z", 1, 1)]),
                (4, [("a", "x", large, 1), ("a", "y", large, 1), ("a", "z", 1, 0)]),
                (5, [("a", "x", 2**32, 0), ("a", "y", 2**32 - 1, 1), ("a", "z", 2, 1)]),
            ]:
                for i, (prefix, key, n, credit) in enumerate(entries):
                    rows.extend(pulse("legs", ticket, (i, (prefix, key), n, credit), 1))
            await db.advance(rows)
            assert set(await db.peek("policy_errors", 1)) == {Update(i, "unbacked credit") for i in (2, 4, 5)}
            with pytest.raises(ValueError, match="unbacked credit"):
                list(output_batches({"policy_errors": errors}, 1))
            assert set(await db.peek("totals", 1, 1)) == {Update(1, (("a", "x"), 4, 0)), Update(1, (("a", "y"), 0, 4))}

    asyncio.run(run())


@pytest.mark.parametrize("keys", [[], ["x", "y", "z"], ["x", "x"], [""], ["x", ""], ["x", "y"]])
def test_page_eligibility(keys):
    """The driver can reach a worker only if DDIR has every distinct key."""

    async def run():
        async with server(program(1), INPUTS) as db:
            owner = ("review", "A")
            await db.advance(
                [
                    ("bindings", Update("pages", ("review", "@review"))),
                    ("final_names", Update("review")),
                    ("pages", Update("review", 2)),
                    ("rows", Update(("pages", "A"), "payload")),
                    ("slots", Update(1)),
                    *(("members", Update(owner, (key, i, len(keys)))) for i, key in enumerate(keys, 1)),
                ]
            )
            expected = [Update((1, 1), (owner, ("review", "payload")))] if keys == ["x", "y"] else []
            assert await db.peek("assigned", 1) == expected

    asyncio.run(run())


def test_unbacked_policy_cannot_bind():
    """Even a priced, uncontested ticket cannot create units by crediting a different capacity."""
    from mz_workflows.protocol import runtime_pb2 as pb
    from mz_workflows.runtime import engine
    from mz_workflows.runtime.deployment import registration
    from mz_workflows.runtime.inputs import changes
    from tests.protocol.relay import Relay
    from tests.sdk.test_resolution import Item

    app = App("transfer")
    view = app.view("app.items", "id", Item)
    source = app.capacity(over=view, limit="units")
    other = app.capacity(over=view, limit="price")
    calls = []

    def allocation(row: Item):
        calls.append(row.units)
        yield source.consume("A", row.units)
        yield other.credit("A", row.units)

    @app.workflow(over=view, final=True, allocation=allocation)
    async def transfer(ctx: Ctx, row: Item) -> str:
        return ctx.finalize("ok", otherwise="short")

    async def run():
        async with server(engine.program(1), engine.INPUTS) as db:
            errors = await db.tail("policy_errors")
            raw = Item(units=4, price=5).model_dump_json()
            key = (view.name, "A")
            await db.advance(
                [
                    *registration(app),
                    ("rows", Update(key, raw)),
                    ("slots", Update(1)),
                    ("limits", Update(key, (source.prefix, 4, 1))),
                    ("limits", Update(key, (other.prefix, 5, 1))),
                ]
            )
            relay = Relay(app, pb.Invoke(fn="transfer", owner="transfer:A", args=raw), db=db)
            complete = await relay.run()
            assert calls == [4]
            await db.stage(relay.rows)
            await db.advance(changes(complete, 1, 2))
            assert calls == [4]
            assert not await db.peek("bindings", 2)
            assert set(await db.peek("balances", 2)) == set(await db.peek("balances", 1))
            with pytest.raises(ValueError, match="unbacked credit"):
                list(output_batches({"policy_errors": errors}, 2))

    asyncio.run(run())
