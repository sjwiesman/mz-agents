"""A permanent result must never depend on an obsolete read or a partial transfer."""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import BaseModel

import mz_workflows_runtime.engine as engine
from examples.sandbox import sandbox
from examples.workflows.trading import app as trading, schema
from mz_workflows import App, Ctx, Live, Proposal, ReadCtx, Review, wait_for
from mz_workflows.sdk import worker
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.bridge import publish
from mz_workflows_runtime.codec import NONE, Update, checked, some
from mz_workflows_runtime.inputs import (
    DECISION,
    CallEnd,
    Decision,
    DecisionSite,
    DecisionState,
    EndSite,
    Handle,
    Question,
    ResolutionEvidence,
    Review as ReviewRow,
    ReviewTerms,
    Shortage,
)
from mz_workflows_runtime.prefix import connect
from mz_workflows_runtime.server import pulse, server
from tests.ddir.desk import drive
from tests.ddir.programs import INPUTS, evaluation, program
from tests.ddir.test_quote import Order, Rate, running, wait
from tests.sdk.test_finalize import application, contract


class LiveRate(BaseModel):
    price: Live


@pytest.mark.parametrize("edit", ["replace", "delete", "readiness"])
def test_aba_before_binding(mz, monkeypatch, edit):
    async def run():
        app = App("bind")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", Rate, readiness="app.coverage")
        calls = []

        @app.decision(over=orders, uses=[rates])
        def issue(ctx: ReadCtx, order: Order) -> Proposal[int]:
            rate = ctx.read(rates, order.zone)
            assert rate
            calls.append(rate.price)
            return Proposal(rate.price)

        ready = asyncio.Event()
        release = asyncio.Event()
        original = worker._job

        async def delay(driver, raw, transport, batch_size):
            async def send(message):
                # The runtime has every fact of the decision by now, but not its finish.
                if pb.Frame.FromString(message).HasField("finish") and not ready.is_set():
                    ready.set()
                    await release.wait()
                await transport.send(message)

            await original(driver, raw, Mock(send=send, recv=transport.recv), batch_size)

        monkeypatch.setattr(worker, "_job", delay)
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


def test_a_waiting_decision_reruns_only_for_what_it_read(mz):
    async def run():
        app = App("limit")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", LiveRate)
        stop: datetime | None = None
        calls = []

        def cheap(order: Order):
            yield wait_for(rates.live(order.zone).price <= 3)

        @app.decision(over=orders, rules=cheap)
        def buy(ctx: ReadCtx, order: Order) -> Proposal[str]:
            nonlocal stop
            # The first call fixes the deadline every call shares, so slow setup cannot use up the window.
            if stop is None:
                stop = datetime.now(UTC) + timedelta(seconds=6)
            calls.append((order.zone, order.boxes))
            return Proposal(f"bought {order.boxes}", otherwise="late", deadline=stop)

        async with running(mz, app) as db:
            db.execute("INSERT INTO app.orders VALUES ('B9',1,'East')")
            while len(calls) < 2:
                await asyncio.sleep(0.05)
            db.execute("UPDATE app.rates SET price=5 WHERE zone='West'")
            db.execute("UPDATE app.orders SET boxes=2 WHERE id='A17'")
            while len(calls) < 3:
                await asyncio.sleep(0.05)
            why = "SELECT workflow,row_key,action,reason,name FROM mw.waiting_requests ORDER BY row_key"
            both = [
                ("buy", k, None, "field", f"app.rates.price/{zone}") for k, zone in (("A17", "West"), ("B9", "East"))
            ]
            await wait(db, why, both)
            assert db.execute("SELECT count(*) FROM mw.final_outputs").fetchall() == [(0,)]
            db.execute("UPDATE app.rates SET price=3 WHERE zone='West'")
            query = "SELECT row_key,value FROM mw.final_outputs ORDER BY row_key"
            await wait(db, query, [("A17", "bought 2")])
            assert stop is not None
            assert datetime.now(UTC) < stop
            await wait(db, query, [("A17", "bought 2"), ("B9", "late")])
            assert datetime.now(UTC) >= stop
            assert db.execute(why).fetchall() == []
            assert sorted(calls) == [("East", 1), ("West", 2), ("West", 3)]

    asyncio.run(run())


def test_a_waiting_request_can_be_queried(mz):
    async def run():
        app = App("seats")
        orders = app.view("app.orders", "id", Order)
        seats = app.pool("seats", limit=4)

        def take(order: Order):
            yield seats.take(order.zone, order.boxes)

        @app.decision(over=orders, rules=take, wait=True)
        def sell(ctx: ReadCtx, order: Order) -> Proposal[str]:
            return Proposal("sold", otherwise="late")

        async with running(mz, app) as db:
            await wait(db, "SELECT row_key FROM mw.final_outputs", [("A17",)])
            db.execute("INSERT INTO app.orders VALUES ('B9',2,'West')")
            query = "SELECT row_key,reason,name,needs,available FROM mw.waiting_requests"
            await wait(db, query, [("B9", "balance", "seats/West", 2, 1)])
            [(place, now)] = db.execute("SELECT place, mz_now()::text::bigint FROM mw.waiting_requests").fetchall()
            assert 0 < now - place < 60_000
            db.execute("DELETE FROM app.orders WHERE id='B9'")
            await wait(db, query, [])

    asyncio.run(run())


def test_a_waiting_quantity_can_be_zero(mz):
    async def run():
        app = App("quantities")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", LiveRate)
        seats, reports = app.pool("seats", limit=4), app.counter("reports")

        def rules(order: Order):
            match order.zone:
                case "West":
                    yield seats.take("a", order.boxes)
                case "reads":
                    yield wait_for(reports.count("a") >= 1)
                case "field":
                    yield wait_for(rates.live("West").price <= 1)
                case "missing":
                    yield wait_for(rates.live("North").price <= 1)

        @app.decision(over=orders, rules=rules, wait=True)
        def sell(ctx: ReadCtx, order: Order) -> Proposal[str]:
            return Proposal("sold", otherwise="late")

        async with running(mz, app) as db:
            await wait(db, "SELECT row_key FROM mw.final_outputs", [("A17",)])
            db.execute(
                "INSERT INTO app.orders VALUES"
                " ('take',2,'West'),('read',1,'reads'),('rate',1,'field'),('gap',1,'missing')"
            )
            query = "SELECT row_key,reason,name,needs FROM mw.waiting_requests ORDER BY row_key"
            expected = [
                ("gap", "missing", "app.rates.price/North", None),
                ("rate", "field", "app.rates.price/West", None),
                ("read", "balance", "reports/a", 0),
                ("take", "balance", "seats/a", 2),
            ]
            await wait(db, query, expected)

    asyncio.run(run())


def test_a_wait_for_a_worker_has_no_quantity(mz):
    async def run():
        app = App("busy")
        orders = app.view("app.orders", "id", Order)
        release = asyncio.Event()

        @app.action(key="self")
        async def ship(order: str) -> str:
            await release.wait()
            return order

        @app.workflow(over=orders, commit=[ship])
        async def send(ctx: Ctx, order: Order) -> str:
            return await ctx.commit(ship, order.zone)

        def second(db):
            db.execute("INSERT INTO app.orders VALUES ('B9',1,'East')")

        async with running(mz, app, extra=second) as db:
            # One worker runs one call, so the other call waits for it.
            query = "SELECT action,reason,name,needs,available FROM mw.waiting_requests"
            await wait(db, query, [("ship", "worker", None, None, None)])
            release.set()
            await wait(db, "SELECT row_key FROM mw.workflow_outputs ORDER BY row_key", [("A17",), ("B9",)])

    asyncio.run(run())


def test_an_empty_pool_is_hidden_without_a_price(mz):
    async def run():
        app = App("empty")
        orders = app.view("app.orders", "id", Order)
        rates = app.view("app.rates", "zone", LiveRate)
        room = app.pool("room", over=rates, limit=10, price="price")

        def empty(order: Order):
            yield wait_for(room.left(order.zone) >= 10)

        @app.decision(over=orders, rules=empty)
        def check(ctx: ReadCtx, order: Order) -> Proposal[str]:
            return Proposal("empty", otherwise="late")

        def negative(db):
            db.execute("UPDATE app.rates SET price=-1 WHERE zone='West'")

        async with running(mz, app, extra=negative) as db:
            pools = "SELECT pool_key,available FROM mw.pool_balances ORDER BY pool_key"
            why = "SELECT row_key,reason,name FROM mw.waiting_requests"
            await wait(db, why, [("A17", "field", "app.rates.price/West")])
            await wait(db, pools, [("East", 10)])
            db.execute("UPDATE app.rates SET price=NULL WHERE zone='West'")
            await wait(db, why, [("A17", "missing", "app.rates.price/West")])
            assert db.execute(pools).fetchall() == [("East", 10)]
            db.execute("UPDATE app.rates SET price=2 WHERE zone='West'")
            await wait(db, "SELECT row_key,value FROM mw.final_outputs", [("A17", "empty")])
            await wait(db, pools, [("East", 10), ("West", 10)])

    asyncio.run(run())


def test_a_waiting_undo_names_its_pool(mz):
    async def run():
        app = App("undo")
        orders = app.view("app.orders", "id", Order)
        calls = app.pool("calls", limit=1, window=timedelta(seconds=3))

        @app.action(key="self", rules=lambda zone: [calls.take("p", 1)])
        async def hold(zone: str) -> str:
            return zone

        @hold.undo
        async def remove(receipt: str) -> None:
            pass

        @app.workflow(over=orders, maintain=[hold])
        async def claim(ctx: Ctx, order: Order) -> str:
            return await ctx.maintain(hold, order.zone)

        async with running(mz, app) as db:
            await wait(db, "SELECT row_key FROM mw.workflow_outputs", [("A17",)])
            db.execute("INSERT INTO app.orders VALUES ('B9',2,'East')")
            await wait(db, "SELECT row_key FROM mw.workflow_outputs ORDER BY row_key", [("A17",), ("B9",)])
            # Both undo calls ask at once, and the pool admits one in three seconds.
            db.execute("DELETE FROM app.orders")
            query = "SELECT action,undo,reason,name,needs,available FROM mw.waiting_requests"
            await wait(db, query, [("hold", True, "balance", "calls/p", 1, 0)])
            assert db.execute("SELECT pool_key,undo_used FROM mw.pool_balances").fetchall() == [("p", 1)]
            # The second undo leaves the queue when it gets a worker. Let its reply arrive before the workers stop.
            await wait(db, "SELECT count(*) FROM mw.operation_history", [(4,)])
            assert db.execute(query).fetchall() == []

    asyncio.run(run())


@pytest.mark.parametrize("vote", [False, True], ids=["silent", "voted"])
def test_a_review_ends_as_expired_with_or_without_a_vote(mz, vote):
    class Vote(BaseModel):
        outcome: str

    def tables(db):
        db.execute("CREATE TABLE app.votes(id text, outcome text)")

    async def run():
        app = App("review")
        orders = app.view("app.orders", "id", Order)
        votes = app.view("app.votes", "id", Vote)

        @app.decision(over=orders, uses=[votes])
        def ship(ctx: ReadCtx, order: Order) -> Proposal[str]:
            review = Review(
                votes,
                accept="yes",
                release={"no": "refused", "expired": "expired"},
                timeout=timedelta(seconds=60 if vote else 2),
            )
            return Proposal("shipped", review=review)

        async with running(mz, app, extra=tables) as db:
            await wait(db, "SELECT status FROM mw.final_bindings", [("pending",)])
            assert db.execute("SELECT count(*) FROM mw.final_outputs").fetchall() == [(0,)]
            if vote:
                db.execute("INSERT INTO app.votes SELECT admission_id, 'expired' FROM mw.pending_decisions")
            await wait(db, "SELECT value FROM mw.final_outputs", [("expired",)])
            [(status, evidence, start, end)] = db.execute(
                "SELECT status,resolution,epoch,current_epoch FROM mw.final_bindings"
            ).fetchall()
            assert status == "resolved"
            if vote:
                assert evidence["outcome"] == "expired" and end - start < 60000
            else:
                assert evidence is None and end - start == 2000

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


def test_a_drain_waits_for_readers_of_a_decision(mz):
    """A reader learns of a decision one cut later. The runtime is not idle in between."""

    class Step(BaseModel):
        id: str

    class Gate(BaseModel):
        open: Live

    app = App("chain")
    steps = app.view("app.steps", "id", Step)
    gates = app.view("app.gates", "id", Gate)

    def opened(step: Step):
        yield wait_for(gates.live(step.id).open >= 1)

    @app.decision(over=steps, rules=opened)
    def first(ctx: ReadCtx, step: Step) -> Proposal[int]:
        return Proposal(1, otherwise=0)

    @app.workflow(over=steps, uses=[first])
    async def second(ctx: Ctx, step: Step) -> int:
        return (ctx.read(first, step.id) or 0) + 1

    def setup(db):
        db.execute("CREATE TABLE app.steps(id text)")
        db.execute("CREATE TABLE app.gates(id text, open int)")
        db.execute("INSERT INTO app.steps VALUES ('a'), ('b'), ('c')")
        db.execute("INSERT INTO app.gates VALUES ('a', 0), ('b', 0), ('c', 0)")

    async def run():
        async with sandbox(app, setup) as demo, asyncio.timeout(30):
            expected = {"a": 1, "b": 1, "c": 1}
            for name in ("", *expected):
                if name:
                    # No worker is busy when this decision goes ahead.
                    demo.db.execute("UPDATE app.gates SET open = 1 WHERE id = %s", (name,))
                    expected[name] = 2
                await demo.drain.wait()
                assert (
                    dict(demo.rows("SELECT row_key, value FROM workflow_outputs WHERE workflow = 'second'")) == expected
                )

    asyncio.run(run())


def test_a_vote_can_last_one_cut():
    """A decision binds in ticket order, and a label that disappears again still settles the review."""
    pool = App("vote").pool("cap", limit=10)

    async def scenario(desk):
        # A large addition cannot pay for the same decision's take. Its refusal
        # leaves enough for a hold, but not for the last request.
        desk.decide("1", [pool.take("x", 11), pool.add("x", 6)])
        desk.decide("2", [pool.take("x", 6)], review=("approve", "deny"))
        desk.decide("3", [pool.take("x", 5)])
        assert await desk.cut() == ["2"] and desk.refused == ["1", "3"]
        found = {name: await desk.result(name) for name in ("1", "2", "3")}
        assert found == {"1": ("no", "direct"), "2": ("yes", "pending"), "3": ("no", "direct")}
        desk.pulse("rows", ("votes", "2"), "ok")
        desk.pulse("labels", ("votes", "2"), ("approve", "ok"))
        await desk.cut()
        voted = desk.db.epoch
        await desk.cut()
        assert await desk.balance("cap/x") == 6
        bound = await desk.decision("2")
        assert (bound.start, bound.end) == (voted - 1, voted)
        review = ReviewRow("votes", "approve", "{}", NONE)
        assert bound.state == DecisionState.RESOLVED((review, ResolutionEvidence.VOTED("ok")))

    drive(scenario, workers=1)


def test_a_vote_for_expired_is_not_an_expiry():
    """The label and the result can be the same. Only the evidence says whether somebody voted."""
    pool = App("vote").pool("cap", limit=100)

    async def scenario(desk):
        for name in ("voted", "null", "tie", "same", "silent"):
            desk.decide(name, [pool.take("x", 3)], review=("yes", "no", "expired"), timeout_ms=10)
        desk.decide("refused", [pool.take("x", 101)], review=("yes", "no", "expired"), timeout_ms=10)
        desk.decide("plain", [pool.take("x", 1)])
        await desk.cut(5)
        review = ReviewRow("votes", "yes", "{}", some(10))
        pending = await desk.decision("silent")
        assert (pending.start, pending.end, pending.state) == (5, 5, DecisionState.PENDING(review))
        # A refusal binds the shortage at once. It has no review, whatever the proposal asked for.
        assert await desk.decision("refused") == Decision(
            "refused", 5, ("book", "refused"), "no", DecisionState.DIRECT(), 5
        )

        desk.vote("voted", "expired")
        desk.vote("null", "expired", body="null")
        await desk.cut(14)
        # At its timeout a review takes no vote, not even one for the label expired.
        desk.vote("tie", "yes")
        desk.vote("same", "expired")
        await desk.cut(15)
        desk.vote("silent", "yes")
        await desk.cut(16)
        voted, expired = ResolutionEvidence.VOTED, ResolutionEvidence.EXPIRED()
        for name, evidence, end in (
            ("voted", voted("expired"), 14),
            ("null", voted("null"), 14),
            ("tie", expired, 15),
            ("same", expired, 15),
            ("silent", expired, 15),
        ):
            state = DecisionState.RESOLVED((review, evidence))
            assert await desk.decision(name) == Decision(name, 5, ("book", name), "expired", state, end), name
        assert await desk.balance("cap/x") == 1

    drive(scenario)


REVIEWED = ReviewRow("votes", "yes", '{"id":"A"}', NONE)
RESOLVED = DecisionState.RESOLVED
STATES = {
    "direct": (DecisionState.DIRECT(), None, None),
    "pending": (DecisionState.PENDING(REVIEWED), "votes", None),
    "voted": (
        RESOLVED((REVIEWED, ResolutionEvidence.VOTED('{"outcome":"expired"}'))),
        "votes",
        '{"outcome":"expired"}',
    ),
    "null": (RESOLVED((REVIEWED, ResolutionEvidence.VOTED("null"))), "votes", "null"),
    "expired": (RESOLVED((REVIEWED, ResolutionEvidence.EXPIRED())), "votes", None),
}


def bound(epoch):
    """One decision in every state, as the dataflow returns it."""
    rows = [
        Update(("book", name), Decision(name, 5, ("book", name), '"late"', state, epoch), time=epoch)
        for name, (state, _, _) in STATES.items()
    ]
    return {"bindings": rows}


def test_the_mirror_gets_a_proof_only_from_a_vote():
    db = AsyncMock()
    asyncio.run(publish(db, 9, bound(9)))
    values = db.execute.call_args.args[1]
    rows = {row[2]: row for row in zip(*[iter(values)] * 15, strict=True)}
    for name, (_, source, proof) in STATES.items():
        reviewed = ("yes", '{"id":"A"}') if source else (None, None)
        status = name if name in ("direct", "pending") else "resolved"
        assert rows[name][4:] == ('"late"', name, 5, name, source, *reviewed, status, proof, 9, None), name


def test_json_null_and_sql_null_differ_in_the_views(mz):
    from psycopg.conninfo import make_conninfo

    from mz_workflows_runtime.deployment import prepare
    from tests.reference.db import scratch

    async def fill(url):
        async with await connect(url) as conn:
            await publish(conn, 9, bound(9))

    with scratch(mz) as db:
        prepare(db)
        asyncio.run(fill(make_conninfo(mz, dbname=db.info.dbname)))
        rows = db.execute("SELECT row_key,status,source,resolution::text FROM mw.final_bindings").fetchall()
        assert {key: rest for key, *rest in rows} == {
            "direct": ["direct", None, None],
            "pending": ["pending", "votes", None],
            "voted": ["resolved", "votes", '{"outcome":"expired"}'],
            "null": ["resolved", "votes", "null"],
            "expired": ["resolved", "votes", None],
        }
        assert db.execute("SELECT request FROM mw.pending_decisions").fetchall() == [({"id": "A"},)]


@pytest.mark.parametrize(
    "shortage, review, expected, expires",
    [
        (NONE, NONE, DecisionState.DIRECT(), False),
        (some(Shortage("null", NONE)), NONE, DecisionState.DIRECT(), False),
        (
            NONE,
            some(ReviewTerms("votes", "yes", NONE)),
            DecisionState.PENDING(ReviewRow("votes", "yes", "row", NONE)),
            False,
        ),
        (
            some(Shortage("null", some(90))),
            some(ReviewTerms("votes", "yes", some(7))),
            DecisionState.PENDING(ReviewRow("votes", "yes", "row", some(7))),
            True,
        ),
    ],
    ids=["bare", "shortage", "review", "everything"],
)
def test_the_installed_program_keeps_what_a_proposal_leaves_out(shortage, review, expected, expires):
    """The review gains the driver row on its way from a staged proposal to a decision."""

    async def run():
        async with server(engine.program(1), engine.INPUTS) as db:
            await db.advance(
                [
                    ("bindings", Update("requests", ("book", "@book"))),
                    ("final_names", Update("book")),
                    ("rows", Update(("requests", "A"), "row")),
                    ("slots", Update(1)),
                ]
            )
            root = Handle.ROOT_HANDLE()
            await db.stage(
                [
                    ("proposal", Update((1, 1), (1, root, DecisionSite("X", 1, shortage, review)))),
                    ("item", Update((1, 1), (2, root, (1, "1")))),
                    ("branch", Update((1, 1), (3, root, ("expired", "0")))),
                    ("end", Update((1, 1), (4, root, EndSite(Question.ROOT("book"), CallEnd.DECIDED(), 0)))),
                ]
            )
            await db.advance(pulse("finish", (1, 1), (1, 4), 2))
            assert not await db.peek("invalid", 2)
            [row] = await db.peek("bindings", 2)
            found = Decision(*checked(DECISION, row.value))
            assert found == Decision("X", 2, ("book", "A"), "1", expected, 2)
            # The timeout counts from the admission.
            await db.advance([], 9)
            [row] = await db.peek("bindings", 9)
            late = Decision(*checked(DECISION, row.value))
            if expires:
                state = DecisionState.RESOLVED((expected.payload, ResolutionEvidence.EXPIRED()))
                assert late == found._replace(value="0", state=state, end=9)
            else:
                assert late == found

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
            assert demo.rows("SELECT available FROM pool_balances") == [(10,)]
            assert demo.rows("SELECT count(*) FROM operation_history") == [(3,)]

    asyncio.run(run())


def test_source_projections(mz):
    """A live field is a fact only while it holds an integer JSON number in range."""
    from mz_workflows_runtime.deployment import install
    from tests.reference.db import scratch
    from tests.sdk.test_resolution import Item

    app, _ = application(contract)
    inventory = app.view("app.inventory", "id", Item)
    app.pool("stock", over=inventory, limit="units", price="price")
    with scratch(mz) as db:
        db.execute("CREATE SCHEMA app")
        db.execute("CREATE TABLE app.pages(symbol text, orders jsonb)")
        db.execute("CREATE TABLE app.inventory(id text, units jsonb, price jsonb)")
        db.execute("""INSERT INTO app.inventory VALUES
            ('max','1000000000000000','1'), ('over','1000000000000001','1'),
            ('zero','0','2'), ('negative','-1','1'), ('fraction','3.5','1'),
            ('string','"1"','1'), ('boolean','true','1'), ('null','null','1'),
            ('bad price','1','0'), ('absent','1',NULL), ('large','1','1000000000000001')""")
        db.execute("""INSERT INTO app.pages VALUES
            ('a','[{"id":"x"}, {}, {"id":2}]'), ('b','{}'), ('c',NULL)""")
        install(db, app.build_artifact())
        facts = db.execute("SELECT label,k,n FROM source_events WHERE channel='facts'").fetchall()
        assert {key: n for field, key, n in facts if field == "units"} == {
            "max": 10**15,
            "zero": 0,
            "negative": -1,
            "bad price": 1,
            "absent": 1,
            "large": 1,
        }
        prices = {key: n for field, key, n in facts if field == "price"}
        assert prices["bad price"] == 0 and prices["zero"] == 2 and not {"absent", "large"} & prices.keys()
        assert db.execute("SELECT k,n,p,payload FROM source_events WHERE channel='members' ORDER BY n").fetchall() == [
            ("a", 1, 3, "x"),
            ("a", 2, 3, ""),
            ("a", 3, 3, ""),
        ]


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
            expected = [Update((1, 1), evaluation(owner, "payload"))] if keys == ["x", "y"] else []
            assert await db.peek("assigned", 1) == expected

    asyncio.run(run())
