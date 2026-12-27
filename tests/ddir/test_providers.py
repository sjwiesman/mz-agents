"""Delivery needs fresh authority. Settlement belongs to the original assignment."""

import asyncio
from datetime import timedelta
from itertools import pairwise
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Ctx, Live
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime import listener
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.engine import Close, Engine, Worker
from mz_workflows_runtime.inputs import NOTHING, OBSERVE, ProviderReply, Settlement
from mz_workflows_runtime.journal import Received
from mz_workflows_runtime.registry import load
from tests.ddir import programs as direct
from tests.ddir.test_quote import Order


def setup(db):
    db.execute("CREATE TABLE app.orders(id text,boxes int,zone text)")
    db.execute("INSERT INTO app.orders VALUES ('A',1,'West')")


@pytest.mark.parametrize("sent", [False, True])
def test_withdrawal_during_delivery(mz, monkeypatch, sent):
    async def run():
        app = App("cancel")
        source = app.view("app.orders", "id", Order)
        paused = asyncio.Event()
        release = asyncio.Event()
        calls = []

        @app.action(key="self")
        async def hold(zone: str) -> str:
            calls.append("hold")
            if sent:
                paused.set()
                await release.wait()
            return zone

        @hold.undo
        async def remove(receipt: str) -> None:
            calls.append("remove")

        @app.workflow(over=source, maintain=[hold])
        async def claim(ctx: Ctx, order: Order) -> str:
            return await ctx.maintain(hold, order.zone)

        read, assign = listener.database_time, Engine.assign
        asked = False

        async def assigned(engine, worker, id, row):
            nonlocal asked
            asked = asked or row is None
            await assign(engine, worker, id, row)

        async def delayed(mirror):
            # The next fence belongs to the authorization, so the withdrawal comes before it.
            if asked and not sent:
                paused.set()
                await release.wait()
            return await read(mirror)

        monkeypatch.setattr(Engine, "assign", assigned)
        monkeypatch.setattr(listener, "database_time", delayed)
        async with sandbox(app, setup) as demo, asyncio.timeout(20):
            await paused.wait()
            demo.db.execute("DELETE FROM app.orders")
            release.set()
            await demo.expect({})
            assert calls == (["hold", "remove"] if sent else [])

    asyncio.run(run())


def test_pool_window(mz):
    async def run():
        app = App("meter")
        source = app.view("app.orders", "id", Order)
        calls = []

        requests = app.pool("requests", limit=1, window=timedelta(milliseconds=800))

        @app.observable(rules=lambda zone: [requests.take("all", 1)])
        async def ask(zone: str) -> str:
            calls.append(zone)
            return zone

        @app.workflow(over=source, uses=[ask])
        async def choose(ctx: Ctx, order: Order) -> str:
            return await ctx.call(ask, order.zone)

        async with sandbox(app, setup, workers=2) as demo, asyncio.timeout(20):
            demo.db.execute("INSERT INTO app.orders VALUES ('B',1,'East')")
            while len(rows := demo.rows("SELECT started_ms,settled_at FROM answer_heads ORDER BY started_ms")) != 2:
                await asyncio.sleep(0.05)
            assert rows[1][0] >= rows[0][1] + 800
            await demo.expect({"choose:A": "West", "choose:B": "East"})
            assert sorted(calls) == ["East", "West"]

    asyncio.run(run())


def test_raising_a_live_limit_starts_a_waiting_call(mz):
    """The limit is read at the decision. Changing it never reruns the workflow."""

    class Plan(BaseModel):
        id: str
        tokens: Live

    def seed(db):
        setup(db)
        db.execute("CREATE TABLE app.plans(id text,tokens int)")
        db.execute("INSERT INTO app.plans VALUES ('free',5)")

    async def run():
        app = App("live")
        source = app.view("app.orders", "id", Order)
        plans = app.view("app.plans", "id", Plan)
        tokens = app.pool("tokens", over=plans, limit="tokens", window=timedelta(seconds=60))
        calls, runs = [], []

        @app.observable(rules=lambda zone: [tokens.take("free", 6)])
        async def ask(zone: str) -> str:
            calls.append(zone)
            return zone

        @app.workflow(over=source, uses=[ask])
        async def choose(ctx: Ctx, order: Order) -> str:
            runs.append(order.zone)
            return await ctx.call(ask, order.zone)

        async with sandbox(app, seed) as demo, asyncio.timeout(20):
            while not runs:
                await asyncio.sleep(0.05)
            await asyncio.sleep(1)
            assert not calls
            before = len(runs)
            demo.db.execute("UPDATE app.plans SET tokens = 6")
            await demo.expect({"choose:A": "West"})
            assert calls == ["West"]
            # One more run consumes the answer.
            assert len(runs) == before + 1

    asyncio.run(run())


def test_group_resumes_once_with_all_answers(mz):
    async def run():
        app = App("group")
        source = app.view("app.orders", "id", Order)
        calls = []

        @app.action(key="self")
        async def book(zone: str) -> str:
            calls.append("book")
            return zone

        @app.observable()
        async def price(boxes: int) -> int:
            calls.append("price")
            return boxes * 10

        @app.workflow(over=source, uses=[price], commit=[book])
        async def place(ctx: Ctx, order: Order) -> str:
            quote = ctx.call(price, order.boxes)
            total, zone, repeated = await ctx.all(quote, ctx.commit(book, order.zone), quote)
            return f"{zone}/{total}/{repeated}"

        async with sandbox(app, setup) as demo:
            await demo.expect({"place:A": "West/10/10"})
            assert sorted(calls) == ["book", "price"]

    asyncio.run(run())


def test_observation_expiry(mz):
    async def run():
        app = App("expiry")
        source = app.view("app.orders", "id", Order)
        calls = []
        ttl_ms = 2000

        @app.observable(ttl=timedelta(milliseconds=ttl_ms))
        async def ask(zone: str) -> int:
            calls.append(zone)
            return len(calls)

        @app.workflow(over=source, uses=[ask])
        async def count(ctx: Ctx, order: Order) -> int:
            return await ctx.call(ask, order.zone)

        async with sandbox(app, setup) as demo, asyncio.timeout(20):
            # The second answer can expire before the next poll. The mirror
            # retains its publication even after workflow_outputs moves on.
            while not demo.rows("SELECT epoch FROM mirror WHERE kind='live' AND encoded='2'"):
                await asyncio.sleep(0.05)
            deliveries = demo.rows("SELECT started_ms, settled_at FROM delivery_log ORDER BY started_ms")
            assert len(deliveries) >= 2
            assert set(calls) == {"West"}
            for (_, settled), (started, _) in pairwise(deliveries):
                assert started >= settled + ttl_ms

    asyncio.run(run())


def test_commit_refusal_is_shared(mz):
    from mz_workflows import EffectFailed

    async def run():
        app = App("shared")
        orders = app.view("app.orders", "id", Order)
        calls = []

        @app.action(key="self")
        async def buy(zone: str) -> str:
            calls.append(zone)
            raise EffectFailed("sold out")

        @app.workflow(over=orders, commit=[buy])
        async def place(ctx: Ctx, order: Order) -> str:
            try:
                return await ctx.commit(buy, order.zone)
            except EffectFailed:
                return "declined"

        async with sandbox(app, setup, workers=2) as demo:
            await demo.expect({"place:A": "declined"})
            demo.db.execute("INSERT INTO app.orders VALUES ('B',1,'West')")
            await demo.expect({"place:A": "declined", "place:B": "declined"})
            assert calls == ["West"]

    asyncio.run(run())


def test_receipt_visibility():
    """A fresh lookup and a saved dependency see the same exact receipt."""
    from mz_workflows_runtime.codec import Update
    from mz_workflows_runtime.inputs import COMMIT, MAINTAIN, OBSERVE, PROMOTE
    from mz_workflows_runtime.server import pulse, server

    # Inject independent records and readers at the two sides of the
    # visibility join so a worker never has to race a real provider.
    program = (
        direct.program(1)
        .replace(
            "let settled = external + local_records;",
            """
struct WireRecord = {
    owner: Owner, request: WireRequest, operation: Text,
    answer: Text, success: int, since: Millis, expires: Millis
};

let probes = input "probe_records" : (Text, WireRecord);
let settled = external + local_records + (probes
    | map((r, (owner, (kind, name, key, target, update, delay), op, answer, ok, since, expires)) ->
        (r, Record { owner, request = (((), kind) branch Operation, name, key, target, update, delay),
            operation = op, outcome = (ok, answer inject Success, answer inject Refusal) select, since, expires })));
""",
        )
        .replace(
            "let awaited = by_resource |",
            """
let readers = input "probe_readers" : (Text, (Owner, int, int, Text, Text, int));
let awaited = by_resource + (readers | map((r, (o, pos, kind, target, v, tag)) ->
    let answer = ((tag, 1) eq, v inject Success, v inject Refusal) select in
    let evidence = (tag, answer inject Observed, v inject Applied) select in
    (r, ((o, ("fn", "")), pos, (((), kind) branch Operation, "fn", "", target, 0, 0),
         evidence inject Consumed)))) |""",
        )
    )
    program += (
        '\noutput "valid" = available | filter((_, (e, a)) -> (e, a inject Consumed) eq) | map(((_, p), _) -> (p, ()));'
    )

    async def run():
        a, b = ("fn", "a"), ("fn", "b")
        shared = ("", "")

        def record(r, kind, target, ok=1, op="op", end=0):
            return r, (a, (kind, "fn", "", target, 0, 0), op, "null", ok, 1, end)

        records = [
            record("buy", COMMIT, "x"),
            record("transfer", PROMOTE, "x"),
            record("deny", COMMIT, "x", 0),
            record("hold", MAINTAIN, "y", 0),
            record("obs", OBSERVE, "x", end=4),
        ]
        rows = [change for rec in records for change in pulse("probe_records", *rec, 2)]
        cases = [
            ("buy", b, MAINTAIN, "x", shared),
            ("transfer", b, COMMIT, "x", shared),
            ("deny", b, COMMIT, "x", shared),
            ("deny", a, MAINTAIN, "x", None),
            ("hold", a, MAINTAIN, "x", a),
            ("hold", a, MAINTAIN, "y", a),
            ("hold", b, MAINTAIN, "y", None),
            ("hold", b, MAINTAIN, "x", None),
            ("hold", a, COMMIT, "x", None),
            ("buy", a, COMMIT, "y", None),
            ("obs", a, OBSERVE, "x", a),
        ]
        for pos, (resource, owner, kind, target, _) in enumerate(cases):
            observed = int(kind == OBSERVE)
            rows.append(
                ("probe_readers", Update(resource, (owner, pos, kind, target, "null" if observed else "op", observed)))
            )
        async with server(program, (*direct.INPUTS, "probe_records", "probe_readers")) as db:
            await db.advance(pulse("probe_records", *record("hold", MAINTAIN, "x"), 1))
            await db.advance(rows)
            for pos, (resource, owner, kind, target, scope) in enumerate(cases):
                for check in (shared, owner):
                    hit = await db.peek("receipts", 2, (resource, target, kind, check))
                    assert bool(hit) == (scope == check), (resource, kind, target, scope, check)
                assert bool(await db.peek("valid", 2, pos)) == (scope is not None)
            await db.advance(
                [
                    *pulse("probe_records", *record("obs", OBSERVE, "x", op="fresh", end=5), 3),
                    *pulse("probe_records", *record("hold", MAINTAIN, "x", op="new"), 3),
                ]
            )
            assert await db.peek("valid", 3, 10)
            assert not await db.peek("valid", 3, 4)
            await db.advance(pulse("probe_records", *record("obs", OBSERVE, "x", 0, op="refusal"), 4))
            assert not await db.peek("valid", 4, 10)
            await db.advance(pulse("probe_records", *record("obs", OBSERVE, "x", op="again", end=6), 5))
            assert await db.peek("valid", 5, 10)
            await db.advance([], 6)
            assert not await db.peek("valid", 6, 10)

    asyncio.run(run())


def test_count_overlapping_purchase():
    """A late sample cannot clear a purchase settled after sampling began."""
    from mz_workflows_runtime.codec import Update
    from mz_workflows_runtime.server import pulse, server

    program = (
        direct.program(1)
        .replace(
            "let awaiting = unsettled + newly_due;",
            'let due = input "due" : (Partition, (int,int,Text,Text,int)); let awaiting = unsettled + newly_due + due;',
        )
        .replace(
            "let valid_reports = reports(",
            'let count_probe = input "counts" : (Partition,(int,int,int)); let valid_reports = count_probe + (reports(',
        )
        .replace("|- (k, (start, amount, end));", "|- (k, (start, amount, end)));")
        + """
output "corrections" = reconcile;
output "supply" = sampled;
"""
    )

    async def run():
        async with server(program, (*direct.INPUTS, "due", "counts")) as db:
            await db.advance(pulse("due", ("cap", "stock"), (2, 5, "count", "x", 10), 5), 5)
            for t, start, n in [(6, 4, 8), (7, 5, -1), (8, 5, 0)]:
                await db.advance(pulse("counts", ("cap", "stock"), (start, n, t + 10), t), t)
                assert await db.peek("corrections", t) == ([Update(("cap/stock", ""), -2)] if t == 8 else [])
                assert await db.peek("supply", t) == ([Update("cap/stock", 0)] if t == 8 else [])

    asyncio.run(run())


@pytest.mark.parametrize(
    "operation,usage,result,reason",
    [
        ("late", 1, '"West"', "wrong invocation"),
        ("op", 6, '"West"', "set aside"),
        ("op", -1, '"West"', "set aside"),
        ("op", 1, "7", "result"),
    ],
)
def test_an_invalid_reply_counts_as_no_answer(operation, usage, result, reason):
    async def run():
        app = App("meter")

        @app.observable()
        async def ask(zone: str) -> str:
            return zone

        effects = []

        async def emit(effect):
            effects.append(effect)

        engine = Engine(AsyncMock(), "session", 1, 30, emit)
        engine.sockets[1] = engine.slots[1] = Worker(1, 1, load(app.build_artifact()))
        command = ("op", ("quote", "A"), OBSERVE, "ask", "", '["West"]', "", "", "", 5)
        await engine.dispatch(3, {"service": [Update((1, 3), "r")]})
        await engine.dispatch(4, {"send": [Update((1, 3), command)]})
        answer = pb.Frame(
            id=operation, assignment=pb.AssignmentId(slot=1, epoch=3), outcome=pb.Outcome(result=result, usage=usage)
        )
        await engine.step(Received(1, answer.SerializeToString()))
        event = engine.replies.waiting[-1].event
        assert isinstance(event, Settlement) and isinstance(event.outcome, ProviderReply)
        assert event.outcome.success == NOTHING and reason in event.outcome.value
        # Only a frame that breaks the protocol costs the worker its connection.
        assert any(isinstance(effect, Close) for effect in effects) == (operation == "late")

    asyncio.run(run())
