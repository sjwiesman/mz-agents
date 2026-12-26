"""Delivery needs fresh authority. Settlement belongs to the original assignment."""

import asyncio
from datetime import timedelta

import pytest
from pydantic import BaseModel

from examples.sandbox import sandbox
from mz_workflows import App, Ctx, Live
from mz_workflows_runtime import engine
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

        deliver = engine.deliver

        async def delayed(*args):
            if not sent:
                paused.set()
                await release.wait()
            return await deliver(*args)

        monkeypatch.setattr(engine, "deliver", delayed)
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

        @app.observable(ttl=timedelta(milliseconds=800))
        async def ask(zone: str) -> int:
            calls.append(zone)
            return len(calls)

        @app.workflow(over=source, uses=[ask])
        async def count(ctx: Ctx, order: Order) -> int:
            return await ctx.call(ask, order.zone)

        async with sandbox(app, setup) as demo, asyncio.timeout(20):
            while not demo.rows("SELECT owner FROM workflow_outputs WHERE encoded='2'"):
                await asyncio.sleep(0.05)
            assert calls == ["West", "West"]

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
    from mz_workflows_runtime.codec import NONE, Update, optional, some
    from mz_workflows_runtime.inputs import Audience, Operation, Outcome, ReceiptKey
    from mz_workflows_runtime.server import pulse, server

    # Inject independent records and readers at the two sides of the
    # visibility join so a worker never has to race a real provider.
    program = (
        direct.program(1)
        .replace(
            "let settled = external + local_records;",
            """
let probes = input "probe_records" : (Text, Record);
let settled = external + local_records + probes;
""",
        )
        .replace(
            "let personal = awaited |",
            """
let readers = input "probe_readers" : (Text, (Owner, int, Operation, Text, Evidence));
let personal = awaited + (readers | map((r, (o, pos, kind, target, evidence)) ->
    (r, ((o, "fn" inject Root), pos, kind, target, evidence inject Consumed)))) |""",
        )
    )
    program += (
        '\noutput "valid" = available | filter((_, (e, a)) -> (e, a inject Consumed) eq) | map(((_, p), _) -> (p, ()));'
    )

    async def run():
        a, b = ("fn", "a"), ("fn", "b")
        shared, private = Audience.SHARED(), Audience.PRIVATE
        observe, maintain, commit = Operation.OBSERVE, Operation.MAINTAIN, Operation.COMMIT
        done, refused = Outcome.SUCCESS("null"), Outcome.REFUSAL("null")

        def record(r, kind, target, outcome=done, op="op", end=None):
            return r, (a, (kind(), "fn", "", some(target), 0, NONE, NONE), op, outcome, 1, optional(end))

        records = [
            record("buy", commit, "x"),
            record("transfer", Operation.PROMOTE, "x"),
            record("deny", commit, "x", refused),
            record("hold", maintain, "y", refused),
            record("obs", observe, "x", end=4),
        ]
        rows = [change for rec in records for change in pulse("probe_records", *rec, 2)]
        cases = [
            ("buy", b, maintain, "x", shared),
            ("transfer", b, commit, "x", shared),
            ("deny", b, commit, "x", shared),
            ("deny", a, maintain, "x", None),
            ("hold", a, maintain, "x", private(a)),
            ("hold", a, maintain, "y", private(a)),
            ("hold", b, maintain, "y", None),
            ("hold", b, maintain, "x", None),
            ("hold", a, commit, "x", None),
            ("buy", a, commit, "y", None),
            ("obs", a, observe, "x", private(a)),
        ]
        for pos, (resource, owner, kind, target, _) in enumerate(cases):
            evidence = direct.Evidence.OBSERVED(done) if kind is observe else direct.Evidence.APPLIED("op")
            rows.append(("probe_readers", Update(resource, (owner, pos, kind(), target, evidence))))
        async with server(program, (*direct.INPUTS, "probe_records", "probe_readers")) as db:
            await db.advance(pulse("probe_records", *record("hold", maintain, "x"), 1))
            await db.advance(rows)
            for pos, (resource, owner, kind, target, scope) in enumerate(cases):
                for check in (shared, private(owner)):
                    hit = await db.peek("receipts", 2, ReceiptKey(resource, target, kind(), check))
                    assert bool(hit) == (scope == check), (resource, kind, target, scope, check)
                assert bool(await db.peek("valid", 2, pos)) == (scope is not None)
            await db.advance(
                [
                    *pulse("probe_records", *record("obs", observe, "x", op="fresh", end=5), 3),
                    *pulse("probe_records", *record("hold", maintain, "x", op="new"), 3),
                ]
            )
            assert await db.peek("valid", 3, 10)
            assert not await db.peek("valid", 3, 4)
            await db.advance(pulse("probe_records", *record("obs", observe, "x", refused, op="refusal"), 4))
            assert not await db.peek("valid", 4, 10)
            await db.advance(pulse("probe_records", *record("obs", observe, "x", op="again", end=6), 5))
            assert await db.peek("valid", 5, 10)
            await db.advance([], 6)
            assert not await db.peek("valid", 6, 10)

    asyncio.run(run())


def test_count_overlapping_purchase():
    """A sample clears a purchase unless it failed or began before the settlement. It can find nothing."""
    from mz_workflows_runtime.codec import Update
    from mz_workflows_runtime.identities import Account, RuleFact
    from mz_workflows_runtime.inputs import CountResult
    from mz_workflows_runtime.server import pulse, server

    program = (
        direct.program(1)
        .replace(
            "let awaiting = unsettled + newly_due;",
            'let due = input "due" : (Partition, PendingDebit); let awaiting = unsettled + newly_due + due;',
        )
        .replace(
            "let valid_reports = reports(",
            'let count_probe = input "counts" : (Partition, (int, CountResult, int)); '
            "let valid_reports = count_probe + (reports(",
        )
        .replace("|- (k, (start, result, end));", "|- (k, (start, result, end)));")
        + """
output "corrections" = reconcile;
output "supply" = sampled;
"""
    )

    async def run():
        async with server(program, (*direct.INPUTS, "due", "counts")) as db:
            await db.advance(pulse("due", ("cap", "stock"), (2, 5, ("count", "x", 10)), 5), 5)
            for t, start, n in [
                (6, 4, CountResult.COUNTED(8)),
                (7, 5, CountResult.FAILED_COUNT()),
                (8, 5, CountResult.COUNTED(0)),
            ]:
                await db.advance(pulse("counts", ("cap", "stock"), (start, n, t + 10), t), t)
                debited = Account.POOL_USE(("cap", "stock")), RuleFact.UNIT()
                assert await db.peek("corrections", t) == ([Update(debited, -2)] if t == 8 else [])
                assert await db.peek("supply", t) == ([Update(("cap", "stock"), 0)] if t == 8 else [])

    asyncio.run(run())


async def settlement(operation: str, usage: int | None, limit: int | None):
    """Answer one observation through the provider adapter, and return what it hands to the pump."""
    from unittest.mock import AsyncMock

    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from mz_workflows_runtime.codec import NONE, optional, some
    from mz_workflows_runtime.deployment import load
    from mz_workflows_runtime.inputs import AssignmentId, Authorize, Command, Operation, Service, Slot

    app = App("meter")

    @app.observable()
    async def ask(zone: str) -> str:
        return zone

    socket = AsyncMock()
    outcome = pb.Outcome(result='"West"')
    if usage is not None:
        outcome.usage = usage
    socket.recv.return_value = pb.Frame(
        id=operation, assignment=pb.AssignmentId(slot=1, epoch=3), outcome=outcome
    ).SerializeToString()
    events = asyncio.Queue()
    job = Service(AssignmentId(1, 3))
    slot = Slot(1)
    call = asyncio.create_task(engine.deliver(socket, load(app.build_artifact()), events, job, slot))
    assert await events.get() == Authorize(job.id)
    kind, args = Operation.OBSERVE(), some('["West"]')
    slot.delivery.put_nowait(Command("op", ("quote", "A"), kind, "ask", "", args, NONE, NONE, NONE, optional(limit)))
    try:
        return await call
    finally:
        assert events.empty()


@pytest.mark.parametrize(
    "operation,usage,limit,error",
    [
        ("late", 1, 5, "wrong invocation"),
        ("op", 6, 5, "reservation"),
        ("op", 1, 0, "reservation"),
        ("op", -1, 5, "reservation"),
        ("op", -1, None, "reservation"),
    ],
)
def test_invalid_reply_cannot_settle(operation, usage, limit, error):
    from mz_workflows_contracts.protocol.session import ProtocolError

    with pytest.raises(ProtocolError, match=error):
        asyncio.run(settlement(operation, usage, limit))


@pytest.mark.parametrize("usage,limit", [(None, 5), (None, None), (0, 5), (5, 5), (0, 0), (0, None), (6, None)])
def test_a_reply_keeps_whether_usage_was_reported(usage, limit):
    from mz_workflows_runtime.codec import NONE, some
    from mz_workflows_runtime.inputs import Outcome, ProviderReply

    reported = NONE if usage is None else some(usage)
    assert asyncio.run(settlement("op", usage, limit)).outcome == ProviderReply(Outcome.SUCCESS('"West"'), reported)


@pytest.mark.parametrize(
    "reply,count",
    [
        ({"result": "0"}, 0),
        ({"result": "8"}, 8),
        ({"result": str(10**15)}, 10**15),
        ({"result": str(10**15 + 1)}, None),
        ({"result": "-1"}, None),
        ({"refusal": ""}, None),
    ],
)
def test_a_count_of_zero_differs_from_a_failed_one(reply, count):
    from unittest.mock import AsyncMock

    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from mz_workflows_runtime.codec import NONE, some
    from mz_workflows_runtime.deployment import load
    from mz_workflows_runtime.inputs import AssignmentId, Command, CountResult, Operation, Service, Settlement, Slot

    app = App("warehouse")

    @app.observable()
    async def free(part: str) -> int:
        return 0

    socket, job, slot = AsyncMock(), Service(AssignmentId(1, 3)), Slot(1)
    frame = pb.Frame(id="op", assignment=pb.AssignmentId(slot=1, epoch=3), outcome=pb.Outcome(**reply))
    socket.recv.return_value = frame.SerializeToString()
    # The engine asks in its own name, with the pool as the key and the part as the target.
    owner, kind = ("", "drives/West"), Operation.SAMPLE()
    slot.delivery.put_nowait(Command("op", owner, kind, "free", "drives", some("West"), NONE, NONE, NONE, NONE))
    found = asyncio.run(engine.deliver(socket, load(app.build_artifact()), asyncio.Queue(), job, slot))
    expected = CountResult.FAILED_COUNT() if count is None else CountResult.COUNTED(count)
    assert found == Settlement(job.id, expected)
