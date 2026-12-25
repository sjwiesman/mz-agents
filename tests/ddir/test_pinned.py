"""A worker can finish its reads while the scalar source frontier is stationary."""

import asyncio
from dataclasses import replace
from datetime import timedelta

import pytest

from mz_workflows import App, Ctx, EffectFailed
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.codec import NONE, Update, optional, some
from mz_workflows_runtime.deployment import load, registration
from mz_workflows_runtime.engine import INPUTS, LOOKUPS, program
from mz_workflows_runtime.evidence import Policy
from mz_workflows_runtime.inputs import (
    Audience,
    Operation,
    Outcome,
    Question,
    Reason,
    ReceiptKey,
    UseResult,
    WaitGroup,
)
from mz_workflows_runtime.server import ServerError, pulse, server
from tests.ddir.programs import Evidence, Expectation
from tests.ddir.test_quote import Order, Rate
from tests.protocol.relay import Relay
from tests.rules import request

# Success and refusal records enter through the same visibility rules as
# provider replies. Their times can advance independently of the worker.
PROBE = (
    program(1).replace(
        "let settled = external + local_records;",
        """
let injected = input "inject_record" : (Text, Record);
let settled = external + local_records + injected;
""",
    )
    + """
output "dependencies" = wire_intents | map((_, (_, v : WireIntent)) -> (v.resource, v.expectation));
output "consumed" = wire_receipt_uses | map((_, (_, evidence)) -> (evidence, ()));
output "costs_at" = wire_rules | flatmap((_, (_, v : RuleInput)) -> (v.resource, v.policy.terms) cap_list)
    | flatmap((r, rule) -> (r, rule match (Tests (_ -> (0, 0)), Sizes (_ -> (0, 0)), Posts (p : PostingRule ->
        ((p.event, () inject WhileHeld) eq, p.units)))) enlist)
    | filter((_, (held, _)) -> held) | map((r, (_, units)) -> (r, units));
"""
)


def stored(operation, owner, kind, name, target, outcome, expires=None):
    """A Record of receipts.ddp for a request without a key, an update mode or timing of its own."""
    request = (kind(), name, "", some(target), 0, NONE, NONE)
    return owner, request, operation, outcome, 1, optional(expires)


def test_single_program_interleaved_reads():
    app = App("reads")
    orders = app.view("app.orders", "id", Order)
    rates = app.view("app.rates", "zone", Rate)

    @app.workflow(over=orders, uses=[rates])
    async def work(ctx: Ctx, order: Order) -> int:
        rate = ctx.read(rates, order.zone)
        assert rate
        return rate.price

    async def run():
        async with server(program(2), INPUTS) as db:
            key = ("app.rates", "west")
            await db.advance([*registration(load(app.build_artifact())), ("rows", Update(key, '{"price":4}'))], 10)
            await db.advance([("blocked_sources", Update("app.rates"))], 11)
            await db.advance(
                [
                    ("blocked_sources", Update("app.rates", (), -1)),
                    ("rows", Update(key, '{"price":4}', -1)),
                    ("rows", Update(key, '{"price":5}')),
                    ("rows", Update(("app.rates", "duplicate"), "1", 2)),
                    ("rows", Update(("app.rates", "null"), "null")),
                ],
                12,
            )

            async def read(pin, k):
                job = pb.Invoke(fn="work", owner="work:a", args='{"boxes":1,"zone":"west"}')
                relay = Relay(app, job, db=db, epoch=pin)
                fact = pb.Fact(fetch=pb.Fetch(fn="work", source="app.rates", key=k))
                response = await relay.exchange(pb.Batch(first=1, facts=[fact]))
                assert response
                return response.values

            assert await asyncio.gather(read(12, "west"), read(10, "west")) == [
                pb.Values(read_id=1, payload='{"price":5}'),
                pb.Values(read_id=1, payload='{"price":4}'),
            ]
            for pin, k in [(11, "west"), (11, "absent"), (12, "duplicate")]:
                assert await read(pin, k) == pb.Values(read_id=1, blocked=True)
            assert await read(12, "null") == pb.Values(read_id=1, payload="null")
            assert await read(12, "absent") == pb.Values(read_id=1)
            await db.request("\n".join(["open", *(f"trim mw::{name} 12" for name in LOOKUPS), "shut"]))
            with pytest.raises(ServerError, match="read floor"):
                await read(10, "west")
            assert (await read(12, "west")).payload == '{"price":5}'
            assert db.epoch == 12

    asyncio.run(run())


def resource(deployed, owner, target):
    """The resource that the runtime gives a purchase of this target."""
    declared = pb.Declaration(action="buy", kind="commit", payload=target)
    return Policy(deployed, owner).bind(deployed.functions["work"], declared).intent.resource


class Capture(Relay):
    values_sent: pb.Values

    async def exchange(self, batch):
        response = await super().exchange(batch)
        if response and response.HasField("values"):
            self.values_sent = response.values
        return response


@pytest.mark.parametrize("missing", [(), ("a",), ("obs",), ("a", "b", "obs")])
def test_mixed_wait_at_pin(missing):
    app = App("waits")
    orders = app.view("app.orders", "id", Order)
    cap = app.pool("lookup", limit=10, window=timedelta(seconds=1))

    @app.action(key="self")
    async def buy(name: str) -> str:
        return name

    @app.observable(rules=lambda zone: [cap.take("x", 1)])
    async def ask(zone: str) -> str:
        return zone

    @app.workflow(over=orders, uses=[ask], commit=[buy])
    async def work(ctx: Ctx, order: Order) -> str:
        a = ctx.commit(buy, "a")
        b = ctx.commit(buy, "b")
        obs = ctx.call(ask, order.zone)
        try:
            await ctx.all(b, obs, a, b, obs)
        except EffectFailed:
            return "declined"
        return "ok"

    job = pb.Invoke(fn="work", owner="work:1", args='{"boxes":1,"zone":"west"}')
    deployed = load(app.build_artifact())
    asked = pb.Query(name="ask", args='["west"]', rules=request(app, ask, "west"))
    q = Policy(deployed, job.owner).question(deployed.functions["work"], asked)
    resources = {k: resource(deployed, job.owner, f'"{k}"') for k in ("a", "b")}
    resources["obs"] = q.fingerprint
    records = {
        "a": stored("a", ("work", "other"), Operation.COMMIT, "buy", '"a"', Outcome.SUCCESS('"shared"')),
        "b": stored("b", ("work", "1"), Operation.COMMIT, "buy", '"b"', Outcome.REFUSAL("declined")),
        "obs": stored("obs", ("work", "1"), Operation.OBSERVE, "ask", q.args, Outcome.SUCCESS('"secret"'), 13),
    }

    async def run():
        async with server(PROBE, (*INPUTS, "inject_record")) as db:
            initial = [*registration(deployed), ("rows", Update(("app.orders", "1"), job.args)), ("slots", Update(1))]
            for name, record in records.items():
                if name not in missing:
                    initial.extend(pulse("inject_record", resources[name], record, 10))
            await db.advance(initial, 10)
            assert await db.peek("evaluate", 10)
            relay = Capture(app, job, epoch=10, db=db)
            await relay.run(batch_size=1)
            assert db.epoch == 10
            assert len(relay.values("use")) == (len(set(missing) & {"a", "b"}) if missing else 2)
            assert len(relay.values("observation")) == int(not missing or "obs" in missing)
            assert len(relay.values("hidden")) == (3 - len(missing) if missing else 0)
            if missing:
                assert "secret" not in repr(relay.rows) and "declined" not in repr(relay.rows)
            assert relay.facts[-1].end.suspended == bool(missing)
            if missing:
                assert relay.values_sent == pb.Values(answers=[pb.Answer(), pb.Answer()], observations=[pb.Answer()])
            else:
                assert relay.values_sent == pb.Values(
                    answers=[pb.Answer(refusal="declined"), pb.Answer(result='"shared"')],
                    observations=[pb.Answer(result='"secret"')],
                )
            # Some facts arrive before a late settlement, the rest at finish.
            await db.stage(relay.rows[:3])
            late = [change for name in missing for change in pulse("inject_record", resources[name], records[name], 12)]
            await db.advance(late, 12)
            assert not await db.peek("dependencies", 12)
            await db.stage(relay.rows[3:])
            await db.advance(pulse("finish", relay.job.id, (1, len(relay.rows)), 13), 13)
            assert not await db.peek("invalid", 13)
            deps = {row.key: row.value for row in await db.peek("dependencies", 13)}
            for name in ("a", "b"):
                assert deps[resources[name]] == (Expectation.WAITING() if name in missing else Expectation.DECLARED())
            assert {row.key for row in await db.peek("consumed", 13)} == (
                set() if missing else {Evidence.APPLIED("a"), Evidence.APPLIED("b")}
            )
            if missing and "obs" not in missing:
                assert q.fingerprint not in deps
                assert not await db.peek("costs_at", 13)
            else:
                seen = Expectation.CONSUMED(Evidence.OBSERVED(Outcome.SUCCESS('"secret"')))
                assert deps[q.fingerprint] == (Expectation.WAITING() if missing else seen)
                assert await db.peek("costs_at", 13) == [Update(q.fingerprint, 1)]
            # A late observation already expired at finish is still missing.
            if missing == ("obs",):
                assert await db.peek("service", 13) == [Update((1, 13), q.fingerprint)]
                assert not await db.peek("evaluate", 13)
            else:
                assert await db.peek("evaluate", 13)

    asyncio.run(run())


@pytest.mark.parametrize(
    "damage, reasons",
    [
        ("duplicate", {Reason.REPEATED_MEMBER}),
        ("truncated", {Reason.WRONG_GROUP_SIZE, Reason.MISPLACED_MEMBER, Reason.WORK_AFTER_WAIT}),
        ("outside", {Reason.MISPLACED_MEMBER, Reason.REPEATED_MEMBER}),
        ("continued", {Reason.WORK_AFTER_WAIT}),
        ("unknown", {Reason.UNKNOWN_DECLARATION, Reason.REPEATED_WAIT}),
        ("leak", {Reason.PARTIAL_ANSWER}),
        ("hidden", {Reason.NEEDLESS_HIDING, Reason.UNEXPLAINED_STOP}),
    ],
)
def test_invalid_group_never_publishes(damage, reasons):
    from tests.ddir.test_stream import rejected

    app = App("invalid")
    orders = app.view("app.orders", "id", Order)

    @app.action(key="self")
    async def buy(name: str) -> str:
        return name

    @app.workflow(over=orders, commit=[buy])
    async def work(ctx: Ctx, order: Order) -> str:
        await ctx.all(ctx.commit(buy, "a"), ctx.commit(buy, "b"))
        return "ok"

    async def run():
        job = pb.Invoke(fn="work", owner="work:1", args='{"boxes":1,"zone":"west"}')
        async with server(program(1), INPUTS) as db:
            await db.advance()
            relay = Relay(app, job, db=db)
            await relay.run()
        for i, (name, row) in enumerate(relay.rows):
            if name == "use":
                seq, h, (group, site) = row.value
                if damage == "duplicate":
                    site = site._replace(position=group.first)
                elif damage == "truncated":
                    group = WaitGroup(group.first, 3)
                elif damage == "outside":
                    site = site._replace(position=7)
                elif damage == "unknown":
                    site = site._replace(declaration=-1)
                elif damage == "leak" and site.position == group.first:
                    site = site._replace(result=UseResult.OBTAINED("hidden"))
                elif damage == "hidden":
                    relay.rows[i] = "hidden", replace(row, value=(seq, h, (group, site.position)))
                    continue
                relay.rows[i] = name, replace(row, value=(seq, h, (group, site)))
            if name == "end" and damage == "continued":
                seq, h, site = row.value
                relay.rows[i] = name, replace(row, value=(seq, h, site._replace(size=site.size + 1)))
        await rejected(relay, *reasons)

    asyncio.run(run())


def test_ambiguous_receipts_fail_before_disclosure():
    from unittest.mock import AsyncMock

    from mz_workflows_runtime.providers import Answer, receipt
    from mz_workflows_runtime.server import point

    async def run():
        db = AsyncMock()
        owner = ("work", "1")
        key = ReceiptKey("r", "t", Operation.COMMIT(), Audience.PRIVATE(owner))
        found = Answer("op", Outcome.SUCCESS("null"), some(owner))
        db.peek.return_value = [Update(key, found, 2)]
        with pytest.raises(ServerError, match="ambiguous"):
            await point(db, "receipts", 1, key)
        db.peek.side_effect = lambda name, pin, k: [Update(k, found)]
        with pytest.raises(ProtocolError, match="ambiguous"):
            await receipt(db, 1, key)

    asyncio.run(run())


def test_only_the_acquiring_saga_gets_a_grant():
    from mz_workflows import Saga
    from mz_workflows_runtime.providers import receipt

    app = App("saga")
    orders = app.view("app.orders", "id", Order)

    @app.action(key="self")
    async def buy(name: str) -> str:
        return name

    @buy.undo
    async def release(receipt: str) -> None:
        pass

    @app.saga(over=orders, actions=[buy])
    async def work(saga: Saga, order: Order) -> str:
        return await saga.commit(buy, "a")

    async def run():
        owner = ("work", "1")
        other = ("work", "2")
        target = '"a"'
        deployed = load(app.build_artifact())
        bought = resource(deployed, ":".join(owner), target)
        async with server(PROBE, (*INPUTS, "inject_record")) as db:
            initial = list(registration(deployed))
            done, declined = Outcome.SUCCESS('"a"'), Outcome.REFUSAL('"a"')
            for r, name, outcome in [
                (bought, "buy", done),
                ("reversal", "buy$compensate", done),
                ("declined", "buy", declined),
            ]:
                record = stored(r, owner, Operation.COMMIT, name, target, outcome)
                initial.extend(pulse("inject_record", r, record, 10))
            await db.advance(initial, 10)
            for who in (owner, other):
                job = pb.Invoke(fn="work", owner=":".join(who), args='{"boxes":1,"zone":"west"}')
                relay = Capture(app, job, epoch=10, db=db)
                await relay.run()
                [answer] = relay.values_sent.answers
                assert answer.result == target and answer.acquired == (who == owner)
            for r in ("reversal", "declined"):
                key = ReceiptKey(r, target, Operation.COMMIT(), Audience.PRIVATE(owner))
                result = await receipt(db, 10, key)
                assert result and result.acquired_by == NONE
            assert db.epoch == 10

    asyncio.run(run())


@pytest.mark.parametrize("warm", [False, True])
def test_step_and_reactive_call_at_stalled_pin(warm):
    app = App("steps")
    orders = app.view("app.orders", "id", Order)
    rates = app.view("app.rates", "zone", Rate)

    @app.compute(uses=[rates])
    async def rate(ctx: Ctx, zone: str) -> int:
        found = ctx.read(rates, zone)
        assert found
        return found.price

    @app.workflow(over=orders, uses=[rate])
    async def work(ctx: Ctx, order: Order) -> int:
        if not order.boxes:
            return await ctx.call(rate, order.zone)
        return await ctx.freeze(rate, order.zone) + await ctx.call(rate, order.zone)

    job = pb.Invoke(fn="work", owner="work:1", args='{"boxes":1,"zone":"west"}')

    async def run():
        async with server(program(1), INPUTS) as db:
            rate_row = ("rows", Update(("app.rates", "west"), '{"price":4}'))
            initial = [*registration(load(app.build_artifact())), ("slots", Update(1)), rate_row]
            driver = ("app.orders", "1")
            if warm:
                earlier = pb.Invoke(fn=job.fn, owner=job.owner, args='{"boxes":0,"zone":"west"}')
                await db.advance([*initial, ("rows", Update(driver, earlier.args))], 8)
                first = Relay(app, earlier, epoch=8, db=db)
                await first.run()
                await db.stage(first.rows)
                await db.advance(pulse("finish", first.job.id, (1, len(first.rows)), 9), 9)
                initial = [("rows", Update(driver, earlier.args, -1))]
            await db.advance([*initial, ("rows", Update(driver, job.args))], 10)
            assert await db.peek("evaluate", 10)
            relay = Relay(app, job, epoch=10, db=db)
            await relay.run()
            assert relay.facts[-1].end.step and db.epoch == 10
            assert bool(relay.values("hit")) == warm
            await db.stage(relay.rows)
            await db.advance(pulse("finish", relay.job.id, (1, len(relay.rows)), 11), 11)
            assert await db.peek("evaluate", 11)
            key = (("work", "1"), Question.HELPER(("rate", '["west"]')))
            assert await db.peek("steps", 11, key) == [Update(key, (1, "4"))]
            await db.advance(
                [
                    ("rows", Update(("app.rates", "west"), '{"price":4}', -1)),
                    ("rows", Update(("app.rates", "west"), '{"price":9}')),
                ],
                12,
            )
            assert not await db.peek("reuse", 12, key)
            assert await db.peek("steps", 12, key) == [Update(key, (1, "4"))]
            for pin, expected in [(12, "13"), (11, "8")]:
                relay = Relay(app, job, epoch=pin, db=db)
                await relay.run()
                assert relay.facts[-1].end.result == expected
                assert db.epoch == 12

    asyncio.run(run())
