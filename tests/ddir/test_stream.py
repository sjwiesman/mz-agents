"""A partial, malformed or superseded invocation cannot publish any graph facts."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from mz_workflows import App, Ctx, Stop
from mz_workflows_runtime.codec import NONE, Tagged, Update, optional, some
from mz_workflows_runtime.deployment import registration
from mz_workflows_runtime.engine import INPUTS, dispatch, program
from mz_workflows_runtime.identities import Account, RuleFact
from mz_workflows_runtime.inputs import (
    AssignmentId,
    CallEnd,
    Command,
    DeclarationInput,
    DeclarationSite,
    EndSite,
    Handle,
    Invocation,
    Operation,
    Outcome,
    ProviderReply,
    Question,
    Read,
    ReadResult,
    Reason,
    RuleInput,
    Settlement,
    Slot,
    changes,
)
from mz_workflows_runtime.server import pulse, server
from tests.protocol.test_contract import Row
from tests.rules import call_policy

PROBE = (
    program(1)
    + """
output "pending_rows" = inbox | map((id, (i, _, _)) -> (id, i));
output "edges_at" = current_links | map((n, e : Edge) -> (n, e.position));
"""
)


ROOT, CHILD = Handle.ROOT_HANDLE(), Handle.CHILD_HANDLE("1")
QUOTE, PRICE = Question.ROOT("quote"), Question.HELPER(("price", '["West"]'))


def reasons(rows):
    """The rules that a rejected reply broke, by ticket."""
    return {(row.key, Reason.of(row.value[0])) for row in rows}


async def rejected(relay, *expected):
    job = relay.job
    driver = relay.app.functions[job.fn].driver
    async with server(PROBE, INPUTS) as db:
        await db.advance(
            [
                *registration(relay.deployed),
                ("slots", Update(1)),
                ("rows", Update((driver.name, job.owner[1]), job.args)),
            ]
        )
        assert await db.peek("evaluate", 1)
        await db.stage(relay.rows)
        await db.advance(pulse("finish", job.id, (1, len(relay.rows)), 2))
        assert reasons(await db.peek("invalid", 2)) == {(1, reason) for reason in expected}
        assert not await db.peek("live", 2)
        assert not await db.peek("service", 2)
        assert not await db.peek("bindings", 2)
        await db.advance()
        assert not await db.peek("pending_rows", 3)


def test_duplicate_finish_does_not_double_publish():
    async def run():
        async with server(PROBE, INPUTS) as db:
            await start(db)
            await db.stage(example())
            await db.advance([*pulse("finish", (1, 10), (1, 5), 11), *pulse("finish", (1, 10), (2, 5), 11)])
            duplicate = Reason.DUPLICATE_FINISH
            assert reasons(await db.peek("invalid", 11)) == {(1, duplicate), (2, duplicate)}
            assert not await db.peek("live", 11)

    asyncio.run(run())


def example():
    rows = [
        ("link", ROOT, (0, "1", 0)),
        ("read", CHILD, Read(0, "prices", "West", ReadResult.PRESENT("4"))),
        ("end", CHILD, EndSite(PRICE, CallEnd.RETURNED("4"), 1)),
        ("link", ROOT, (1, "1", 0)),
        ("end", ROOT, EndSite(QUOTE, CallEnd.RETURNED("8"), 2)),
    ]
    return [(name, Update((1, 10), (i, h, v))) for i, (name, h, v) in enumerate(rows, 1)]


async def start(db):
    await db.advance(
        [
            ("bindings", Update("orders", ("quote", "@quote"))),
            ("slots", Update(1)),
            ("rows", Update(("orders", "A"), "1")),
            ("rows", Update(("prices", "West"), "4")),
        ],
        10,
    )
    assert await db.peek("evaluate", 10) == [Update((1, 10), (("quote", "A"), Invocation.RUN_WORKFLOW("1")))]


@pytest.mark.parametrize("split,edit", [(False, False), (True, False), (True, True)])
def test_atomic_finish(split, edit):
    async def run():
        async with server(PROBE, INPUTS) as db:
            await start(db)
            rows = example()
            if split:
                await db.stage(rows[:3])
                await db.advance([], 11)
                await db.stage(rows[3:])
                changes = [("rows", Update(("prices", "West"), "4", -1)), ("rows", Update(("prices", "West"), "5"))]
                await db.advance(changes if edit else [], 12)
                assert len(await db.peek("pending_rows", 12)) == 3
                for output in ("live", "reuse", "edges_at", "service", "evaluate"):
                    assert not await db.peek(output, 12)
            else:
                await db.advance([], 12)
                await db.stage(rows)
            await db.advance(pulse("finish", (1, 10), (4, 5), 13), 13)
            assert not await db.peek("invalid", 13)
            assert await db.peek("live", 13) == ([] if edit else [Update(("quote", "A"), "8")])
            assert {r.value for r in await db.peek("edges_at", 13)} == {0, 1}
            await db.advance(pulse("finish", (1, 10), (4, 5), 14), 14)
            assert not await db.peek("pending_rows", 14)
            assert not await db.peek("invalid", 14)

    asyncio.run(run())


@pytest.mark.parametrize(
    "damage, reason",
    [
        ("duplicate", Reason.DUPLICATE_FACT),
        ("hole", Reason.FACT_OUT_OF_RANGE),
        ("cycle", Reason.UNFINISHED_CALL),
        ("orphan", Reason.UNATTACHED_CALL),
        ("wrong root", Reason.WRONG_ROOT),
        ("forged", Reason.UNKNOWN_CALL),
        ("read", Reason.UNKNOWN_READ),
        ("conflict", Reason.CONFLICTING_ANSWERS),
    ],
)
def test_bad_stream(damage, reason):
    async def run():
        rows = example()
        match damage:
            case "duplicate":
                rows.append(rows[1])
            case "hole":
                rows.pop(1)
            case "cycle":
                rows[0] = ("link", Update((1, 10), (1, CHILD, (0, "1", 0))))
            case "orphan":
                unused = EndSite(Question.HELPER(("unused", "[]")), CallEnd.RETURNED("1"), 0)
                rows.append(("end", Update((1, 10), (6, Handle.CHILD_HANDLE("x"), unused))))
            case "wrong root":
                rows[-1] = (
                    "end",
                    Update((1, 10), (5, ROOT, EndSite(Question.ROOT("other"), CallEnd.RETURNED("8"), 2))),
                )
            case "forged":
                rows[3] = ("link", Update((1, 10), (4, ROOT, (1, "fake", 0))))
            case "read":
                rows[3] = ("reread", Update((1, 10), (4, ROOT, (1, 0))))
            case "conflict":
                rows[3] = ("link", Update((1, 10), (4, ROOT, (1, "2", 1))))
                other = EndSite(PRICE, CallEnd.RETURNED("5"), 0)
                rows.insert(4, ("end", Update((1, 10), (5, Handle.CHILD_HANDLE("2"), other))))
                rows[-1] = ("end", Update((1, 10), (6, ROOT, EndSite(QUOTE, CallEnd.RETURNED("8"), 2))))
        async with server(PROBE, INPUTS) as db:
            await start(db)
            await db.stage(rows)
            await db.advance(pulse("finish", (1, 10), (1, len(rows)), 12), 12)
            assert (1, reason) in reasons(await db.peek("invalid", 12))
            assert not await db.peek("live", 12)
            assert not await db.peek("edges_at", 12)
            # Rejection releases the only slot. The retry gets a new read pin.
            assert await db.peek("evaluate", 12) == [Update((1, 12), (("quote", "A"), Invocation.RUN_WORKFLOW("1")))]
            await db.advance()
            assert not await db.peek("pending_rows", 13)

    asyncio.run(run())


def test_blocked_final_cannot_supply_a_result():
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import Relay
    from tests.sdk.test_finalize import application

    app, _ = application()
    job = pb.Invoke(fn="review", owner="review:x", args='{"orders":[]}')

    async def run():
        relay = Relay(app, job)
        relay.db.peek.return_value = [Update(("app.pages", "x"), (1, ""))]
        await relay.stream.batch(
            pb.Batch(first=1, facts=[pb.Fact(fetch=pb.Fetch(fn=job.fn, source="app.pages", key="x"))])
        )
        await relay.stream.batch(pb.Batch(first=2, facts=[pb.Fact(end=pb.End(final=pb.Final(result="[]")))]))
        await relay.stream.finish(pb.Finish(count=2))
        relay.rows = relay.events.get_nowait().rows
        await rejected(relay, Reason.UNREPORTED_STOP)

    asyncio.run(run())


def test_saga_grants_stay_internal_and_reject_duplicate_resources():
    from mz_workflows import App, Saga
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import PRIVATE, Relay, receipt
    from tests.protocol.test_actions import Command

    app = App("permissions")
    commands = app.view("app.commands", "id", Command)

    @app.action(key="self")
    async def take(name: str) -> str:
        return name

    @take.undo
    async def release(receipt: str) -> None:
        pass

    @app.saga(over=commands, actions=[take])
    async def purchase(saga: Saga, command: Command) -> str:
        await saga.commit(take, command.name)
        return await saga.commit(take, command.name)

    inverse = next(action for action in purchase.committed if action.inverse_of)
    with pytest.raises(ValueError, match="requires a saga"):
        app.workflow(over=commands, commit=[inverse])

    async def wrong(saga: Saga, name: str) -> str:
        return await saga.commit(take, name)

    with pytest.raises(ValueError, match="driver model"):
        app.saga(over=commands, actions=[take])(wrong)

    job = pb.Invoke(fn=purchase.name, owner="purchase:a", args='{"name":"a"}')

    relay = Relay(app, job)
    with pytest.raises(ValueError, match="unearned compensation"):
        asyncio.run(Relay(app, job).exchange(pb.Batch(first=1, facts=[pb.Fact(compensate=1)])))
    with pytest.raises(ValueError, match="compensation reference"):
        forged = pb.Declaration(kind="commit", action=inverse.name, payload="{}")
        asyncio.run(Relay(app, job).exchange(pb.Batch(first=1, facts=[pb.Fact(declare=forged)])))
    relay.db.peek.side_effect = lambda _, epoch, key: (
        [Update(key, receipt(Outcome.SUCCESS('"a"'), key[-1].payload))] if key[-1] == PRIVATE(("purchase", "a")) else []
    )
    asyncio.run(relay.run())
    asyncio.run(rejected(relay, Reason.REPEATED_RESOURCE))


def test_reject_skipping_an_earned_inverse():
    from mz_workflows import App, Saga
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import PRIVATE, Relay, receipt
    from tests.protocol.test_actions import Command

    app = App("order")
    commands = app.view("app.commands", "id", Command)

    @app.action(key="self")
    async def take(name: str) -> str:
        return name

    @take.undo
    async def release(receipt: str) -> None:
        pass

    @app.saga(over=commands, actions=[take])
    async def purchase(saga: Saga, command: Command) -> str:
        await saga.commit(take, "first")
        await saga.commit(take, "second")
        return await saga.commit(take, "third")

    job = pb.Invoke(fn=purchase.name, owner="purchase:a", args='{"name":"a"}')
    relay = Relay(app, job)
    owner = relay.job.owner
    first, second = Outcome.SUCCESS('"first"'), Outcome.SUCCESS('"second"')
    refused = receipt(Outcome.REFUSAL("refused"), operation="c")
    answers = iter([receipt(first, owner, "a"), receipt(second, owner, "b"), refused, None])

    def lookup(_, epoch, key):
        if key[-1] == PRIVATE(owner) and (answer := next(answers)):
            return [Update(key, answer)]
        return []

    relay.db.peek.side_effect = lookup

    async def run():
        for ordinal, name in enumerate(("first", "second", "third")):
            ref = ordinal * 2 + 1
            declare = pb.Declaration(kind="commit", action="take", payload=f'"{name}"')
            fetch = pb.Fetch(fn="purchase", effects=[ref])
            await relay.exchange(pb.Batch(first=ref, facts=[pb.Fact(declare=declare), pb.Fact(fetch=fetch)]))
        # Both rights are authentic, but the second must be exercised first.
        fetch = pb.Fetch(fn="purchase", effects=[7])
        await relay.exchange(pb.Batch(first=7, facts=[pb.Fact(compensate=1), pb.Fact(fetch=fetch)]))
        await relay.exchange(pb.Batch(first=9, facts=[pb.Fact(end=pb.End(suspended=True))]))
        await relay.stream.finish(pb.Finish(count=9))
        relay.rows = relay.events.get_nowait().rows
        await rejected(relay, Reason.SKIPPED_REVERSAL)

    asyncio.run(run())


@pytest.mark.parametrize("outcome", [Outcome.REFUSAL, Outcome.UNFIT, Outcome.UNKNOWN])
def test_a_pause_needs_an_unknown_outcome(outcome):
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import SHARED, Relay, receipt

    app = App("pause")
    orders = app.view("app.orders", "id", Row)

    @app.action(key="self")
    async def take(name: str) -> str:
        return name

    @app.workflow(over=orders, commit=[take])
    async def purchase(ctx: Ctx, row: Row) -> str:
        return await ctx.commit(take, "one")

    relay = Relay(app, pb.Invoke(fn="purchase", owner="purchase:a", args='{"qty":1}'))
    relay.db.peek.side_effect = lambda name, epoch, key: (
        [Update(key, receipt(outcome("text")))] if name == "receipts" and key[-1] == SHARED else []
    )

    async def run():
        declare = pb.Declaration(kind="commit", action="take", payload='"one"')
        facts = [pb.Fact(declare=declare), pb.Fact(fetch=pb.Fetch(fn="purchase", effects=[1]))]
        await relay.exchange(pb.Batch(first=1, facts=facts))
        await relay.exchange(pb.Batch(first=3, facts=[pb.Fact(end=pb.End(paused=True))]))
        await relay.stream.finish(pb.Finish(count=3))
        relay.rows = relay.events.get_nowait().rows
        if outcome is not Outcome.UNKNOWN:
            await rejected(relay, Reason.PAUSE_WITHOUT_DOUBT)
            return
        async with server(PROBE, INPUTS) as db:
            await db.advance(
                [
                    *registration(relay.deployed),
                    ("slots", Update(1)),
                    ("rows", Update(("app.orders", "a"), '{"qty":1}')),
                ]
            )
            await db.stage(relay.rows)
            await db.advance(pulse("finish", relay.job.id, (1, len(relay.rows)), 2))
            assert not await db.peek("invalid", 2) and not await db.peek("live", 2)

    asyncio.run(run())


timer = App("timer")
timed_orders = timer.view("app.orders", "id", Row)


@timer.loop()
async def wait_in_step(ctx: Ctx, i: int, state: int, inputs: int) -> Stop[int]:
    await ctx.sleep_until(datetime.fromtimestamp(inputs / 1000, UTC))
    return Stop(state)


@timer.workflow(over=timed_orders, uses=[wait_in_step])
async def timed_quote(ctx: Ctx, row: Row) -> int:
    return await ctx.loop(wait_in_step, init=1, inputs=row.qty or 0)


def test_step_deadline_survives_staging():
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import Relay

    app = timer

    async def run():
        async with server(PROBE, INPUTS) as db:
            job = pb.Invoke(fn="timed_quote", owner="timed_quote:a", args='{"qty":50}')
            relay = Relay(app, job, db=db)
            await db.advance(
                [*registration(relay.deployed), ("slots", Update(1)), ("rows", Update(("app.orders", "a"), job.args))]
            )
            finish = await relay.run()
            await db.stage(relay.rows)
            await db.advance(pulse("finish", finish.id, (1, finish.count), 2))
            assert not await db.peek("invalid", 2)
            assert not await db.peek("evaluate", 2)
            await db.advance([], 60)
            [wake] = await db.peek("evaluate", 50)
            assert wake.key == (1, 50)

    asyncio.run(run())


@pytest.mark.parametrize("withdraw", [False, True])
def test_authorization_stream(withdraw):
    async def run():
        async with server(PROBE, INPUTS) as db:
            tails = {name: await db.tail(name) for name in ("send", "skip", "transfer")}
            driver = ("orders", "A")
            owner = ("quote", "A")
            request = DeclarationInput(Operation.MAINTAIN(), "hold", "A", "4", some(10))
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(driver, "4")),
                    ("slots", Update(1)),
                    ("actions", Update("hold", 1)),
                ]
            )
            await db.stage(
                [
                    ("intent", Update((1, 1), (1, ROOT, DeclarationSite(0, "stock", request)))),
                    ("end", Update((1, 1), (2, ROOT, EndSite(QUOTE, CallEnd.RETURNED("4"), 1)))),
                ]
            )
            await db.advance(pulse("finish", (1, 1), (1, 2), 2))
            assert await db.peek("service", 2) == [Update((1, 2), "stock")]
            changes = list(pulse("authorize", (1, 2), "first", 3))
            if withdraw:
                changes.append(("rows", Update(driver, "4", -1)))
            await db.advance(changes, 3)

            def commands(epoch):
                return [
                    (name, row.key, row.value)
                    for name, tail in tails.items()
                    for row in tail.drain(epoch)
                    if row.diff > 0
                ]

            done = list(pulse("service_done", (1, 2), (), 4))
            if withdraw:
                assert commands(3) == [("skip", (1, 2), ())]
                await db.advance(done)
                assert not await db.peek("history", 4)
                return
            assert commands(3) == [
                ("send", (1, 2), Command("first", owner, Operation.MAINTAIN(), "hold", "A", some("4"), *[NONE] * 4))
            ]
            await db.advance([*done, *pulse("settlements", (1, 2), ProviderReply(Outcome.SUCCESS("null"), NONE), 4)])
            await db.advance([], 14)
            assert await db.peek("service", 14) == [Update((1, 14), "stock")]
            await db.advance(pulse("authorize", (1, 14), "copy", 15))
            assert commands(15) == [("transfer", (1, 14), ())]
            assert not await db.peek("history", 15)
            await db.advance(pulse("service_done", (1, 14), (), 16))
            [row] = await db.peek("history", 16)
            assert isinstance(row.value, tuple) and row.value[:3] == ("copy", owner, "promote")

    asyncio.run(run())


@pytest.mark.parametrize("usage, charged", [(None, 5), (0, 0), (2, 2), (5, 5)])
def test_an_estimate_bounds_the_command_until_usage_replaces_it(usage, charged):
    """The bound leaves the installed program as an option, and the report comes back as one."""

    async def run():
        pool = App("usage").pool("tokens", limit=10, window=timedelta(milliseconds=20))
        policy = call_policy([pool.take("A", 5, estimate=True)])
        assert policy
        async with server(program(1), INPUTS) as db:
            sends = await db.tail("send")
            await db.advance(
                [
                    ("constants", Update(RuleFact.UNIT(), 1)),
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(("orders", "A"), "4")),
                    ("slots", Update(1)),
                    ("actions", Update("hold", 0)),
                ]
            )
            request = DeclarationInput(Operation.MAINTAIN(), "hold", "A", "4", NONE)
            rule = RuleInput.of("stock", Operation.MAINTAIN, "4", policy)
            await db.stage(
                [
                    ("intent", Update((1, 1), (1, ROOT, DeclarationSite(0, "stock", request)))),
                    ("rule", Update((1, 1), (2, ROOT, rule))),
                    ("end", Update((1, 1), (3, ROOT, EndSite(QUOTE, CallEnd.RETURNED("4"), 1)))),
                ]
            )
            await db.advance(pulse("finish", (1, 1), (1, 3), 2))
            assert await db.peek("service", 2) == [Update((1, 2), "stock")]
            await db.advance(pulse("authorize", (1, 2), "op", 3))
            slot = Slot(1, epoch=2)
            dispatch({1: slot}, 3, {"send": sends.drain(3)})
            command = slot.delivery.get_nowait()
            assert isinstance(command, Command) and command.limit == some(5)
            reply = ProviderReply(Outcome.SUCCESS("null"), optional(usage))
            await db.advance(changes(Settlement(AssignmentId(1, 2), reply), 1, 4))
            # A balance of zero has no row.
            key = ("used", Account.POOL_USE(("tokens", "A")))
            assert await db.peek("balances", 4, key) == ([Update(key, charged)] if charged else [])

    asyncio.run(run())


def test_a_command_without_an_option_is_refused():
    command = Command("op", ("quote", "A"), Operation.MAINTAIN(), "hold", "A", some("4"), *[NONE] * 4)
    invalid: list[Any] = [-1, 5, Tagged(2), some("5"), None]
    for limit in invalid:
        with pytest.raises(ValueError):
            dispatch({1: Slot(1, epoch=2)}, 3, {"send": [Update((1, 2), (*command[:-1], limit))]})
    slot = Slot(1, epoch=2)
    dispatch({1: slot}, 3, {"send": [Update((1, 2), tuple(command))]})
    assert slot.delivery.get_nowait() == command
