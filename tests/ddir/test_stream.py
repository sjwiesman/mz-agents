"""A partial, malformed or superseded invocation cannot publish any graph facts."""

import asyncio
from datetime import UTC, datetime

import pytest

from mz_workflows import App, Ctx, Stop
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.engine import INPUTS, PROGRAM
from mz_workflows_runtime.inputs import NodeInput
from mz_workflows_runtime.registration import registration
from mz_workflows_runtime.server import pulse, server
from tests.ddir.programs import serving
from tests.protocol.test_contract import Row

PROBE = (
    PROGRAM
    + """
output "pending_rows" = inbox | map((id, (i, _, _)) -> (id, i));
output "edges_at" = current_links | map((n, e : Edge) -> (n, e.position));
"""
)


async def rejected(relay):
    job = relay.job
    driver = relay.app.functions[job.fn].driver
    async with server(PROBE, INPUTS) as db:
        await db.advance(
            [
                *registration(relay.deployed, "test", 30),
                ("workers", Update(1, (relay.deployed.fingerprint, 1))),
                ("rows", Update((driver.name, job.owner[1]), job.args)),
            ]
        )
        assert await db.peek("evaluate", 1)
        await db.stage(relay.rows)
        await db.advance(pulse("finish", job.id, (1, len(relay.rows)), 2))
        assert await db.peek("invalid", 2) == [Update(1)]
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
            assert {r.key for r in await db.peek("invalid", 11)} == {1, 2}
            assert not await db.peek("live", 11)

    asyncio.run(run())


def example():
    rows = [
        ("link", "", (0, "1", 0, 0)),
        ("read", "1", (0, "prices", "West", "4", 0)),
        ("end", "1", (("price", '["West"]'), NodeInput("4", 0, 0), 1, 0)),
        ("link", "", (1, "1", 0, 0)),
        ("end", "", (("quote", ""), NodeInput("8", 0, 0), 2, 0)),
    ]
    return [(name, Update((1, 10), (i, h, v))) for i, (name, h, v) in enumerate(rows, 1)]


async def start(db):
    await db.advance(
        [
            ("bindings", Update("orders", ("quote", "@quote"))),
            *serving("quote", "price"),
            ("rows", Update(("orders", "A"), "1")),
            ("rows", Update(("prices", "West"), "4")),
        ],
        10,
    )
    assert await db.peek("evaluate", 10) == [Update((1, 10), (("quote", "A"), ("quote", "1")))]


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


@pytest.mark.parametrize("damage", ["duplicate", "hole", "cycle", "orphan", "wrong root", "forged", "read", "conflict"])
def test_bad_stream(damage):
    async def run():
        rows = example()
        match damage:
            case "duplicate":
                rows.append(rows[1])
            case "hole":
                rows.pop(1)
            case "cycle":
                rows[0] = ("link", Update((1, 10), (1, "", (0, "", 0, 0))))
            case "orphan":
                rows.append(("end", Update((1, 10), (6, "x", (("unused", "[]"), NodeInput("1", 0, 0), 0, 0)))))
            case "wrong root":
                rows[-1] = ("end", Update((1, 10), (5, "", (("other", ""), NodeInput("8", 0, 0), 2, 0))))
            case "forged":
                rows[3] = ("link", Update((1, 10), (4, "", (1, "fake", 0, 0))))
            case "read":
                rows[3] = ("reread", Update((1, 10), (4, "", (1, 0))))
            case "conflict":
                rows[3] = ("link", Update((1, 10), (4, "", (1, "2", 1, 0))))
                rows.insert(4, ("end", Update((1, 10), (5, "2", (("price", '["West"]'), NodeInput("5", 0, 0), 0, 0)))))
                rows[-1] = ("end", Update((1, 10), (6, "", (("quote", ""), NodeInput("8", 0, 0), 2, 0))))
        async with server(PROBE, INPUTS) as db:
            await start(db)
            await db.stage(rows)
            await db.advance(pulse("finish", (1, 10), (1, len(rows)), 12), 12)
            assert await db.peek("invalid", 12) == [Update(1)]
            assert not await db.peek("live", 12)
            assert not await db.peek("edges_at", 12)
            # Rejection releases the only slot. The retry comes after a second and gets a new read pin.
            assert not await db.peek("evaluate", 12)
            await db.advance([], 1011)
            assert not await db.peek("pending_rows", 1011)
            assert not await db.peek("evaluate", 1011)
            await db.advance([], 1012)
            assert await db.peek("evaluate", 1012) == [Update((1, 1012), (("quote", "A"), ("quote", "1")))]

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
        await rejected(relay)

    asyncio.run(run())


def test_saga_grants_stay_internal_and_reject_duplicate_resources():
    from mz_workflows import App, Saga
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import Relay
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
        [Update(key, ("op", 1, '"a"', ("purchase", "a")))] if key[-1] == ("purchase", "a") else []
    )
    asyncio.run(relay.run())
    asyncio.run(rejected(relay))


def test_reject_skipping_an_earned_inverse():
    from mz_workflows import App, Saga
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import Relay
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
    answers = iter([("a", 1, '"first"'), ("b", 1, '"second"'), ("c", 0, "refused"), None])

    def lookup(_, epoch, key):
        if key[-1] == relay.job.owner and (answer := next(answers)):
            return [Update(key, (*answer, relay.job.owner if answer[1] else ("", "")))]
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
        await rejected(relay)

    asyncio.run(run())


@pytest.mark.parametrize("outcome", [0, 2])
def test_a_pause_needs_an_unknown_outcome(outcome):
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import Relay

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
        [Update(key, ("op", outcome, "text", ("", "")))] if name == "receipts" and key[-1] == ("", "") else []
    )

    async def run():
        declare = pb.Declaration(kind="commit", action="take", payload='"one"')
        facts = [pb.Fact(declare=declare), pb.Fact(fetch=pb.Fetch(fn="purchase", effects=[1]))]
        await relay.exchange(pb.Batch(first=1, facts=facts))
        await relay.exchange(pb.Batch(first=3, facts=[pb.Fact(end=pb.End(paused=True))]))
        await relay.stream.finish(pb.Finish(count=3))
        if outcome == 0:
            await rejected(relay)
            return
        async with server(PROBE, INPUTS) as db:
            await db.advance(
                [
                    *registration(relay.deployed, "test", 30),
                    ("workers", Update(1, (relay.deployed.fingerprint, 1))),
                    ("rows", Update(("app.orders", "a"), '{"qty":1}')),
                ]
            )
            await db.stage(relay.rows)
            await db.advance(pulse("finish", relay.job.id, (1, len(relay.rows)), 2))
            assert not await db.peek("invalid", 2) and not await db.peek("live", 2)

    asyncio.run(run())


@pytest.mark.parametrize("fault", [None, "present", "blocked", "no read", "read before"])
def test_a_missing_row_needs_a_last_read_that_found_nothing(fault):
    """The call waits for the row and is listed until the row arrives. Then it runs again."""
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.relay import Relay

    app = App("missing")
    orders = app.view("app.orders", "id", Row)
    terms = app.view("app.terms", "id", Row)

    @app.workflow(over=orders, uses=[terms])
    async def price(ctx: Ctx, row: Row) -> int:
        return 1

    relay = Relay(app, pb.Invoke(fn="price", owner="price:a", args='{"qty":1}'))
    found = {"present": {"acme": (0, '{"qty":2}')}, "blocked": {"acme": (1, "")}}.get(fault, {"other": (0, "1")})
    relay.db.peek.side_effect = lambda name, epoch, key: (
        [Update(key, found[key[1]])] if name == "rows" and key[1] in found else []
    )

    def fetch(key):
        return pb.Fact(fetch=pb.Fetch(fn="price", source="app.terms", key=key))

    # The row of other exists, so a read of it after the missing one hides why the call stopped.
    keys = {"no read": [], "read before": ["acme", "other"]}.get(fault, ["acme"])

    async def run():
        facts = [*map(fetch, keys), pb.Fact(end=pb.End(missing=True))]
        for first, fact in enumerate(facts, 1):
            await relay.exchange(pb.Batch(first=first, facts=[fact]))
        await relay.stream.finish(pb.Finish(count=len(facts)))
        if fault:
            await rejected(relay)
            return
        async with server(PROBE, INPUTS) as db:
            await db.advance(
                [
                    *registration(relay.deployed, "test", 30),
                    ("workers", Update(1, (relay.deployed.fingerprint, 1))),
                    ("rows", Update(("app.orders", "a"), '{"qty":1}')),
                ]
            )
            await db.stage(relay.rows)
            await db.advance(pulse("finish", relay.job.id, (1, len(relay.rows)), 2))
            assert not await db.peek("invalid", 2) and not await db.peek("live", 2)
            [waits] = await db.peek("missing_rows", 2)
            assert waits == Update(("price:a", "price:"), (("price", "a"), "price", "", "app.terms", "acme", 2))
            # Nothing runs while the row is away.
            assert not await db.peek("evaluate", 2)
            await db.advance([("rows", Update(("app.terms", "acme"), '{"qty":2}'))])
            assert not await db.peek("missing_rows", 3)
            assert await db.peek("evaluate", 3)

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
                [
                    *registration(relay.deployed, "test", 30),
                    ("workers", Update(1, (relay.deployed.fingerprint, 1))),
                    ("rows", Update(("app.orders", "a"), job.args)),
                ]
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
            await db.advance(
                [
                    ("bindings", Update("orders", ("quote", "@quote"))),
                    ("rows", Update(driver, "4")),
                    *serving("quote"),
                    ("capabilities", Update((0, "hold"), (1, -1))),
                ]
            )
            await db.stage(
                [
                    ("intent", Update((1, 1), (1, "", (0, "stock", (1, "hold", "A", "4", 10), 0, "", 0)))),
                    ("end", Update((1, 1), (2, "", (("quote", ""), NodeInput("4", 0, 0), 1, 0)))),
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
            assert commands(3) == [("send", (1, 2), ("first", owner, 1, "hold", "A", "4", "", "", "", -1))]
            await db.advance([*done, *pulse("settlements", (1, 2), (1, "null", -1), 4)])
            await db.advance([], 14)
            assert await db.peek("service", 14) == [Update((1, 14), "stock")]
            await db.advance(pulse("authorize", (1, 14), "copy", 15))
            assert commands(15) == [("transfer", (1, 14), ())]
            assert not await db.peek("history", 15)
            await db.advance(pulse("service_done", (1, 14), (), 16))
            [row] = await db.peek("history", 16)
            assert isinstance(row.value, tuple) and row.value[:3] == ("copy", owner, "promote")

    asyncio.run(run())
