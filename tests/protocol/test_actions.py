"""Lifecycle capabilities and compensation evidence on the worker protocol."""

import asyncio
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Ctx, EffectFailed, EffectUnknown, Saga
from mz_workflows.sdk.worker import evaluate, inquire, perform
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.evidence import Policy
from mz_workflows_runtime.identities import Account
from mz_workflows_runtime.inputs import Outcome, UseResult
from mz_workflows_runtime.rules import PostingEvent
from tests.protocol.relay import PRIVATE, SHARED, Relay, receipt

HELD = PostingEvent.WHILE_HELD()


class Command(BaseModel):
    name: str


def test_grants_and_handler_types():
    app = App("grants")
    commands = app.view("app.commands", "id", Command)

    @app.action(key="self")
    async def provision(name: str) -> int:
        return len(name)

    async def root(ctx: Ctx, command: Command) -> int:
        return await ctx.maintain(provision, command.name, promote_after=timedelta(days=90))

    with pytest.raises(ValueError, match="undo"):
        app.workflow(over=commands, maintain=[provision])(root)
    with pytest.raises(ValueError, match="compensation"):
        app.saga(over=commands, actions=[provision])

    async def wrong(receipt: str) -> None:
        pass

    with pytest.raises(ValueError, match="signature"):
        provision.undo(wrong)
    with pytest.raises(ValueError, match="signature"):
        provision.update(wrong)

    @provision.undo
    async def remove(receipt: int) -> None:
        pass

    with pytest.raises(ValueError, match="duplicate"):
        provision.undo(remove)

    app.workflow(over=commands, maintain=[provision])(root)
    job = pb.Invoke(fn="root", owner="root:a", args='{"name":"a"}')
    deployed = load(app.build_artifact())
    fn, policy = deployed.functions["root"], Policy(deployed, job.owner)
    with pytest.raises(ProtocolError, match="lifecycle"):
        policy.bind(fn, pb.Declaration(action="provision", kind="commit", payload='"a"'))
    with pytest.raises(ProtocolError, match="promotion"):
        policy.bind(fn, pb.Declaration(action="provision", kind="maintain", payload='"a"', promote_after_ms=1))

    async def unexpected(request):
        raise AssertionError(request)

    with pytest.raises(ProtocolError, match="commit authority"):
        asyncio.run(evaluate(app, job, unexpected))


def test_lifecycle_bound_receipt():
    app = App("grants")
    commands = app.view("app.commands", "id", Command)

    @app.action(key="self")
    async def provision(name: str) -> int:
        return len(name)

    @provision.undo
    async def remove(receipt: int) -> None:
        pass

    @app.workflow(over=commands, maintain=[provision], commit=[provision])
    async def root(ctx: Ctx, command: Command) -> int:
        return await ctx.maintain(provision, command.name, promote_after=timedelta(microseconds=1))

    job = pb.Invoke(fn="root", owner="root:a", args='{"name":"a"}')
    relay = Relay(app, job)
    relay.db.peek.side_effect = lambda _, epoch, key: (
        [Update(key, receipt(Outcome.SUCCESS("1")))] if key[-1] == PRIVATE(("root", "a")) else []
    )
    asyncio.run(relay.run())
    declaration, fetch, end = relay.facts
    assert declaration.declare.promote_after_ms == 1
    assert list(fetch.fetch.effects) == [1] and end.end.result == "1"
    assert relay.values("use") == [((1, 1), (1, 0, UseResult.OBTAINED("op")))]
    assert len(relay.values("intent")) == 1
    # Only the engine adopts a hold at once. A worker always names a positive delay.
    policy = Policy(relay.deployed, "root:a")
    for delay in (0, -1):
        early = pb.Declaration(action="provision", kind="maintain", payload='"a"', promote_after_ms=delay)
        with pytest.raises(ProtocolError, match="promotion"):
            policy.bind(relay.deployed.functions["root"], early)
    with pytest.raises(ProtocolError, match="unknown declaration"):
        asyncio.run(Relay(app, job).exchange(pb.Batch(first=1, facts=[fetch])))


def test_saga_provenance_and_refusal():
    app = App("commands")
    commands = app.view("app.commands", "id", Command)
    calls = []
    shared = app.pool("shared", limit=10, window=timedelta(seconds=1))
    quoted = []

    def rules(name: str):
        quoted.append(name)
        yield shared.take(name, len(name))

    @app.action(key="self", rules=rules)
    async def provision(name: str) -> int:
        return len(name)

    @provision.compensate
    async def cancel(ctx: ActionCtx, receipt: int) -> None:
        calls.append((ctx, receipt))

    @app.saga(over=commands, actions=[provision])
    async def onboard(saga: Saga, command: Command) -> int:
        first = await saga.commit(provision, command.name)
        return await saga.commit(provision, str(first))

    job = pb.Invoke(fn="onboard", owner="onboard:a", args='{"name":"abc"}')
    relay = Relay(app, job)
    responses = iter(
        [
            receipt(Outcome.SUCCESS("3"), ("onboard", "a"), "a"),
            receipt(Outcome.REFUSAL("unavailable"), operation="b"),
            None,
        ]
    )

    def lookup(name, epoch, key):
        if key[-1] == SHARED:
            return []
        value = next(responses)
        return [Update(key, value)] if value else []

    relay.db.peek.side_effect = lookup
    asyncio.run(relay.run())
    assert relay.facts[-1].end.suspended
    assert [f.compensate for f in relay.facts if f.HasField("compensate")] == [1]
    inverse = relay.values("intent")[-1].request
    assert relay.values("reverse") == [(4, 0)]
    # The inverse is charged for the original target, on a balance the forward actions never touch.
    held = [(t.account, t.units) for v in relay.values("rule") for t in v.policy.postings if t.event == HELD]
    forward, undo = Account.POOL_USE, Account.UNDO_USE
    assert held == [(forward(("shared", "abc")), 3), (forward(("shared", "3")), 1), (undo(("shared", "abc")), 3)]
    # The compensation carries no rules, and nothing evaluates the policy again for it.
    assert quoted == ["abc", "3"]
    request = pb.Act(operation="undo", owner=job.owner, key="a", action=inverse.name, target=inverse.target)
    assert asyncio.run(perform(app, pb.Frame(act=request))).result == "null"
    assert calls == [(ActionCtx("undo", job.owner, "abc"), 3)]


def test_body_exception_does_not_start_compensation():
    app = App("commands")
    commands = app.view("app.commands", "id", Command)

    @app.action(key="self")
    async def reserve(name: str) -> str:
        return name

    @reserve.undo
    async def release(receipt: str) -> None:
        pass

    @app.saga(over=commands, actions=[reserve])
    async def checkout(saga: Saga, command: Command) -> str:
        await saga.commit(reserve, command.name)
        raise EffectFailed("application exception")

    job = pb.Invoke(fn="checkout", owner="checkout:a", args='{"name":"a"}')

    async def exchange(request):
        assert request.facts[0].declare.action == "reserve"
        return pb.Frame(values=pb.Values(answers=[pb.Answer(result='"a"', acquired=True)]))

    with pytest.raises(EffectFailed, match="application exception"):
        asyncio.run(evaluate(app, job, exchange))


def test_what_a_handler_can_say_about_an_outcome():
    app = App("outcomes")
    said: list = []

    @app.action(key="self", timeout=timedelta(milliseconds=20))
    async def book(load: str) -> str:
        return await said.pop()()

    @book.lookup(every=timedelta(seconds=1))
    async def find(ctx: ActionCtx, load: str) -> str:
        assert (ctx.id, ctx.key, load) == ("op", "L1", "L1")
        return await said.pop()()

    act = pb.Act(owner="ship:L1", action="book", key="L1", operation="op", target='"L1"')

    async def says(value):
        if isinstance(value, Exception):
            raise value
        return value

    for value, expected in (
        ("truck", pb.Outcome(result='"truck"')),
        (EffectFailed("full"), pb.Outcome(refusal="full")),
        (EffectUnknown("ask later"), pb.Outcome(unknown="ask later")),
        (ConnectionError("secret"), pb.Outcome(unknown="the provider failed")),
        (7, pb.Outcome(unknown="the receipt was invalid")),
    ):
        said[:] = [lambda value=value: says(value)] * 2
        assert asyncio.run(perform(app, pb.Frame(act=act))) == expected
        assert asyncio.run(inquire(app, pb.Frame(inquire=act))) == expected
    said[:] = [lambda: asyncio.sleep(5)] * 2
    assert asyncio.run(perform(app, pb.Frame(act=act))).unknown == "no answer within 0.02 seconds"
    assert asyncio.run(inquire(app, pb.Frame(inquire=act))).unknown == "no answer within 0.02 seconds"


@pytest.mark.parametrize("caught", [False, True])
def test_a_workflow_pauses_on_an_unknown_outcome_it_does_not_catch(caught):
    app = App("pause")
    source = app.view("app.commands", "id", Command)

    @app.action(key="self")
    async def book(load: str) -> str:
        return load

    @app.workflow(over=source, commit=[book])
    async def ship(ctx: Ctx, row: Command) -> str:
        try:
            return await ctx.commit(book, "L1")
        except EffectFailed:
            return "tried another"
        except EffectUnknown as exc:
            if caught:
                return str(exc)
            raise

    relay = Relay(app, pb.Invoke(fn="ship", owner="ship:a", args='{"name":"a"}'))
    relay.db.peek.side_effect = lambda name, epoch, key: (
        [Update(key, receipt(Outcome.UNKNOWN("timed out")))] if name == "receipts" and key[-1] == SHARED else []
    )
    asyncio.run(relay.run())
    end = relay.facts[-1].end
    assert (end.paused, end.result) == ((False, '"timed out"') if caught else (True, ""))


def test_an_unknown_outcome_of_nothing_is_a_mistake():
    app = App("mistake")
    source = app.view("app.commands", "id", Command)

    @app.workflow(over=source)
    async def ship(ctx: Ctx, row: Command) -> str:
        raise EffectUnknown("nothing was asked")

    with pytest.raises(EffectUnknown):
        asyncio.run(Relay(app, pb.Invoke(fn="ship", owner="ship:a", args='{"name":"a"}')).run())
