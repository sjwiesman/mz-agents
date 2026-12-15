"""Lifecycle capabilities and compensation evidence on the worker protocol."""

import asyncio
import json
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import ActionCtx, App, Budget, Ctx, EffectFailed, Saga
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.worker import evaluate, perform


class Command(BaseModel):
    name: str


def test_grants_and_handler_types():
    app = App("grants")
    commands = app.view("app.commands", "id", Command)

    @app.action(key=str)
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

    fn = app.workflow(over=commands, maintain=[provision])(root)
    job = pb.Invoke(fn="root", owner="root:a", args='{"name":"a"}')
    ledger = Ledger(app, job)
    with pytest.raises(ProtocolError, match="lifecycle"):
        ledger.bind(fn, pb.Declaration(action="provision", kind="commit", payload='"a"'))
    with pytest.raises(ProtocolError, match="promotion"):
        ledger.bind(fn, pb.Declaration(action="provision", kind="maintain", payload='"a"', promote_after_ms=1))

    async def unexpected(request):
        raise AssertionError(request)

    with pytest.raises(ProtocolError, match="commit authority"):
        asyncio.run(evaluate(app, job, unexpected))


def test_lifecycle_bound_receipt():
    app = App("grants")
    commands = app.view("app.commands", "id", Command)

    @app.action(key=str)
    async def provision(name: str) -> int:
        return len(name)

    @provision.undo
    async def remove(receipt: int) -> None:
        pass

    @app.workflow(over=commands, maintain=[provision], commit=[provision])
    async def root(ctx: Ctx, command: Command) -> int:
        return await ctx.maintain(provision, command.name, promote_after=timedelta(microseconds=1))

    job = pb.Invoke(fn="root", owner="root:a", args='{"name":"a"}')
    ledger = Ledger(app, job)

    async def exchange(request):
        [d] = request.effects
        assert d.promote_after_ms == 1
        return pb.Frame(values=pb.Values(answers=[ledger.answer(d, ("op", "1", None, None))]))

    trace = asyncio.run(evaluate(app, job, exchange))
    assert ledger.verify(trace)[0].declarations[0].promote_ms == 1
    declaration = trace.nodes[0].slots[0].declare
    declaration.ClearField("promote_after_ms")
    declaration.kind = "commit"
    with pytest.raises(ProtocolError, match="mismatched"):
        ledger.verify(trace)


def test_saga_provenance_and_refusal():
    app = App("commands")
    commands = app.view("app.commands", "id", Command)
    calls = []
    capacity = Budget("shared", 10, 1000, partition=lambda owner, target: f"{owner}/{target}", units=len)

    @app.action(key=str, calls=capacity, budget=capacity)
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
    ledger = Ledger(app, job)
    answers = iter([("a", "3", None, job.owner), ("b", None, "unavailable", None), None])

    async def exchange(request):
        [d] = request.effects
        ledger.bind(onboard, d)
        return pb.Frame(values=pb.Values(answers=[ledger.answer(d, next(answers))]))

    trace = asyncio.run(evaluate(app, job, exchange))
    proof = ledger.verify(trace)[0]
    assert proof.result is None
    inverse = proof.declarations[-1]
    assert inverse.awaited and inverse.key == "a"
    quote = ("shared", "onboard:a/abc", 3)
    assert proof.declarations[0].quotes == {"provider": quote, "business": quote}
    assert all(d.promote_ms is None for d in proof.declarations)
    assert inverse.quotes == {"provider": quote}
    request = pb.Act(operation="undo", owner=job.owner, key=inverse.key, action=inverse.action, target=inverse.payload)
    assert asyncio.run(perform(app, pb.Frame(act=request))).result == "null"
    assert calls == [(ActionCtx("undo", job.owner, "abc"), 3)]
    forged = trace.nodes[0].slots[-1].declare
    forged.payload = forged.payload.replace('"receipt":"3"', '"receipt":"4"')
    assert json.loads(forged.payload)["receipt"] == "4"
    with pytest.raises(ProtocolError, match="unearned"):
        ledger.verify(trace)


def test_body_exception_does_not_start_compensation():
    app = App("commands")
    commands = app.view("app.commands", "id", Command)

    @app.action(key=str)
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
        assert request.effects[0].action == "reserve"
        return pb.Frame(values=pb.Values(answers=[pb.Answer(handle="a", result='"a"', acquired_operation="1")]))

    with pytest.raises(EffectFailed, match="application exception"):
        asyncio.run(evaluate(app, job, exchange))


def test_saga_grants_stay_internal_and_reject_duplicate_resources():
    app = App("permissions")
    commands = app.view("app.commands", "id", Command)

    @app.action(key=str)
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
    ledger = Ledger(app, job)

    async def exchange(request):
        [declaration] = request.effects
        answer = ledger.answer(declaration, ("op", '"a"', None, job.owner))
        return pb.Frame(values=pb.Values(answers=[answer]))

    trace = asyncio.run(evaluate(app, job, exchange))
    with pytest.raises(ProtocolError, match="duplicate resource"):
        ledger.verify(trace)
