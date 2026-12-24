"""The final marker has no authority to choose keys or conceal inputs."""

import asyncio
import json

import pytest
from pydantic import BaseModel, field_validator

from mz_workflows import App, Ctx, Page, Proposal, ReadCtx
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.evidence import final_values
from tests.protocol.relay import Relay, terminal


class Item(BaseModel):
    id: str


class Orders(BaseModel):
    orders: list[Item]


def application(page=None, *, final=True):
    app = App("final")
    view = app.view("app.pages", "symbol", Orders)

    def review(ctx: ReadCtx, page: Orders) -> list[str]:
        return [order.id for order in page.orders]

    async def current(ctx: Ctx, page: Orders) -> list[str]:
        return [order.id for order in page.orders]

    current.__name__ = "review"
    fn = app.decision(over=view, uses=[view], page=page)(review) if final else app.workflow(over=view)(current)
    return app, fn


contract = Page(items="orders", key="id", limit=2)


def test_registration():
    assert len({app.fingerprint for app, _ in (application(), application(final=False), application(contract))}) == 3
    for page in (
        Page(items="missing", key="id", limit=1),
        Page(items="orders", key="missing", limit=1),
        Page(items="orders", key="id", limit=0),
    ):
        with pytest.raises(ValueError):
            application(page)
    app, review = application()
    view = app.views["app.pages"]

    def other(ctx, page: Orders) -> bool:
        return True

    with pytest.raises(ValueError, match="list result"):
        app.decision(over=view, page=contract)(other)
    app.decision(over=view, uses=[review])(other)
    live, producer = application(final=False)
    with pytest.raises(ValueError, match="direct view"):
        live.decision(over=live.views["app.pages"], uses=[producer])(other)

    @app.compute()
    async def helper(ctx) -> int:
        return 1

    with pytest.raises(ValueError, match="direct view"):
        app.decision(over=view, uses=[helper])
    other.__name__ = "another"
    with pytest.raises(ValueError, match="plain function"):
        app.workflow(over=view)(other)


def test_marker_and_evidence():
    app, _ = application()
    job = pb.Invoke(owner="review:X", fn="review", args='{"orders":[]}')
    relay = Relay(app, job)
    asyncio.run(relay.run())
    assert relay.values("item") == [(1, "[]")]
    ordinary, _ = application(final=False)
    assert not terminal(ordinary, job).HasField("final")
    for bad in (pb.End(result="[]"), pb.End(deadline_ms=7)):
        with pytest.raises(ProtocolError):
            asyncio.run(Relay(app, job).stream.batch(pb.Batch(first=1, facts=[pb.Fact(end=bad)])))
    with pytest.raises(ProtocolError):
        asyncio.run(Relay(ordinary, job).stream.batch(pb.Batch(first=1, facts=relay.facts)))

    @app.decision(over=app.views["app.pages"])
    def bare(ctx: ReadCtx, page: Orders) -> bool | Proposal[bool]:
        return Proposal(True) if page.orders else True

    for args in (job.args, '{"orders":[{"id":"x"}]}'):
        assert terminal(app, pb.Invoke(fn="bare", args=args)).final.result == "true"
    assert bare.result.json_schema() == {"type": "boolean"}


@pytest.mark.parametrize("values", [[], ["a", "b"]])
def test_result_arity(values):
    app, fn = application(contract)
    deployed = load(app.build_artifact())
    trace = pb.Final(result=json.dumps(values, separators=(",", ":")))
    with pytest.raises(ProtocolError, match="one final value"):
        final_values(deployed, deployed.functions[fn.name], trace, '{"orders":[{"id":"x"}]}')


def test_null_is_a_completed_value():
    app = App("void")
    view = app.view("app.requests", "id", Item)

    @app.decision(over=view)
    def close(ctx: ReadCtx, item: Item) -> Proposal[None]:
        return Proposal(None)

    deployed = load(app.build_artifact())
    job = pb.Invoke(owner="close:X", fn="close", args='{"id":"X"}')
    assert final_values(deployed, deployed.functions["close"], terminal(app, job).final, job.args) == ["null"]


# Materialize puts spaces into its JSON.
PAGE = '{"orders": [{"id": "x"}, {"id": "y"}]}'


def test_results_follow_the_page():
    app, fn = application(contract)
    deployed = load(app.build_artifact())
    final = terminal(app, pb.Invoke(fn=fn.name, owner="review:x", args=PAGE)).final
    assert final_values(deployed, deployed.functions[fn.name], final, PAGE) == ['"x"', '"y"']


def test_driver_decoder_cannot_reorder_page():
    called = []

    class Reordered(Orders):
        @field_validator("orders")
        @classmethod
        def reverse(cls, orders):
            return list(reversed(orders))

    app = App("order")
    view = app.view("app.pages", "id", Reordered)

    @app.decision(over=view, page=contract)
    def review(ctx: ReadCtx, page: Reordered) -> Proposal[list[str]]:
        called.append(page)
        return Proposal([item.id for item in page.orders])

    with pytest.raises(ProtocolError, match="driver changed final identities"):
        terminal(app, pb.Invoke(fn="review", owner="review:x", args=PAGE))
    assert not called
