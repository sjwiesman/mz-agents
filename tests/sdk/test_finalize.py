"""The final marker has no authority to choose keys or conceal inputs."""

import asyncio
import json

import pytest
from pydantic import BaseModel, field_validator

from mz_workflows import App, Ctx, FinalPage
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import final_values
from tests.protocol.relay import Relay, terminal


class Item(BaseModel):
    id: str


class Page(BaseModel):
    orders: list[Item]


def application(final):
    app = App("final")
    view = app.view("app.pages", "symbol", Page)

    @app.workflow(over=view, reads=[view], final=final)
    async def review(ctx: Ctx, page: Page) -> list[str]:
        return ctx.finalize([order.id for order in page.orders])

    return app, review


contract = FinalPage(items="orders", key="id", limit=2)


def test_registration():
    assert len({application(final)[0].manifest for final in (True, False, contract)}) == 3
    for page in (
        FinalPage(items="missing", key="id", limit=1),
        FinalPage(items="orders", key="missing", limit=1),
        FinalPage(items="orders", key="id", limit=0),
    ):
        with pytest.raises(ValueError):
            application(page)
    app, review = application(True)
    view = app.views["app.pages"]

    async def other(ctx, page: Page) -> bool:
        return True

    with pytest.raises(ValueError, match="list result"):
        app.workflow(over=view, final=contract)(other)
    app.workflow(over=view, reads=[review], final=True)(other)
    live, producer = application(False)
    with pytest.raises(ValueError, match="direct view"):
        live.workflow(over=live.views["app.pages"], reads=[producer], final=True)(other)
    with pytest.raises(ValueError, match="direct view"):
        app.workflow(over=view, calls=[review], final=True)(other)


def test_marker_and_evidence():
    app, _ = application(True)
    job = pb.Invoke(owner="review:X", fn="review", args='{"orders":[]}')
    relay = Relay(app, job)
    asyncio.run(relay.run())
    assert relay.values("item") == [(1, "[]")]
    ordinary, _ = application(False)
    with pytest.raises(ProtocolError, match="final workflow"):
        terminal(ordinary, job)
    for bad in (pb.End(result="[]"), pb.End(deadline_ms=7)):
        with pytest.raises(ProtocolError):
            asyncio.run(Relay(app, job).stream.batch(pb.Batch(first=1, facts=[pb.Fact(end=bad)])))
    with pytest.raises(ProtocolError):
        asyncio.run(Relay(ordinary, job).stream.batch(pb.Batch(first=1, facts=relay.facts)))

    @app.workflow(over=app.views["app.pages"], final=True)
    async def bare(ctx: Ctx, page: Page) -> bool:
        return True

    with pytest.raises(ProtocolError, match=r"ctx\.finalize"):
        terminal(app, pb.Invoke(fn="bare", args=job.args))


@pytest.mark.parametrize("values", [[], ["a", "b"]])
def test_result_arity(values):
    app, fn = application(contract)
    job = pb.Invoke(fn=fn.name, owner="review:X", args='{"orders":[{"id":"x"}]}')
    trace = pb.Final(result=json.dumps(values, separators=(",", ":")))
    with pytest.raises(ProtocolError, match="one final value"):
        final_values(app.functions[job.fn], trace, job.args)


def test_null_is_a_completed_value():
    app = App("void")
    view = app.view("app.requests", "id", Item)

    @app.workflow(over=view, final=True)
    async def close(ctx: Ctx, item: Item) -> None:
        return ctx.finalize(None)

    async def exchange(_):
        raise AssertionError("unexpected fetch")

    job = pb.Invoke(owner="close:X", fn="close", args='{"id":"X"}')
    assert final_values(close, terminal(app, job).final, job.args) == ["null"]


def test_driver_decoder_cannot_reorder_page():
    class Reordered(Page):
        @field_validator("orders")
        @classmethod
        def reverse(cls, orders):
            return list(reversed(orders))

    app = App("order")
    view = app.view("app.pages", "id", Reordered)

    @app.workflow(over=view, final=contract)
    async def review(ctx: Ctx, page: Reordered) -> list[str]:
        return ctx.finalize([item.id for item in page.orders])

    job = pb.Invoke(fn="review", owner="review:x", args='{"orders":[{"id":"x"},{"id":"y"}]}')
    trace = pb.Final(result='["y","x"]')
    with pytest.raises(ProtocolError, match="driver changed final identities"):
        final_values(app.functions[job.fn], trace, job.args)
