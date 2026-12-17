"""Accounting authority is derived from deployment and the pinned driver."""

import asyncio

import pytest
from pydantic import BaseModel

from examples.workflows.trading.app import Trade, app as trading
from mz_workflows import App, Ctx, FinalPage, Until
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.evidence import final_values
from mz_workflows.sdk.worker import evaluate
from tests.protocol.relay import terminal


class Item(BaseModel):
    units: int
    price: int


def test_registered_credit_terms():
    app = App("inventory")
    source = app.view("app.stock", "sku", Item)
    stock = app.capacity(over=source, limit="units", price="price")
    with pytest.raises(ValueError, match="valuation"):
        app.capacity(over=source, limit="units")
    cash = app.capacity(over=source, limit="price")

    def transfer(row: Item):
        yield stock.consume("A", row.units)
        yield stock.credit("B", row.price)

    def mix(row: Item):
        yield stock.consume("A", row.units)
        yield cash.credit("B", row.units)

    async def send(ctx: Ctx, row: Item) -> str:
        return ctx.finalize("ok", otherwise="short")

    with pytest.raises(ValueError, match="single final"):
        app.workflow(over=source, allocation=transfer)
    with pytest.raises(ValueError, match="single final"):
        app.workflow(over=source, allocation=transfer, final=FinalPage(items="lines", key="id", limit=4))
    with pytest.raises(ValueError, match="integer price"):
        app.capacity(over=source, limit="price", price="missing")
    for policy in (transfer, mix):
        send.__name__ = policy.__name__
        fn = app.workflow(over=source, final=True, allocation=policy)(send)
        terms = app.requirements(fn, Item(units=4, price=5).model_dump_json())
        assert terms == (stock.consume("A", 4), stock.credit("B", 5) if policy is transfer else cash.credit("B", 4))

    fn = app.functions["transfer"]
    legs = app.requirements(fn, Item(units=4, price=4).model_dump_json())
    assert legs == (stock.consume("A", 4), stock.credit("B", 4))


def test_wire_alternatives():
    trade = Trade(symbol="X", quantity=3, price=20, ceiling=100, threshold=40, review_ms=4000)
    raw = trade.model_dump_json()
    job = pb.Invoke(owner="book:trade", fn="book", args=raw)

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    trace = terminal(trading, job).final
    assert trace.pending.source == "app.trade_resolutions"
    assert trace.pending.accept == "approved"
    assert trace.pending.release["expired"] == trade.receipt("expired").model_dump_json()
    assert trace.otherwise == trade.receipt("insufficient").model_dump_json()
    final_values(trading.functions[job.fn], trace, job.args)
    for invalid in ("app.limits", "app.next_requests", "unknown"):
        trace.pending.source = invalid
        with pytest.raises(ProtocolError, match="pending"):
            final_values(trading.functions[job.fn], trace, job.args)
    trace.pending.source = "app.trade_resolutions"
    for invalid in ("", "  ", "rejected"):
        trace.pending.accept = invalid
        with pytest.raises(ProtocolError, match="pending"):
            final_values(trading.functions[job.fn], trace, job.args)
    trace.pending.accept = "approved"
    trace.pending.release["expired"] = '"unknown"'
    with pytest.raises(ValueError):
        final_values(trading.functions[job.fn], trace, job.args)
    trace.ClearField("otherwise")
    with pytest.raises(ProtocolError, match="fallback"):
        final_values(trading.functions[job.fn], trace, job.args)


def test_plain_condition():
    app = App("delivery")
    items = app.view("app.items", "id", Item)

    class Status(BaseModel):
        outcome: str

    status = app.view("app.status", "id", Status)

    @app.workflow(over=items, reads=[status], final=True)
    async def review(ctx: Ctx, item: Item) -> str | None:
        return ctx.finalize(
            "received", pending=Until(status, accept="delivered", release={"lost": None, "returned": "closed"})
        )

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    job = pb.Invoke(owner="review:item", fn="review", args=Item(units=1, price=1).model_dump_json())
    trace = terminal(app, job).final
    assert trace.pending.source == "app.status"
    assert trace.pending.release["lost"] == "null"
    final_values(app.functions[job.fn], trace, job.args)
    trace.otherwise = "null"
    with pytest.raises(ProtocolError, match="fallback"):
        final_values(app.functions[job.fn], trace, job.args)


def test_condition_requires_authorized_view_and_distinct_labels():
    class Status(BaseModel):
        outcome: str

    app = App("shipping")
    items = app.view("app.items", "id", Item)
    statuses = app.view("app.statuses", "id", Status)
    private = app.view("app.private", "id", Status)
    foreign = App("other").view("app.statuses", "id", Status)

    @app.workflow(over=items, reads=[statuses, items], final=True)
    async def ship(ctx: Ctx, item: Item) -> str:
        return ctx.finalize("done", pending=condition)

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    job = pb.Invoke(owner="ship:item", fn="ship", args=Item(units=1, price=1).model_dump_json())
    for invalid in (
        Until(private, "yes", {}),
        Until(foreign, "yes", {}),
        Until(items, "yes", {}),
        Until(statuses, "yes", {"yes": "no"}),
        Until(statuses, "yes", {"": "no"}),
    ):
        condition = invalid
        with pytest.raises(ProtocolError, match="Until"):
            asyncio.run(evaluate(app, job, exchange))
