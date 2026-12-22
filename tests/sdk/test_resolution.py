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


def test_only_a_single_final_takes_rules():
    app = App("inventory")
    source = app.view("app.stock", "sku", Item, live=["units", "price"])
    stock = app.pool("stock", over=source, limit="units", price="price")
    drawers = app.pool("drawers", limit=3, reusable=True)

    def transfer(row: Item):
        yield stock.take("A", row.units)
        yield stock.add("B", row.price)

    async def send(ctx: Ctx, row: Item) -> str:
        return ctx.finalize("ok", otherwise="short")

    with pytest.raises(ValueError, match="single final"):
        app.workflow(over=source, rules=transfer)
    with pytest.raises(ValueError, match="single final"):
        app.workflow(over=source, rules=transfer, final=FinalPage(items="lines", key="id", limit=4))
    fn = app.workflow(over=source, final=True, rules=transfer)(send)
    raw = Item(units=4, price=5).model_dump_json()

    def moves(*review) -> list[tuple]:
        policy = app.decision_policy(fn, raw, *review)
        assert policy
        return sorted((t.event, t.name, t.units) for t in policy.terms if t.event and t.units and "/" in t.name)

    # Without a review the units move at the grant. With one they are held until a label lands.
    assert {(name, n) for event, name, n in moves() if event == "grant"} == {("stock/A", 4), ("stock/B", -5)}
    reviewed = moves("approved", ["rejected"])
    assert {("held", "stock/A", 4), ("held", "stock/B", -5)} <= set(reviewed)
    assert not any(event == "grant" for event, _, _ in reviewed)

    def rent(row: Item):
        yield drawers.take("A", 1)

    send.__name__ = "rent"
    leased = app.workflow(over=source, final=True, rules=rent)(send)
    with pytest.raises(ValueError):
        app.decision_policy(leased, raw)
    assert app.decision_policy(leased, raw, "approved", ["rejected"])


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
