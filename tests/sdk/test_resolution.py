"""Accounting authority is derived from deployment and the pinned driver."""

import asyncio

import pytest
from pydantic import BaseModel

from examples.workflows.trading.app import Trade, app as trading
from mz_workflows import App, Ctx, FinalPage, Until
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.accounting import changes
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.worker import evaluate


class Item(BaseModel):
    units: int
    price: int


def test_credits_are_backed():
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
        with pytest.raises(ValueError, match="unbacked"):
            changes(app, fn, Item(units=4, price=5).model_dump_json())

    fn = app.functions["transfer"]
    legs = changes(app, fn, Item(units=4, price=4).model_dump_json())
    # Quotas and ceilings are both in units. The same quote works at any
    # price once Materialize computes how many units fit.
    assert legs[stock.prefix + "A"].quote(6, True) == (4, 6)
    assert legs[stock.prefix + "B"].quote(6, True) == (0, None)
    assert legs[stock.prefix + "B"].quote(6, False) == (-4, None)


def test_wire_alternatives():
    trade = Trade(symbol="X", quantity=3, price=20, ceiling=100, threshold=40, review_ms=4000)
    raw = trade.model_dump_json()
    job = pb.Invoke(owner="book:trade", fn="book", args=raw)

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    result = asyncio.run(evaluate(trading, job, exchange))
    [trace] = result.nodes
    assert trace.pending.source == "app.trade_resolutions"
    assert trace.pending.accept == "approved"
    assert trace.pending.release["expired"] == trade.receipt("expired").model_dump_json()
    assert trace.otherwise == trade.receipt("insufficient").model_dump_json()
    Ledger(trading, job).verify(result)
    for invalid in ("app.limits", "app.next_requests", "unknown"):
        trace.pending.source = invalid
        with pytest.raises(ProtocolError, match="pending"):
            Ledger(trading, job).verify(result)
    trace.pending.source = "app.trade_resolutions"
    for invalid in ("", "  ", "rejected"):
        trace.pending.accept = invalid
        with pytest.raises(ProtocolError, match="pending"):
            Ledger(trading, job).verify(result)
    trace.pending.accept = "approved"
    trace.pending.release["expired"] = '"unknown"'
    with pytest.raises(ValueError):
        Ledger(trading, job).verify(result)
    trace.ClearField("otherwise")
    with pytest.raises(ProtocolError, match="fallback"):
        Ledger(trading, job).verify(result)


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
    result = asyncio.run(evaluate(app, job, exchange))
    assert result.nodes[0].pending.source == "app.status"
    assert result.nodes[0].pending.release["lost"] == "null"
    Ledger(app, job).verify(result)
    result.nodes[0].otherwise = "null"
    with pytest.raises(ProtocolError, match="fallback"):
        Ledger(app, job).verify(result)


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
