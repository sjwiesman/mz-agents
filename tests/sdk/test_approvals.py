"""Accounting authority is derived from deployment and the pinned driver."""

import asyncio
from datetime import timedelta

import pytest
from pydantic import BaseModel

from examples.workflows.trading.app import Trade, app as trading
from mz_workflows import App, Approval, Ctx, FinalPage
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
    assert trace.approval.within_ms == 4000
    assert trace.otherwise == trade.receipt("insufficient").model_dump_json()
    Ledger(trading, job).verify(result)
    trace.approval.within_ms = 0
    with pytest.raises(ProtocolError, match="approval"):
        Ledger(trading, job).verify(result)
    trace.approval.within_ms = 1
    trace.approval.expired = '"unknown"'
    with pytest.raises(ValueError):
        Ledger(trading, job).verify(result)
    trace.ClearField("otherwise")
    with pytest.raises(ProtocolError, match="fallback"):
        Ledger(trading, job).verify(result)


def test_plain_review():
    app = App("review")
    items = app.view("app.items", "id", Item)

    @app.workflow(over=items, final=True)
    async def review(ctx: Ctx, item: Item) -> str | None:
        return ctx.finalize(
            "approved", approval=Approval(within=timedelta(microseconds=1), rejected=None, expired="closed")
        )

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    job = pb.Invoke(owner="review:item", fn="review", args=Item(units=1, price=1).model_dump_json())
    result = asyncio.run(evaluate(app, job, exchange))
    assert result.nodes[0].approval.within_ms == 1
    assert result.nodes[0].approval.rejected == "null"
    Ledger(app, job).verify(result)
    result.nodes[0].otherwise = "null"
    with pytest.raises(ProtocolError, match="fallback"):
        Ledger(app, job).verify(result)
