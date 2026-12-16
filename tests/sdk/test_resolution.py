"""Accounting authority is derived from deployment and the pinned driver."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from examples.workflows.trading.app import Trade, app as trading
from mz_workflows import App, DecisionCtx, FinalPage, Review
from mz_workflows.protocol import runtime_pb2 as pb
from mz_workflows.protocol.session import ProtocolError
from mz_workflows.runtime.accounting import Change, changes
from mz_workflows.runtime.evidence import Ledger
from mz_workflows.sdk.worker import evaluate


class Item(BaseModel):
    units: int
    price: int


def test_credits_are_backed():
    app = App("inventory")
    source = app.view("app.stock", "sku", Item)
    stock = app.resource(over=source, limit="units", price="price")
    with pytest.raises(ValueError, match="valuation"):
        app.resource(over=source, limit="units")
    cash = app.resource(over=source, limit="price")

    def transfer(row: Item):
        yield stock.consume(row.units, key="A")
        yield stock.credit(row.price, key="B")

    def mix(row: Item):
        yield stock.consume(row.units, key="A")
        yield cash.credit(row.units, key="B")

    def send(ctx: DecisionCtx, row: Item) -> str:
        return ctx.finalize("ok", otherwise="short")

    with pytest.raises(ValueError, match="single decision"):
        app.decision(over=source, admission=transfer, page=FinalPage(items="lines", key="id", limit=4))
    with pytest.raises(ValueError, match="integer price"):
        app.resource(over=source, limit="price", price="missing")
    for policy in (transfer, mix):
        send.__name__ = policy.__name__
        fn = app.decision(over=source, admission=policy)(send)
        with pytest.raises(ValueError, match="unbacked"):
            changes(app, fn, Item(units=4, price=5).model_dump_json())

    fn = app.functions["transfer"]
    legs = changes(app, fn, Item(units=4, price=4).model_dump_json())
    assert legs == {stock.prefix + "A": Change(consumed=4), stock.prefix + "B": Change(credited=4)}


def test_wire_alternatives():
    trade = Trade(symbol="X", quantity=3, price=20, ceiling=100, threshold=40, review_ms=4000)
    raw = trade.model_dump_json()
    job = pb.Invoke(owner="book:trade", fn="book", args=raw)

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    result = asyncio.run(evaluate(trading, job, exchange))
    [trace] = result.nodes
    assert trace.review.source == "app.trade_approvals"
    assert trace.review.expires_after_ms == 4000
    assert trace.review.on_rejected == trade.receipt("rejected").model_dump_json()
    assert trace.review.on_expired == trade.receipt("expired").model_dump_json()
    assert trace.otherwise == trade.receipt("insufficient").model_dump_json()
    Ledger(trading, job).verify(result)
    for invalid in ("app.limits", "app.next_requests", "unknown"):
        trace.review.source = invalid
        with pytest.raises(ProtocolError, match="review"):
            Ledger(trading, job).verify(result)
    trace.review.source = "app.trade_approvals"
    for invalid in (0, -1, 2**63 - 1):
        trace.review.expires_after_ms = invalid
        with pytest.raises(ProtocolError, match="review"):
            Ledger(trading, job).verify(result)
    trace.review.expires_after_ms = 4000
    trace.review.ClearField("on_expired")
    with pytest.raises(ProtocolError, match="review"):
        Ledger(trading, job).verify(result)
    trace.review.on_expired = '"unknown"'
    with pytest.raises(ValueError):
        Ledger(trading, job).verify(result)
    trace.ClearField("otherwise")
    with pytest.raises(ProtocolError, match="fallback"):
        Ledger(trading, job).verify(result)


def test_plain_condition():
    app = App("delivery")
    items = app.view("app.items", "id", Item)

    class Status(BaseModel):
        approved: bool

    status = app.view("app.status", "id", Status)

    @app.decision(over=items, reads=[status])
    def review(ctx: DecisionCtx, item: Item) -> str | None:
        return ctx.finalize("received", review=Review(from_view=status, on_rejected=None))

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    job = pb.Invoke(owner="review:item", fn="review", args=Item(units=1, price=1).model_dump_json())
    result = asyncio.run(evaluate(app, job, exchange))
    assert result.nodes[0].review.source == "app.status"
    assert result.nodes[0].review.on_rejected == "null"
    Ledger(app, job).verify(result)
    result.nodes[0].otherwise = "null"
    with pytest.raises(ProtocolError, match="fallback"):
        Ledger(app, job).verify(result)


def test_review_requires_declared_boolean_view():
    class Status(BaseModel):
        approved: bool

    app = App("shipping")
    items = app.view("app.items", "id", Item)
    statuses = app.view("app.statuses", "id", Status)
    private = app.view("app.private", "id", Status)
    foreign = App("other").view("app.statuses", "id", Status)

    @app.decision(over=items, reads=[statuses, items])
    def ship(ctx: DecisionCtx, item: Item) -> str:
        return ctx.finalize("done", review=condition)

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    job = pb.Invoke(owner="ship:item", fn="ship", args=Item(units=1, price=1).model_dump_json())
    for invalid in (private, foreign, items):
        condition = Review(from_view=invalid, on_rejected="no")
        with pytest.raises(ProtocolError, match="Review"):
            asyncio.run(evaluate(app, job, exchange))
    condition = Review(from_view=statuses, on_rejected="no", on_superseded="stale")
    with pytest.raises(ProtocolError, match="on_superseded"):
        asyncio.run(evaluate(app, job, exchange))


def test_deadline_validation_and_absolute_wire_time():
    trade = Trade(symbol="X", quantity=3, price=20, ceiling=100, threshold=40, review_ms=4000)
    args: dict[str, Any] = dict(from_view=trading.views["app.trade_approvals"], on_rejected=trade.receipt("rejected"))
    end = datetime(1970, 1, 1, 1, tzinfo=UTC) + timedelta(microseconds=1)
    duration = timedelta(seconds=2)
    expired = trade.receipt("expired")
    for invalid in (
        dict(expires_at=end),
        dict(expires_after=duration),
        dict(on_expired=expired),
        dict(expires_at=end.replace(tzinfo=None), on_expired=expired),
        dict(expires_at=end, expires_after=duration, on_expired=expired),
        dict(expires_after=timedelta(0), on_expired=expired),
        dict(expires_after=-duration, on_expired=expired),
    ):
        with pytest.raises(ValueError):
            Review(**args, **invalid)
    review = Review(**args, expires_at=end, on_expired=expired)
    wire = review._encode(trading.functions["book"])
    assert wire.expires_at_ms == 3_600_001
    assert wire.WhichOneof("expiry") == "expires_at_ms"
    tiny = Review(**args, expires_after=timedelta(microseconds=1), on_expired=expired)
    assert tiny._encode(trading.functions["book"]).expires_after_ms == 1
    longest = Review(**args, expires_after=timedelta.max, on_expired=expired)
    assert longest._encode(trading.functions["book"]).expires_after_ms == 86_400_000_000_000_000
