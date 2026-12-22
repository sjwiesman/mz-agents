"""Accounting authority is derived from deployment and the pinned driver."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel

from examples.workflows.trading.app import Trade, app as trading
from mz_workflows import App, Ctx, FinalPage, Until, wait_for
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
        Until(statuses, "yes", {"no": "no"}, timeout_ms=5),
        Until(statuses, "yes", {"expired": "no"}, timeout_ms=0),
        Until(statuses, "expired", {"no": "no"}, timeout_ms=5),
    ):
        condition = invalid
        with pytest.raises(ProtocolError, match="Until"):
            asyncio.run(evaluate(app, job, exchange))


def test_a_waiting_decision():
    app = App("waiting")
    items = app.view("app.items", "id", Item, live=["price"])
    seats, strikes = app.pool("seats", limit=5), app.counter("strikes")

    class Status(BaseModel):
        outcome: str

    statuses = app.view("app.statuses", "id", Status)
    when = datetime(2027, 1, 1, tzinfo=UTC)

    def sell(row: Item):
        yield seats.take("A", row.units)
        yield wait_for(items.live("A").price <= 9)

    def fine(row: Item):
        yield seats.take("A", row.units).otherwise(strikes.add("A"))

    @app.workflow(over=items, reads=[statuses], final=True, rules=sell, wait=True, defer_ms=7, reserve_after_ms=None)
    async def sale(ctx: Ctx, row: Item) -> str:
        review = Until(statuses, accept="yes", release={"expired": "late"}, timeout_ms=50)
        return ctx.finalize("sold", otherwise="gone", pending=review, deadline=when + timedelta(microseconds=1))

    raw = Item(units=4, price=5).model_dump_json()
    policy = app.decision_policy(sale, raw)
    assert policy and (policy.defer_ms, policy.reserve_ms) == (7, -1)
    assert not any(term.event == "refuse" for term in policy.terms)

    trace = terminal(app, pb.Invoke(owner="sale:A", fn="sale", args=raw)).final
    assert (trace.deadline_ms, trace.pending.timeout_ms) == (int(when.timestamp() * 1000) + 1, 50)
    final_values(sale, trace, raw)
    trace.deadline_ms = 0
    with pytest.raises(ProtocolError, match="deadline"):
        final_values(sale, trace, raw)
    trace.ClearField("deadline_ms")
    for invalid in (0, -1):
        trace.pending.timeout_ms = invalid
        with pytest.raises(ProtocolError, match="pending"):
            final_values(sale, trace, raw)

    async def late(ctx: Ctx, row: Item) -> str:
        return ctx.finalize("sold", deadline=when)

    with pytest.raises(ValueError, match="place in line"):
        app.workflow(over=items, final=True, wait=True)
    app.workflow(over=items, final=True)(late)
    with pytest.raises(ProtocolError, match="deadline"):
        terminal(app, pb.Invoke(owner="late:A", fn="late", args=raw))
    late.__name__ = "strict"
    strict = app.workflow(over=items, final=True, rules=fine, wait=True)(late)
    with pytest.raises(ValueError, match="otherwise"):
        app.decision_policy(strict, raw)
