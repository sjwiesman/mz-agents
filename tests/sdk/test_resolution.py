"""Accounting authority is derived from deployment and the pinned driver."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel

from examples.workflows.trading.app import Trade, app as trading, book
from mz_workflows import App, Live, Page, Place, Proposal, ReadCtx, Review, wait_for
from mz_workflows.sdk.app import encode
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_contracts.protocol.session import ProtocolError
from mz_workflows_runtime.codec import NONE
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.evidence import final_values
from mz_workflows_runtime.identities import Account
from mz_workflows_runtime.rules import OnFailure, PostingEvent
from tests.protocol.relay import terminal
from tests.rules import policy

GRANT, HELD = PostingEvent.ON_GRANT(), PostingEvent.WHILE_HELD()


class Item(BaseModel):
    units: Live
    price: Live


def test_a_page_takes_no_rules():
    app = App("inventory")
    source = app.view("app.stock", "sku", Item)
    stock = app.pool("stock", over=source, limit="units", price="price")
    drawers = app.pool("drawers", limit=3, reusable=True)

    def transfer(row: Item):
        yield stock.take("A", row.units)
        yield stock.add("B", row.price)

    def send(ctx: ReadCtx, row: Item) -> Proposal[str]:
        return Proposal("ok", otherwise="short")

    with pytest.raises(ValueError, match="without a page"):
        app.decision(over=source, rules=transfer, page=Page(items="lines", key="id", limit=4))
    fn = app.decision(over=source, rules=transfer)(send)
    row = Item(units=4, price=5)

    def moves(accept="", release=()) -> list[tuple]:
        found = policy(app, fn, row, accept=accept, release=release)
        assert found
        return [(post.event, post.account, post.units) for post in found.postings]

    A, B = (Account.POOL_USE(("stock", key)) for key in "AB")
    # Without a review the units move at the grant. With one they are held until a label lands.
    assert {(name, n) for event, name, n in moves() if event == GRANT} == {(A, 4), (B, -5)}
    reviewed = moves("approved", ["rejected"])
    assert {(HELD, A, 4), (HELD, B, -5)} <= set(reviewed)
    assert not any(event == GRANT for event, _, _ in reviewed)

    def rent(row: Item):
        yield drawers.take("A", 1)

    send.__name__ = "rent"
    leased = app.decision(over=source, rules=rent)(send)
    with pytest.raises(ValueError, match="needs a review"):
        policy(app, leased, row)
    assert policy(app, leased, row, accept="approved", release=["rejected"])


def test_wire_alternatives():
    trade = Trade(symbol="X", quantity=3, price=20, ceiling=100, threshold=40, review_ms=4000)
    raw = trade.model_dump_json()
    job = pb.Invoke(owner="book:trade", fn="book", args=raw)

    deployed = load(trading.build_artifact())
    fn = deployed.functions[job.fn]
    trace = terminal(trading, job).final
    assert trace.pending.source == "app.trade_resolutions"
    assert trace.pending.accept == "approved"
    assert trace.pending.release["expired"] == encode(book.result, trade.receipt("expired"))
    assert trace.otherwise == encode(book.result, trade.receipt("insufficient"))
    final_values(deployed, fn, trace, job.args)
    for invalid in ("app.limits", "app.next_requests", "unknown"):
        trace.pending.source = invalid
        with pytest.raises(ProtocolError, match="pending"):
            final_values(deployed, fn, trace, job.args)
    trace.pending.source = "app.trade_resolutions"
    for invalid in ("", "  ", "rejected"):
        trace.pending.accept = invalid
        with pytest.raises(ProtocolError, match="pending"):
            final_values(deployed, fn, trace, job.args)
    trace.pending.accept = "approved"
    trace.pending.release["expired"] = '"unknown"'
    with pytest.raises(ValueError):
        final_values(deployed, fn, trace, job.args)
    trace.ClearField("otherwise")
    with pytest.raises(ProtocolError, match="fallback"):
        final_values(deployed, fn, trace, job.args)


def test_plain_condition():
    app = App("delivery")
    items = app.view("app.items", "id", Item)

    class Status(BaseModel):
        outcome: str

    status = app.view("app.status", "id", Status)

    @app.decision(over=items, uses=[status])
    def review(ctx: ReadCtx, item: Item) -> Proposal[str | None]:
        return Proposal(
            "received", review=Review(status, accept="delivered", release={"lost": None, "returned": "closed"})
        )

    deployed = load(app.build_artifact())
    fn = deployed.functions["review"]
    job = pb.Invoke(owner="review:item", fn="review", args=Item(units=1, price=1).model_dump_json())
    trace = terminal(app, job).final
    assert trace.pending.source == "app.status"
    assert trace.pending.release["lost"] == "null"
    final_values(deployed, fn, trace, job.args)
    trace.otherwise = "null"
    with pytest.raises(ProtocolError, match="fallback"):
        final_values(deployed, fn, trace, job.args)


def test_condition_requires_authorized_view_and_distinct_labels():
    class Status(BaseModel):
        outcome: str

    app = App("shipping")
    items = app.view("app.items", "id", Item)
    statuses = app.view("app.statuses", "id", Status)
    private = app.view("app.private", "id", Status)
    foreign = App("other").view("app.statuses", "id", Status)

    @app.decision(over=items, uses=[statuses, items])
    def ship(ctx: ReadCtx, item: Item) -> Proposal[str]:
        return Proposal("done", review=condition)

    async def exchange(_):
        raise AssertionError("unexpected lookup")

    job = pb.Invoke(owner="ship:item", fn="ship", args=Item(units=1, price=1).model_dump_json())
    for invalid in (
        Review(private, "yes", {}),
        Review(foreign, "yes", {}),
        Review(items, "yes", {}),
        Review(statuses, "yes", {"yes": "no"}),
        Review(statuses, "yes", {"": "no"}),
        Review(statuses, "yes", {"no": "no"}, timeout=timedelta(milliseconds=5)),
        Review(statuses, "yes", {"expired": "no"}, timeout=timedelta(milliseconds=0)),
        Review(statuses, "expired", {"no": "no"}, timeout=timedelta(milliseconds=5)),
    ):
        condition = invalid
        with pytest.raises(ProtocolError, match="Review"):
            asyncio.run(evaluate(app, job, exchange))


def test_a_waiting_decision():
    app = App("waiting")
    items = app.view("app.items", "id", Item)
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

    @app.decision(
        over=items,
        uses=[statuses],
        rules=sell,
        wait=True,
        place=Place(defer=timedelta(milliseconds=7), reserve_after=None),
    )
    def sale(ctx: ReadCtx, row: Item) -> Proposal[str]:
        review = Review(statuses, accept="yes", release={"expired": "late"}, timeout=timedelta(milliseconds=50))
        return Proposal("sold", otherwise="gone", review=review, deadline=when + timedelta(microseconds=1))

    item = Item(units=4, price=5)
    raw = item.model_dump_json()
    found = policy(app, sale, item)
    assert found and (found.defer_ms, found.reserve_ms) == (7, NONE)
    assert not any(test.on_failure == OnFailure.REFUSE() for test in found.conditions)
    assert not any(PostingEvent.of(post.event) is PostingEvent.ON_REFUSAL for post in found.postings)

    trace = terminal(app, pb.Invoke(owner="sale:A", fn="sale", args=raw)).final
    assert (trace.deadline_ms, trace.pending.timeout_ms) == (int(when.timestamp() * 1000) + 1, 50)
    deployed = load(app.build_artifact())
    fn = deployed.functions["sale"]
    final_values(deployed, fn, trace, raw)
    trace.deadline_ms = 0
    with pytest.raises(ProtocolError, match="deadline"):
        final_values(deployed, fn, trace, raw)
    trace.ClearField("deadline_ms")
    for invalid in (0, -1):
        trace.pending.timeout_ms = invalid
        with pytest.raises(ProtocolError, match="pending"):
            final_values(deployed, fn, trace, raw)

    def late(ctx: ReadCtx, row: Item) -> Proposal[str]:
        return Proposal("sold", deadline=when)

    with pytest.raises(ValueError, match="place in line"):
        app.decision(over=items, wait=True)
    app.decision(over=items)(late)
    with pytest.raises(ProtocolError, match="deadline"):
        terminal(app, pb.Invoke(owner="late:A", fn="late", args=raw))
    late.__name__ = "strict"
    strict = app.decision(over=items, rules=fine, wait=True)(late)
    with pytest.raises(ValueError, match="otherwise"):
        policy(app, strict, item)
