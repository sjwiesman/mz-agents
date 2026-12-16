"""Check the claims the runtime derives from submitted terms."""

import pytest
from pydantic import BaseModel

from examples.workflows.trading.app import Trade, app as trading, book, flow, room
from mz_workflows import App, DecisionCtx
from mz_workflows.runtime.accounting import Change, changes


class Order(BaseModel):
    account: str
    items: list[tuple[str, int]]
    total: int


def test_checkout_groups_duplicate_skus_and_requires_credit():
    app = App("shop")
    orders = app.view("app.orders", "id", Order)
    stock = app.resource("inventory", limit=5)
    credit = app.resource("credit", limit=100)

    def cost(order: Order):
        for sku, count in order.items:
            yield stock.consume(count, key=sku)
        yield credit.consume(order.total, key=order.account)

    @app.decision(over=orders, admission=cost)
    def fulfill(ctx: DecisionCtx, order: Order) -> str:
        return ctx.finalize("allocated", otherwise="review")

    order = Order(account="client", items=[("x", 2), ("y", 1), ("x", 3)], total=90)
    assert changes(app, fulfill, order.model_dump_json()) == {
        stock.prefix + "x": Change(consumed=5),
        stock.prefix + "y": Change(consumed=1),
        credit.prefix + "client": Change(consumed=90),
    }
    for invalid in [-5, 0, True]:
        with pytest.raises(ValueError):
            stock.consume(invalid, key="x")


def test_transfer_cannot_fund_itself():
    app = App("transfer")
    orders = app.view("app.orders", "id", Order)
    stock = app.resource("inventory", limit=5)

    def transfer(order: Order):
        yield stock.consume(order.total, key=order.account)
        yield stock.credit(order.total, key=order.account)

    @app.decision(over=orders, admission=transfer)
    def move(ctx: DecisionCtx, order: Order) -> str:
        return ctx.finalize("moved", otherwise="insufficient")

    raw = Order(account="x", items=[], total=3).model_dump_json()
    assert changes(app, move, raw) == {stock.prefix + "x": Change(consumed=3, credited=3)}


@pytest.mark.parametrize("quantity,side,other", [(5, "buy", "sell"), (-5, "sell", "buy")])
def test_trade_claims_shares_and_one_rolling_slot(quantity, side, other):
    for price, threshold in [(10, 40), (12, 100)]:
        trade = Trade(symbol="X", quantity=quantity, price=price, ceiling=100, threshold=threshold, review_ms=1000)
        assert changes(trading, book, trade.model_dump_json()) == {
            room.prefix + "X/" + side: Change(consumed=5),
            room.prefix + "X/" + other: Change(credited=5),
            flow.prefix + "X": Change(consumed=1),
        }
