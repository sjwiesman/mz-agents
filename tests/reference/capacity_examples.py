"""Local decisions and a rolling provider limit have different shortage policies."""

from dataclasses import dataclass

from mz_workflows import Budget
from tests.reference.allocation import Allocation, App, Change, Ctx, Final

app = App()
stock = app.capacity("stock")
credit = app.capacity("credit")
buy = app.capacity("buy")
sell = app.capacity("sell")


@dataclass(frozen=True)
class Order:
    id: str
    account: str
    items: tuple[tuple[str, int], ...]
    total: int


@app.allocation(key=lambda order: order.id)
def checkout(order: Order):
    for sku, count in order.items:
        yield stock.consume(sku, count)
    yield credit.consume(order.account, order.total)


def fulfill(ctx: Ctx, order: Order) -> Final:
    return ctx.finalize("allocated", subject_to=checkout(order), otherwise="review")


@dataclass(frozen=True)
class Transfer:
    id: str
    source: str
    destination: str
    units: int


@app.allocation(key=lambda move: move.id)
def transfer(move: Transfer):
    # Capacity measures remaining inventory. A receipt creates more room to sell.
    yield stock.consume(move.source, move.units)
    yield stock.credit(move.destination, move.units)


@dataclass(frozen=True)
class Trade:
    id: str
    symbol: str
    quantity: int
    hold_price: int | None = None


@app.allocation(key=lambda trade: trade.id)
def exposure(trade: Trade):
    side, other = (buy, sell) if trade.quantity > 0 else (sell, buy)
    units = abs(trade.quantity)
    yield side.consume(trade.symbol, units)
    yield other.credit(trade.symbol, units)


def admit(ctx: Ctx, trade: Trade) -> Final:
    allocation = exposure(trade)
    if trade.hold_price is None:
        return ctx.finalize("booked", subject_to=allocation, otherwise="rejected")
    holds = {k: Change(held=c.required * trade.hold_price) for k, c in allocation.changes.items() if c.required}
    return ctx.finalize("pending", subject_to=Allocation(allocation.key, holds), otherwise="rejected")


# An LLM call waits when the quote cannot fit. It has no terminal fallback.
tokens = Budget(
    "tokens",
    limit=100,
    window_ms=60_000,
    partition=lambda owner, tenant, quote: tenant,
    units=lambda tenant, quote: quote,
)
