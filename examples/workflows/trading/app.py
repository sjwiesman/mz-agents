"""One admission per trade. Pending orders reserve cash at the admission mark."""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Approval, Ctx, Marked


class Trade(BaseModel):
    symbol: str
    quantity: int
    review_ms: PositiveInt | None


class Limit(BaseModel):
    price: PositiveInt
    ceiling: int


type Decision = Literal["booked", "insufficient", "rejected", "expired"]

app = App("trading")
requests = app.view("app.trades", "id", Trade)
limits = app.view("app.limits", "side", Limit)
room = app.capacity(over=limits, limit="ceiling", mark="price")


def exposure(trade: Trade):
    side, opposite = ("/buy", "/sell") if trade.quantity > 0 else ("/sell", "/buy")
    shares = Marked(abs(trade.quantity))
    yield room.consume(trade.symbol + side, shares)
    yield room.credit(trade.symbol + opposite, shares)


@app.workflow(over=requests, final=True, allocation=exposure)
async def book(ctx: Ctx, trade: Trade) -> Decision:
    review = None
    if trade.review_ms:
        review = Approval(
            within=timedelta(milliseconds=trade.review_ms),
            rejected="rejected",
            expired="expired",
        )
    return ctx.finalize("booked", otherwise="insufficient", approval=review)
