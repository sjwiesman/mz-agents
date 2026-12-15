"""Book trades against a shared exposure limit for each symbol.

The scripted scenario and interactive desk run this same workflow.
The trader supplies only an order ID, a symbol and a signed share count.
"""

import json
from datetime import timedelta
from pathlib import Path
from typing import Literal, LiteralString, cast
from uuid import uuid4

import psycopg
from pydantic import BaseModel, PositiveInt

from mz_workflows import App, Approval, Ctx, Marked
from mz_workflows.runtime.install import bootstrap
from mz_workflows.runtime.prefix import Proposal


class Limit(BaseModel):
    price: PositiveInt
    ceiling: int


type Decision = Literal["booked", "insufficient", "rejected", "expired"]


class Receipt(Limit):
    status: Decision
    threshold: int


class Trade(Limit):
    symbol: str
    # Positive shares buy, negative shares sell. The input view computes
    # the review window from the order value. NULL means no review.
    quantity: int
    threshold: int
    review_ms: PositiveInt | None

    def receipt(self, status: Decision) -> Receipt:
        # The original price and rules explain a decision after the market moves.
        return Receipt(status=status, price=self.price, threshold=self.threshold, ceiling=self.ceiling)


app = App("trading")

# The key on each view determines what is shared. Two orders have different
# IDs but compete for the same limit when they both buy ABC.
# inputs.sql exposes the oldest undecided order per symbol. An admission
# advances the queue even if a reviewer still needs to answer.
requests = app.view("app.next_requests", "id", Trade)
limits = app.view("app.limits", "side", Limit)

# Each side has a monetary ceiling and a price per share. Materialize
# reprices the booked shares as the price changes, even when no trade runs.
room = app.capacity(over=limits, limit="ceiling", mark="price")


def exposure(trade: Trade):
    """Describe both changes to make together when a trade books."""
    # A long position leaves less room to buy and more room to sell.
    # With a limit of 100 in each direction, buying 20 shares at 1 leaves
    # 80 on ABC/buy and 120 on ABC/sell. A sale reverses the two roles.
    side, opposite = ("/buy", "/sell") if trade.quantity > 0 else ("/sell", "/buy")
    # Marked carries the share count. The engine multiplies it by the
    # price from the same snapshot used to decide whether the trade fits.
    shares = Marked(abs(trade.quantity))
    yield room.consume(trade.symbol + side, shares)
    yield room.credit(trade.symbol + opposite, shares)


# Each order ID gets one binding. Materialize checks the allocation against
# competing orders at admission. Python never reads a balance and writes
# back a new one, which would let two buyers spend the same room.
@app.workflow(over=requests, final=True, allocation=exposure)
async def book(ctx: Ctx, trade: Trade) -> Receipt:
    review = None
    if trade.review_ms:
        # Review starts only if the order fits. While pending, it holds the
        # debit at the admission price. The opposite side gets no credit yet.
        # Approval converts the hold into a position valued at the live price.
        # Rejection and expiry both release the hold without booking shares.
        review = Approval(
            within=timedelta(milliseconds=trade.review_ms),
            rejected=trade.receipt("rejected"),
            expired=trade.receipt("expired"),
        )
    # A refusal is final for this ID even if capacity opens up later.
    # A pending review publishes its result only when answered or expired.
    return ctx.finalize(trade.receipt("booked"), otherwise=trade.receipt("insufficient"), approval=review)


def order(order_id: str, symbol: str, quantity: int) -> Proposal:
    """Retry with the same order ID. The first accepted request owns it."""
    # The random ticket identifies this attempt. The stable order ID names
    # the business request. A zero read timestamp lets the resolver accept
    # the insert only if that key has never been written.
    body = json.dumps({"symbol": symbol, "quantity": quantity})
    return Proposal(uuid4().hex, 0, {("trade", order_id): body})


def script(db: psycopg.Connection, name: str) -> None:
    for statement in Path(__file__).with_name(name).read_text().split(";"):
        if statement.strip():
            db.execute(cast(LiteralString, statement))


def setup(db: psycopg.Connection) -> None:
    bootstrap(db)
    script(db, "inputs.sql")
