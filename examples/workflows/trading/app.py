"""Book trades against a shared exposure limit for each symbol.

The scripted scenario and interactive desk run this same workflow.
The source database owns order IDs, timestamps, symbols and share counts.
Materialize joins each order with its price and limits before dispatch.
"""

from datetime import timedelta
from typing import Literal

from pydantic import BaseModel, PositiveInt

from mz_workflows import App, DecisionCtx, Review


class Limit(BaseModel):
    price: PositiveInt
    ceiling: int


type Decision = Literal["booked", "insufficient", "rejected", "expired"]


class Receipt(Limit):
    status: Decision
    threshold: int


class Approval(BaseModel):
    approved: bool
    reviewer: str
    vote_id: str


class Trade(Limit):
    symbol: str
    # Positive shares buy, negative shares sell. Each instrument supplies
    # the value threshold and the time a reviewer has to respond.
    quantity: int
    threshold: int
    review_ms: PositiveInt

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
approvals = app.view("app.trade_approvals", key="review_id", model=Approval)

# Each side has a monetary ceiling and a price per share. Materialize
# reprices the booked shares as the price changes, even when no trade runs.
room = app.resource(over=limits, limit="ceiling", price="price")

# A pending order occupies one slot. Approval starts its minute. Rejection
# or expiry gives the slot back as soon as the review ends.
flow = app.resource("orders_per_minute", limit=3, window=timedelta(minutes=1))


def exposure(trade: Trade):
    """Admit the order rate and both sides of the position together."""
    # A long position leaves less room to buy and more room to sell.
    # With a limit of 100 in each direction, buying 20 shares at 1 leaves
    # 80 on ABC/buy and 120 on ABC/sell. A sale reverses the two roles.
    side, opposite = ("/buy", "/sell") if trade.quantity > 0 else ("/sell", "/buy")
    # Both legs count shares. The resource's price field converts them to
    # cents, so the policy never has to multiply by the current price.
    shares = abs(trade.quantity)
    yield flow.consume(key=trade.symbol)
    yield room.consume(shares, key=trade.symbol + side)
    yield room.credit(shares, key=trade.symbol + opposite)


# Each order ID gets one binding. DDIR checks all three claims against
# competing orders at admission. Python never reads a balance and writes
# back a new one, which would let two buyers spend the same room.
@app.decision(over=requests, reads=[approvals], admission=exposure)
def book(ctx: DecisionCtx, trade: Trade) -> Receipt:
    review = None
    if abs(trade.quantity) * trade.price > trade.threshold:
        # Review starts only if the order fits. While pending, it holds the
        # debit at the admission price. The opposite side gets no credit yet.
        # Approval converts the hold into a position valued at the live price.
        # Rejection and expiry both release the hold without booking shares.
        # The upstream service checks who may review. The clock starts
        # when the order gets its hold, even if the source row later disappears.
        review = Review(
            from_view=approvals,
            on_rejected=trade.receipt("rejected"),
            expires_after=timedelta(milliseconds=trade.review_ms),
            on_expired=trade.receipt("expired"),
        )
    # A refusal is final for this ID even if capacity opens up later.
    # A pending review publishes its result only when answered or expired.
    return ctx.finalize(trade.receipt("booked"), otherwise=trade.receipt("insufficient"), review=review)
