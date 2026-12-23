"""Book trades against a shared exposure limit for each symbol.

The scripted scenario and interactive desk run this same workflow.
The source database owns order IDs, timestamps, symbols and share counts.
Materialize joins each order with its price and limits before dispatch.
"""

from typing import Literal

from pydantic import BaseModel, Field, PositiveInt

from mz_workflows import App, Live, Proposal, ReadCtx, Review


class Limit(BaseModel):
    price: Live = Field(gt=0)
    ceiling: Live


type Decision = Literal["booked", "insufficient", "rejected", "expired"]


class Receipt(Limit):
    status: Decision
    threshold: int


class Resolution(BaseModel):
    outcome: str
    reviewer: str | None
    vote_id: str | None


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
resolutions = app.view("app.trade_resolutions", "admission_id", Resolution)

# Each side has a monetary ceiling and a price per share. Materialize
# reprices the booked shares as the price changes, even when no trade runs.
room = app.pool("room", over=limits, limit="ceiling", price="price")


def exposure(trade: Trade):
    """Describe both changes to make together when a trade books."""
    # A long position leaves less room to buy and more room to sell.
    # With a limit of 100 in each direction, buying 20 shares at 1 leaves
    # 80 on ABC/buy and 120 on ABC/sell. A sale reverses the two roles.
    side, opposite = ("/buy", "/sell") if trade.quantity > 0 else ("/sell", "/buy")
    # Both rules count shares. The pool's price field converts them to
    # cents, so the policy never has to multiply by the current price.
    shares = abs(trade.quantity)
    yield room.take(trade.symbol + side, shares)
    yield room.add(trade.symbol + opposite, shares)


# Each order ID gets one binding. The engine checks the rules against
# competing orders at admission. Python never reads a balance and writes
# back a new one, which would let two buyers spend the same room.
@app.decision(over=requests, uses=[resolutions], rules=exposure)
def book(ctx: ReadCtx, trade: Trade) -> Proposal[Receipt]:
    review = None
    if trade.review_ms:
        # Review starts only if the order fits. While pending, it holds the
        # debit at the admission price. The opposite side gets no credit yet.
        # Approval converts the hold into a position valued at the live price.
        # Rejection and expiry both release the hold without booking shares.
        # inputs.sql owns reviewer eligibility and the deadline. Review
        # selects a future row by admission ID, even if this order disappears.
        review = Review(
            resolutions,
            accept="approved",
            release={"rejected": trade.receipt("rejected"), "expired": trade.receipt("expired")},
        )
    # A refusal is final for this ID even if room opens up later.
    # A pending review publishes its result only when answered or expired.
    return Proposal(trade.receipt("booked"), otherwise=trade.receipt("insufficient"), review=review)
