"""A travel desk with one spending account and one operation ledger per trip."""

from dataclasses import dataclass
from typing import Literal

from research.agents.model import Tape
from research.responsibilities.judgment import TRAVEL_RULE, Travel

from .admission import Claim, Terms
from .planning import Judgment, Plan, Proposal
from .settlement import Confirmed, Dispatch, History, Ledger, Refused

type Constraint = Literal["direct", "accessible", "economy", "ask"]


@dataclass(frozen=True)
class Flight:
    code: str
    fare: int
    nonstop: bool
    step_free: bool


@dataclass(frozen=True)
class Book:
    revision: int
    flight: Flight
    constraint: Constraint


@dataclass(frozen=True)
class Refund:
    ticket: str
    amount: int


type Command = Book | Refund
type Account = History[Command, str]
type TripPlan = Plan[str, Command]


@dataclass(frozen=True)
class Trip:
    request: str
    revision: int
    budget: int
    offers: tuple[Flight, ...]
    approved: tuple[Book, ...]
    cancelled: frozenset[str] = frozenset()
    arrived: bool = False


def recorded(tape: Tape) -> Judgment[str, Constraint]:
    async def ask(text: str) -> Constraint:
        return await tape("travel", TRAVEL_RULE, text, Travel)

    return ask


def account(history: Account) -> tuple[int, int]:
    """Only confirmed refunds restore money and open a new purchase identity."""
    credits = [
        a.bid.proposal.target.amount
        for a in history.attempts
        if isinstance(a.bid.proposal.target, Refund) and isinstance(a.outcome, Confirmed)
    ]
    return len(credits), sum(credits)


def outstanding(trip: Trip, history: Account) -> TripPlan | None:
    cycle, _ = account(history)
    purchase = history.current(f"book/{cycle}")
    if not purchase:
        return None
    if not isinstance(purchase.outcome, Confirmed):
        return Plan("waiting for booking")
    ticket = purchase.outcome.receipt
    if ticket not in trip.cancelled:
        return Plan("arrived" if trip.arrived else "watching ticket")
    refund = f"refund/{cycle}"
    if history.current(refund):
        return Plan("waiting for refund")
    if any(a.bid.proposal.key == refund and isinstance(a.outcome, Refused) for a in history.attempts):
        return Plan("escalate refund")
    original = purchase.bid.proposal.target
    assert isinstance(original, Book)
    return Plan("refund due", (Proposal(refund, Refund(ticket, original.flight.fare)),))


def suitable(trip: Trip, order: Book) -> bool:
    if order.constraint == "economy":
        return not any(f.fare < order.flight.fare for f in trip.offers)
    if order.constraint == "direct":
        return order.flight.nonstop
    return order.constraint == "accessible" and order.flight.step_free


async def plan(trip: Trip, history: Account, interpret: Judgment[str, Constraint]) -> TripPlan:
    """Receipt handling takes priority over new instructions and new spending."""
    if active := outstanding(trip, history):
        return active
    if not trip.approved:
        return Plan("needs permission")
    constraint = await interpret(trip.request)
    if constraint == "ask":
        return Plan("clarify request")
    cycle, _ = account(history)
    orders = (Book(trip.revision, f, constraint) for f in trip.offers)
    options = tuple(Proposal[Command](f"book/{cycle}", order) for order in orders if suitable(trip, order))
    return Plan("seeking ticket" if options else "waiting for offers", options)


def dispatch(trip: Trip, ledger: Ledger[Command, str], proposal: TripPlan) -> Dispatch[Command, str]:
    """The trusted desk checks the latest authority even if the plan is old."""
    cycle, credit = account(ledger.history)
    active = outstanding(trip, ledger.history)

    def authorized(p: Proposal[Command]) -> str | None:
        if isinstance(p.target, Refund):
            # Permission to recover a cancelled ticket is independent of the purchase grant.
            return None if active and p in active.proposals else "no matching cancelled ticket"
        if active or p.key != f"book/{cycle}" or p.target.revision != trip.revision:
            return "obsolete purchase"
        if p.target not in trip.approved or p.target.flight not in trip.offers or not suitable(trip, p.target):
            return "terms not authorized"
        return None

    def quote(p: Proposal[Command]) -> Terms:
        if isinstance(p.target, Refund):
            return Terms(1)
        price = p.target.flight.fare
        return Terms(1 + trip.budget - price, (Claim("fare", price),))

    return ledger.issue(proposal.proposals, guards=(authorized,), limits={"fare": trip.budget + credit}, quote=quote)
