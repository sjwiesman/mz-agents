"""Check the policy boundary independently of the coordinator's suggestions."""

import asyncio
from dataclasses import replace
from itertools import product
from random import Random

import pytest

from research.agents.model import Tape
from research.responsibilities.judgment import PATH, TRIPS

from . import demo, travel, warehouse
from .admission import Bid, Claim, Terms, admit, best
from .planning import Plan, Proposal
from .settlement import Confirmed, Ledger, Refused
from .travel import Book, Flight, Refund, Trip

OFFERS = (Proposal("A", "primary"), Proposal("A", "backup"), Proposal("B", "primary"))


def price(p):
    return Terms(1, (Claim(p.target),))


def test_selector_cannot_invent_change_or_overcommit():
    def run(choose):
        return admit(OFFERS, quote=price, limits={"primary": 1, "backup": 1}, select=choose)

    with pytest.raises(ValueError, match="invented"):
        run(lambda bids, _: [Bid(bids[0].proposal, Terms(1))])
    with pytest.raises(ValueError, match="alternative"):
        run(lambda bids, _: bids[:2])
    with pytest.raises(ValueError, match="insufficient"):
        run(lambda bids, _: (bids[0], bids[2]))
    with pytest.raises(ValueError, match="invented"):
        admit(
            OFFERS,
            guards=[lambda _: "withdrawn"],
            quote=price,
            limits={"primary": 1},
            select=lambda *_: [Bid(OFFERS[0], price(OFFERS[0]))],
        )


def test_multiple_claims_are_atomic_and_missing_capacity_is_zero():
    limited = Terms(2, (Claim("A"), Claim("A"), Claim("B")))
    result = admit(OFFERS[:1], quote=lambda _: limited, limits={"A": 2})
    assert result.blocked == ((OFFERS[0], "insufficient B"),)
    result = admit(OFFERS[:1], quote=lambda _: limited, limits={"A": 1, "B": 1})
    assert result.blocked == ((OFFERS[0], "insufficient A"),)
    assert admit(OFFERS[:1], quote=lambda _: limited, limits={"A": 2, "B": 1}).accepted
    with pytest.raises(ValueError):
        Claim("A", -1)
    with pytest.raises(ValueError):
        admit(OFFERS, quote=price, limits={"A": -1})


def test_exact_selection_against_independent_subset_search():
    rng = Random(239)
    for _ in range(100):
        items = tuple(Proposal(str(i // 2), i) for i in range(8))
        values = [rng.randrange(1, 20) for p in items]
        costs = [(rng.randrange(1, 5), rng.randrange(1, 5)) for p in items]
        caps = {"stock": rng.randrange(1, 10), "cash": rng.randrange(1, 10)}

        def quote(p, costs=costs, values=values):
            a, b = costs[p.target]
            return Terms(values[p.target], (Claim("stock", a), Claim("cash", b)))

        decision = admit(items, quote=quote, limits=caps, select=best)
        highest = 0
        for take in product((False, True), repeat=len(items)):
            indices = [i for i, t in enumerate(take) if t]
            if any(take[i] and take[i + 1] for i in range(0, 8, 2)):
                continue
            if sum(costs[i][0] for i in indices) > caps["stock"] or sum(costs[i][1] for i in indices) > caps["cash"]:
                continue
            highest = max(highest, sum(values[i] for i in indices))
        assert sum(b.terms.value for b in decision.accepted) == highest


def test_unknown_owns_the_key_and_claim_even_if_withdrawn():
    book = Ledger()

    def issue(offers):
        return book.issue(offers, quote=price, limits={"primary": 1, "backup": 1})

    (first,) = issue(OFFERS[:1]).issued
    snapshot = book.history
    assert not issue(()).issued
    assert issue(OFFERS).blocked == (
        (OFFERS[0], "pending receipt"),
        (OFFERS[1], "pending receipt"),
        (OFFERS[2], "insufficient primary"),
    )
    book.settle(first.number, Refused("no"))
    second = issue(OFFERS)
    assert tuple(a.bid.proposal for a in second.issued) == OFFERS[1:]
    assert second.blocked == ((OFFERS[0], "previously refused"),)
    assert snapshot.attempts[0].outcome is None
    book.settle(first.number, Refused("no"))
    with pytest.raises(ValueError, match="conflicting"):
        book.settle(first.number, Confirmed("late"))
    with pytest.raises(KeyError):
        book.settle(999, Confirmed("unknown"))
    assert all(a.outcome is None for a in book.history.attempts[1:])
    for a in second.issued:
        book.settle(a.number, Confirmed(a.number))
        book.settle(a.number, Confirmed(a.number))
    assert not issue(OFFERS).issued
    assert not issue([Proposal("C", "backup")]).issued


def test_late_receipt_then_cancel_then_rebook():
    history = asyncio.run(demo.journey())
    assert [a.bid.proposal.key for a in history.attempts] == ["book/0", "book/0", "refund/0", "book/1"]
    assert [a.outcome for a in history.attempts] == [
        Refused("sold out"),
        Confirmed("ticket-7"),
        Confirmed("cash-8"),
        Confirmed("ticket-9"),
    ]
    assert travel.account(history) == (1, 360)


def test_transfer_receipts_and_fulfillment_receipts_are_independent():
    ledger = Ledger()
    orders = [Proposal("1", "east"), Proposal("2", "west"), Proposal("3", "flexible")]
    early = warehouse.promise((1, 0), [(-1, 1)], orders, ledger)
    assert [a.bid.proposal.key for a in early.issued] == ["3"]
    assert not warehouse.promise((0, 1), [], orders, ledger).issued
    ledger.settle(early.issued[0].number, Refused("declined"))
    assert [a.bid.proposal.key for a in warehouse.promise((0, 1), [], orders, ledger).issued] == ["2"]
    before, after = warehouse.compare()
    assert (before.total(), after.total()) == (3710, 3856)
    assert (before["flexible"], after["flexible"]) == (2199, 2278)


def test_no_purchase_after_withdrawal_or_cheaper_offer():
    ledger = Ledger()
    flight = Flight("old", 190, True, True)
    trip = Trip(TRIPS[2][0], 1, 250, (flight,), (Book(1, flight, "economy"),))
    proposal = asyncio.run(travel.plan(trip, ledger.history, travel.recorded(Tape(path=PATH))))
    assert proposal.proposals
    for changed in (
        replace(trip, approved=()),
        replace(trip, revision=2),
        replace(trip, budget=189),
        replace(trip, offers=(flight, Flight("new", 100, True, True))),
    ):
        assert not travel.dispatch(changed, ledger, proposal).issued
    assert not ledger.history.attempts
    assert travel.dispatch(trip, ledger, proposal).issued


def test_refund_needs_a_matching_cancellation_and_receipt():
    ledger = Ledger()
    flight = Flight("original", 230, True, True)
    trip = Trip(TRIPS[0][0], 1, 250, (flight,), (Book(1, flight, "direct"),))
    judge = travel.recorded(Tape(path=PATH))

    def plan():
        return asyncio.run(travel.plan(trip, ledger.history, judge))

    bogus: travel.TripPlan = Plan("refund due", (Proposal("refund/0", Refund("old", 250)),))
    assert not travel.dispatch(trip, ledger, bogus).issued
    (first,) = travel.dispatch(trip, ledger, plan()).issued
    ledger.settle(first.number, Confirmed("old"))
    assert plan().status == "watching ticket"
    trip = replace(trip, cancelled=frozenset({"old"}))
    assert not travel.dispatch(trip, ledger, bogus).issued
    (refund,) = travel.dispatch(trip, ledger, plan()).issued
    assert not travel.dispatch(trip, ledger, plan()).issued
    assert travel.account(ledger.history) == (0, 0)
    ledger.settle(refund.number, Refused("manual review"))
    assert plan() == Plan("escalate refund")
