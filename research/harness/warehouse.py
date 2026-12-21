"""A model-free responsibility can use the same admission and settlement as travel."""

from collections import Counter
from typing import Literal

from research.responsibilities import inventory

from .admission import Claim, Terms
from .planning import Proposal
from .settlement import Confirmed, Ledger

type Delivery = Literal["east", "west", "flexible"]
DESTINATIONS: tuple[Delivery, ...] = ("east", "west", "flexible")


def quote(p: Proposal[Delivery]) -> Terms:
    claims = (Claim("total"),)
    if p.target != "flexible":
        claims += (Claim(p.target),)
    return Terms(1, claims)


def promise(stock, moves, requests, ledger: Ledger[Delivery, str]):
    cap = inventory.prove(stock, moves)
    return ledger.issue(requests, quote=quote, limits={"east": cap.east, "west": cap.west, "total": cap.total})


def compare():
    before = Counter()
    after = Counter()
    for stock, moves, orders, actual in inventory.scenarios():
        ledger: Ledger[Delivery, str] = Ledger()
        requests = [Proposal(str(i), DESTINATIONS[dest]) for i, dest in enumerate(orders)]
        early = promise(stock, moves, requests, ledger)
        counts = Counter(a.bid.proposal.target for a in early.issued)
        assert tuple(counts[k] for k in DESTINATIONS) == inventory.admit(inventory.prove(stock, moves), orders)
        before.update(counts)

        # Transfer receipts arrive before the customer confirmations. Every
        # outstanding promise still counts when the desk sees the same queue.
        late = promise(actual, [], requests, ledger)
        counts.update(a.bid.proposal.target for a in late.issued)
        assert inventory.possible(actual, tuple(counts[k] for k in DESTINATIONS))
        assert len({a.bid.proposal.key for a in ledger.history.attempts}) == counts.total()
        for attempt in ledger.history.attempts:
            ledger.settle(attempt.number, Confirmed(attempt.bid.proposal.key))
        assert not promise(actual, [], requests, ledger).issued
        after.update(counts)
    return before, after


if __name__ == "__main__":
    for stage, counts in zip(("pending transfers", "resolved transfers"), compare(), strict=True):
        print(stage, counts.total(), dict(counts))
