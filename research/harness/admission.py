"""One authority combines live proposals. Ranking is replaceable, enforcement is shared."""

from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from itertools import product
from math import prod

from .planning import Proposal


@dataclass(frozen=True)
class Claim:
    resource: str
    units: int = 1

    def __post_init__(self):
        if not self.resource or type(self.units) is not int or self.units <= 0:
            raise ValueError("expected a named resource and positive integer demand")


@dataclass(frozen=True)
class Terms:
    value: int
    claims: tuple[Claim, ...] = ()


@dataclass(frozen=True)
class Bid[T]:
    proposal: Proposal[T]
    terms: Terms


@dataclass(frozen=True)
class Decision[T]:
    accepted: tuple[Bid[T], ...]
    blocked: tuple[tuple[Proposal[T], str], ...]


type Limits = Mapping[str, int]
type Guard[T] = Callable[[Proposal[T]], str | None]
type Selector[T] = Callable[[tuple[Bid[T], ...], Limits], Iterable[Bid[T]]]


def usage(bids: Iterable[Bid]) -> Counter[str]:
    used = Counter()
    for bid in bids:
        for claim in bid.terms.claims:
            used[claim.resource] += claim.units
    return used


def conflict(bids: tuple[Bid, ...], limits: Limits) -> str | None:
    if len({b.proposal.key for b in bids}) != len(bids):
        return "another alternative selected"
    for name, units in usage(bids).items():
        if units > limits.get(name, 0):
            return f"insufficient {name}"
    return None


def greedy[T](bids: tuple[Bid[T], ...], limits: Limits) -> tuple[Bid[T], ...]:
    """Highest value first, ties in input order."""
    chosen = ()
    for bid in sorted(bids, key=lambda b: -b.terms.value):
        if bid.terms.value > 0 and not conflict((*chosen, bid), limits):
            chosen = (*chosen, bid)
    return chosen


def best[T](bids: tuple[Bid[T], ...], limits: Limits) -> tuple[Bid[T], ...]:
    """Exact reference for small pools. The empty selection is always available."""
    groups: dict[str, list[Bid[T]]] = {}
    for bid in bids:
        groups.setdefault(bid.proposal.key, []).append(bid)
    if prod(len(group) + 1 for group in groups.values()) > 100_000:
        raise ValueError("reference search too large, choose a different selector")
    winner: tuple[Bid[T], ...] = ()
    score = 0
    for row in product(*[(*group, None) for group in groups.values()]):
        chosen = tuple(b for b in row if b is not None)
        value = sum(b.terms.value for b in chosen)
        if value > score and not conflict(chosen, limits):
            winner, score = chosen, value
    return winner


def admit[T](
    proposals: Iterable[Proposal[T]],
    *,
    guards: Iterable[Guard[T]] = (),
    quote: Callable[[Proposal[T]], Terms],
    limits: Limits,
    select: Selector[T] = greedy,
) -> Decision[T]:
    """Only the host supplies authority, value and resource requirements.

    A selector can also be an advisor. Even then every winning bid must be a
    current offer, exclusive by operation and feasible as a group.
    """
    if any(type(n) is not int or n < 0 for n in limits.values()):
        raise ValueError("invalid limit")
    checks = tuple(guards)
    eligible: list[Bid[T]] = []
    blocked: list[tuple[Proposal[T], str]] = []
    for p in proposals:
        for check in checks:
            reason = check(p)
            if reason is not None:
                blocked.append((p, reason))
                break
        else:
            bid = Bid(p, quote(p))
            if bid not in eligible:
                eligible.append(bid)
    chosen = tuple(select(tuple(eligible), dict(limits)))
    if any(b not in eligible for b in chosen):
        raise ValueError("selector invented an offer")
    if reason := conflict(chosen, limits):
        raise ValueError(reason)
    for bid in eligible:
        if bid not in chosen:
            reason = conflict((*chosen, bid), limits)
            blocked.append((bid.proposal, reason or "not selected"))
    return Decision(chosen, tuple(blocked))
