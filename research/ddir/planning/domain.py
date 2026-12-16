"""Enumerate unit assignment problems against independent choices for each job."""

from collections import Counter
from itertools import product

from ..ideas.matching import Matching

IDS = range(3)
ALL = frozenset(product(IDS, repeat=2))
PLANS = [
    frozenset((j, d) for j, d in enumerate(choices) if d is not None)
    for choices in product((*IDS, None), repeat=3)
    if len(set(choices) - {None}) == sum(d is not None for d in choices)
]


def cases():
    for mask in range(512):
        edges = frozenset((j, d) for j, d in ALL if mask & (1 << (3 * j + d)))
        feasible = [p for p in PLANS if p <= edges]
        size = max(map(len, feasible))
        best = [p for p in feasible if len(p) == size]
        for opening in feasible:
            yield edges, opening, best


def compare():
    """Measure avoidable moves by the existing depth-first path search."""
    counts = Counter()
    for edges, opening, best in cases():
        options = {j: tuple(d for d in IDS if (j, d) in edges) for j in IDS}
        repaired, _ = Matching(options, dict(opening)).propose(options, sticky=False)
        assert repaired.items() in best
        cheapest = min(len(opening - plan) for plan in best)
        moved = len(opening - repaired.items())
        counts["cases"] += 1
        counts["repair"] += len(opening) < len(best[0])
        counts["avoidable"] += moved > cheapest
        counts["moved"] += moved
        counts["optimal_moves"] += cheapest
        if len(opening) == len(best[0]):
            for edge in ALL - edges:
                counts["questions"] += 1
                counts["useful"] += any(p <= edges | {edge} and len(p) > len(opening) for p in PLANS)
    return dict(counts)


if __name__ == "__main__":
    print(compare())
