"""Compare in-dataflow first fit with a unit matching proposal on identical graphs."""

import asyncio
from collections import Counter
from itertools import product

from .lab import program, run
from .matching import Matching


async def compare(workers=1):
    # Disjoint IDs let one closed cut carry the entire finite domain.
    changes = []
    graphs = []
    for mask in range(512):
        base = mask * 3
        graph = {base + r: tuple(base + u for u in range(3) if mask & (1 << (3 * r + u))) for r in range(3)}
        changes.extend((2, u, ()) for u in graph)
        changes.extend((1, (r, pref), u) for r, units in graph.items() for pref, u in enumerate(units))
        graphs.append(graph)

    async with run(program("options"), 2, workers) as cut:
        await cut(*changes)
        owners = await cut.rows("owners")
    actual = {r: u for u, (r, _) in owners}
    assert len(actual) == len(owners)
    counts = Counter()
    for graph in graphs:
        greedy = {}
        for r, units in graph.items():
            free = next((u for u in units if u not in greedy.values()), None)
            if free is not None:
                greedy[r] = free
        assert {r: actual[r] for r in graph if r in actual} == greedy
        maximum, _ = Matching().propose(graph, sticky=False)
        # Verify with a third, exhaustive enumerator. A request can also
        # remain unfilled, so even an edgeless graph has a feasible plan.
        size = max(
            len(set(plan) - {None})
            for plan in product(*[(*v, None) for v in graph.values()])
            if len(set(plan) - {None}) == sum(i is not None for i in plan)
        )
        assert len(maximum) == size
        # Begin with the actual feasible plan. Only attempt augmentation
        # from an unmatched order. No successful path means no change.
        repaired, _ = Matching(graph, greedy).propose(graph, sticky=False)
        assert len(repaired) == size
        assert len(set(repaired.values())) == size
        assert all(u in graph[r] for r, u in repaired.items())
        counts["repaired_without_gain"] += size == len(greedy) and repaired != greedy
        counts["cases"] += 1
        counts["greedy"] += len(greedy)
        counts["maximum"] += size
        counts["improved"] += size > len(greedy)
        counts["churn_without_gain"] += size == len(greedy) and maximum != greedy
    return dict(counts)


if __name__ == "__main__":
    print(asyncio.run(compare()))
