from itertools import product

from .matching import Matching


def test_warehouse_exchange():
    state = Matching({1: (1, 2), 3: (2, 3), 9: (9,)}, {1: 1, 3: 2, 9: 9})
    assert state.propose({2: (1,)}, sticky=True)[0] == state.held
    assert state.propose({2: (1,)}, sticky=False) == ({1: 2, 2: 1, 3: 3, 9: 9}, {1, 2, 3})
    state.protected.add(1)
    assert state.propose({2: (1,)}, sticky=False)[0] == state.held


def test_every_three_by_three():
    for mask in range(512):
        graph = {r: tuple(u for u in range(3) if mask & (1 << (3 * r + u))) for r in range(3)}
        result, _ = Matching().propose(graph, sticky=False)
        feasible = [
            a
            for a in product(*[(*edges, None) for edges in graph.values()])
            if len(set(a) - {None}) == sum(u is not None for u in a)
        ]
        assert len(result) == max(len(set(a) - {None}) for a in feasible)
        assert all(u in graph[r] for r, u in result.items())
