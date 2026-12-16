from .compare import compare
from .lab import program, run, trace
from .matching import Matching


@trace
async def test_all_unit_graphs(workers):
    assert await compare(workers) == {
        "cases": 512,
        "greedy": 1141,
        "maximum": 1236,
        "improved": 95,
        "churn_without_gain": 119,
        "repaired_without_gain": 0,
    }


@trace
async def test_plan_to_publication(workers):
    state = Matching({1: (1, 2), 3: (2, 3)}, {1: 1, 3: 2})
    old = [(3, i, u) for i, u in state.held.items()]
    async with run(program("promotion"), 5, workers) as cut:
        allowed = [(1, r, u) for r, units in state.options.items() for u in units]
        await cut(*allowed, (2, (), 1), (4, (), 1), *old)
        plan, _ = state.propose({2: (1,)}, sticky=False)
        await cut(
            (1, 2, 1),
            (2, (), 1, -1),
            (2, (), 2),
            (4, (), 1, -1),
            (4, (), 2),
            *[(3, i, u, -1) for i, u in state.held.items()],
            *[(3, i, u) for i, u in plan.items()],
            (5, 1, (1, 1)),
        )
        assert await cut.rows("plan") == {(1, (2, 2)), (2, (1, 2)), (3, (3, 2))}
        assert not await cut.rows("committed")
        await cut((5, 1, (2, 2)))
        assert await cut.rows("committed") == {(1, (2, 2))}
