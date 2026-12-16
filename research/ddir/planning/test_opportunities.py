"""Check the marginal coverage of one missing edge against complete re-solving."""

from pathlib import Path

from ..ideas.lab import run, trace
from .domain import ALL, IDS, PLANS, cases, compare

PROGRAM = Path(__file__).with_name("opportunities.ddp").read_text()


@trace
async def test_qualification_for_an_already_covered_job(workers):
    # A has Alice, C has Bob. B needs Alice. If Bob qualifies for A,
    # the chain B -> Alice -> A -> Bob -> C -> Carol covers all three.
    async with run(PROGRAM, 5, workers) as cut:
        await cut(
            *((port, i, 0) for port in (1, 2) for i in range(3)),
            (3, 0, 0),
            (3, 1, 0),
            (3, 2, 1),
            (3, 2, 2),
            (4, 0, 0),
            (4, 2, 1),
            (5, 0, 1),
            (5, 2, 0),
        )
        assert await cut.rows("useful") == {(0, 1)}
        # Carol becomes unavailable. No single answer can add capacity.
        await cut((3, 2, 2, -1), (2, 2, 0, -1))
        assert await cut.rows("useful") == set()
        await cut((2, 2, 0), (3, 2, 2))
        assert await cut.rows("useful") == {(0, 1)}
        # Confirming the evidence leaves a solvable exchange.
        await cut((3, 0, 1))
        assert await cut.rows("useful") == set()
        assert await cut.rows("repair") == {(0, ())}
        await cut((4, 0, 0, -1), (4, 2, 1, -1), (4, 1, 0), (4, 0, 1), (4, 2, 2))
        assert await cut.rows("repair") == set()


@trace
async def test_all_three_by_three_graphs_and_feasible_openings(workers):
    changes = []
    repair = set()
    useful = set()
    for pool, (edges, opening, best) in enumerate(cases()):
        base = 3 * pool
        changes.extend((port, base + i, pool) for port in (1, 2) for i in IDS)
        for port, pairs in ((3, edges), (4, opening), (5, ALL - edges)):
            changes.extend((port, base + j, base + d) for j, d in pairs)
        if len(opening) < len(best[0]):
            repair.add((pool, ()))
            continue
        # Solve again with just this one hypothetical edge enabled.
        for j, d in ALL - edges:
            after = max(len(p) for p in PLANS if p <= edges | {(j, d)})
            if after > len(opening):
                useful.add((base + j, base + d))
    async with run(PROGRAM, 5, workers) as cut:
        await cut(*changes)
        assert await cut.rows("repair") == repair
        assert await cut.rows("useful") == useful


def test_reported_counts():
    assert compare() == {
        "cases": 5504,
        "repair": 4480,
        "avoidable": 774,
        "moved": 1959,
        "optimal_moves": 1089,
        "questions": 4365,
        "useful": 1881,
    }
