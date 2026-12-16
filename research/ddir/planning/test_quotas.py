"""Compare the residual queries with enumeration, including every single edit."""

from functools import cache
from itertools import combinations, product
from pathlib import Path

from ..ideas.lab import run, trace
from .domain import cases

PROGRAM = Path(__file__).with_name("quotas.ddp").read_text()


@cache
def optima(edges, demand, capacities):
    """Return all largest legal subsets without a graph search."""
    for size in range(len(edges), -1, -1):
        winners = []
        for pairs in combinations(sorted(edges), size):
            if any(sum(j == job for j, _ in pairs) > n for job, n in enumerate(demand)):
                continue
            if any(sum(r == resource for _, r in pairs) > n for resource, n in enumerate(capacities)):
                continue
            winners.append(frozenset(pairs))
        if winners:
            return winners
    raise AssertionError("empty selection is always feasible")


def markets():
    # Each 3x3 unit graph runs once per maximum opening. The classification
    # is independent of which maximum solution the solver happened to pick.
    for edges, opening, best in cases():
        if opening in best:
            yield edges, (1, 1, 1), (1, 1, 1), opening
    # Each 2x3 graph runs under every combination of quotas 1 and 2.
    for mask in range(64):
        edges = frozenset((j, r) for j, r in product(range(2), range(3)) if mask & (1 << (3 * j + r)))
        for limits in product((1, 2), repeat=5):
            demand, capacities = limits[:2], limits[2:]
            yield edges, demand, capacities, optima(edges, demand, capacities)[0]


def inputs_and_answers():
    changes = []
    expected = {k: set() for k in ("forced", "optional", "excluded", "capacity", "useful", "repair")}
    for pool, (edges, demand, capacities, opening) in enumerate(markets()):
        base = 3 * pool
        changes.extend((1, base + j, (pool, q)) for j, q in enumerate(demand))
        changes.extend((2, base + r, (pool, q)) for r, q in enumerate(capacities))
        missing = set(product(range(len(demand)), range(3))) - edges
        for port, pairs in ((3, edges), (4, opening), (5, missing)):
            changes.extend((port, base + j, base + r) for j, r in pairs)

        winners = optima(edges, demand, capacities)
        assert opening in winners
        for j, r in edges:
            count = sum((j, r) in w for w in winners)
            status = "excluded" if not count else "forced" if count == len(winners) else "optional"
            expected[status].add((base + j, base + r))
        for j, r in missing:
            after = optima(edges | {(j, r)}, demand, capacities)
            if len(after[0]) > len(opening):
                expected["useful"].add((base + j, base + r))
        for r in range(3):
            extra = tuple(q + (i == r) for i, q in enumerate(capacities))
            if len(optima(edges, demand, extra)[0]) > len(opening):
                expected["capacity"].add((base + r, pool))
    return changes, expected


@trace
async def test_residual_queries(workers):
    changes, expected = inputs_and_answers()
    async with run(PROGRAM, 5, workers) as cut:
        await cut(*changes)
        for key, rows in expected.items():
            assert await cut.rows(key) == rows, key


@trace
async def test_two_receipts_and_late_remittance(workers):
    async with run(PROGRAM, 5, workers) as cut:
        await cut(
            *((port, i, (0, 1)) for port in (1, 2) for i in (0, 1)),
            *((3, j, r) for j, r in product(range(2), repeat=2)),
            (4, 0, 0),
            (4, 1, 1),
        )
        assert await cut.rows("forced") == set()
        assert len(await cut.rows("optional")) == 4
        # External evidence rules out one of the alternatives. Both
        # recommendations change status while the chosen pairs stay put.
        await cut((3, 0, 1, -1))
        assert await cut.rows("forced") == {(0, 0), (1, 1)}
        assert await cut.rows("excluded") == {(1, 0)}
        await cut((3, 0, 1))
        assert await cut.rows("forced") == set()
        assert len(await cut.rows("optional")) == 4


@trace
async def test_wait_for_repair_and_do_not_sum_opportunities(workers):
    async with run(PROGRAM, 5, workers) as cut:
        # A needs two distinct reviewers. B needs one. Both qualify for
        # either reviewer. One extra review from either would fill the gap.
        await cut(
            (1, 0, (0, 2)),
            (1, 1, (0, 1)),
            (2, 0, (0, 1)),
            (2, 1, (0, 1)),
            *((3, j, r) for j, r in product(range(2), repeat=2)),
            (4, 0, 0),
            (4, 0, 1),
        )
        assert await cut.rows("capacity") == {(0, 0), (1, 0)}
        await cut((2, 1, (0, 1), -1), (2, 1, (0, 2)))
        assert await cut.rows("repair") == {(0, ())}
        for key in ("forced", "optional", "excluded", "capacity", "useful"):
            assert not await cut.rows(key)
        await cut((4, 1, 1))
        assert not await cut.rows("capacity")
        assert await cut.rows("forced") == {(0, 0), (0, 1), (1, 1)}


if __name__ == "__main__":
    _, result = inputs_and_answers()
    print({k: len(v) for k, v in result.items()})
