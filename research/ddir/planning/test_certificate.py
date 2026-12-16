"""Verify exact assignment scores using DDIR and an exhaustive Python oracle."""

from pathlib import Path

from ..ideas.lab import run, trace
from .domain import IDS, cases

PROGRAM = Path(__file__).with_name("certificate.ddp").read_text()


def witness(weights, plan):
    """Recover prices from a known optimum for a three-slot test graph.

    A job assigned to d has price weight(j,d) - price(d). For an
    alternative e, its slot price must cover any remaining shortfall.
    Propagate those lower bounds. At optimality no positive cycle exists,
    so paths of at most three slots suffice, including the initial step
    from an unassigned job. DDIR independently checks the resulting proof.
    """
    matches = dict(plan)
    slots = dict.fromkeys(IDS, 0)
    for _ in IDS:
        for (j, d), w in sorted(weights.items()):
            job = weights[j, matches[j]] - slots[matches[j]] if j in matches else 0
            slots[d] = max(slots[d], w - job)
    return {j: weights[j, d] - slots[d] for j, d in plan}, {d: slots[d] for _, d in plan}


@trace
async def test_certify_weighted_optima_and_rebase(workers):
    batch = []
    rebase = []
    for pool, (edges, opening, best) in enumerate(cases()):
        base = 3 * pool
        # Prefer more fills, then more retained edges, then lower cost.
        # With three jobs and costs in [0,8], 25 dominates every possible
        # cost difference, and 100 dominates 3*25 + 3*8.
        costs = {(j, d): (5 * j + 7 * d + pool) % 9 for j, d in edges}
        plan = min(best, key=lambda m: (-len(m & opening), sum(costs[e] for e in m)))
        weights = {e: 100 + 25 * (e in opening) - costs[e] for e in edges}
        jobs, slots = witness(weights, plan)
        batch.extend((1, base + j, (base + d, w)) for (j, d), w in weights.items())
        batch.extend((2, base + j, base + d) for j, d in plan)
        batch.extend((3, base + j, v) for j, v in jobs.items())
        batch.extend((4, base + d, v) for d, v in slots.items())

        # A newly chosen edge gains the retention bonus at the next
        # decision. Raise just its job price to keep the same proof.
        for j, d in opening ^ plan:
            w = weights[j, d]
            change = 25 if (j, d) in plan else -25
            rebase.extend([(1, base + j, (base + d, w), -1), (1, base + j, (base + d, w + change))])
            if change > 0:
                rebase.extend([(3, base + j, jobs[j], -1), (3, base + j, jobs[j] + 25)])

    async with run(PROGRAM, 4, workers) as cut:
        await cut(*batch)
        assert await cut.rows("certified") == {((), 1)}
        await cut(*rebase)
        assert await cut.rows("certified") == {((), 2)}


@trace
async def test_certificate_is_a_live_view(workers):
    async with run(PROGRAM, 4, workers) as cut:
        await cut((1, 1, (1, 8)), (2, 1, 1), (3, 1, 6), (4, 1, 2))
        assert await cut.rows("certified") == {((), 1)}
        # The cheap alternative is covered. The proof survives this edit.
        await cut((1, 1, (2, 4)))
        assert await cut.rows("certified") == {((), 2)}
        # A value of 7 invalidates this proof but 8 is still optimal.
        await cut((1, 1, (2, 4), -1), (1, 1, (2, 7)))
        assert not await cut.rows("certified")
        await cut((3, 1, 6, -1), (4, 1, 2, -1), (3, 1, 8), (4, 1, 0))
        assert await cut.rows("certified") == {((), 4)}
        # A free slot worth 9 really does beat the incumbent.
        await cut((1, 1, (2, 7), -1), (1, 1, (2, 9)))
        assert not await cut.rows("certified")
        await cut((2, 1, 1, -1), (2, 1, 2), (4, 1, 0, -1), (4, 2, 1))
        assert await cut.rows("certified") == {((), 6)}


@trace
async def test_reject_malformed_proofs(workers):
    async with run(PROGRAM, 4, workers) as cut:
        await cut((1, 1, (1, 8)), (2, 1, 1), (3, 1, 6), (4, 1, 2))
        for delta in (
            [(2, 1, 1)],
            [(3, 1, 6)],
            [(4, 1, 2, -1)],
            [(3, 1, 6, -1), (3, 1, -1), (4, 1, 2, -1), (4, 1, 9)],
            [(3, 1, 6, -1), (3, 1, 7)],
            [(4, 2, 3)],
            [(1, 1, (1, 8), -1)],
            [(1, 2, (1, 7)), (2, 2, 1), (3, 2, 5)],
            [(1, 1, (2, 7)), (2, 1, 2), (4, 2, 1)],
        ):
            await cut(*delta)
            assert not await cut.rows("certified")
            inverse = [(port, k, v, -diff[0] if diff else -1) for port, k, v, *diff in delta]
            await cut(*inverse)
            assert await cut.rows("certified")


@trace
async def test_check_retention_against_opening_before_adopting_a_swap(workers):
    # A holds Alice. B could take either driver. A swap would give the
    # same coverage as a direct fill but would unnecessarily displace A.
    async with run(PROGRAM, 4, workers) as cut:
        await cut(
            (1, 0, (0, 125)),
            (1, 0, (1, 100)),
            (1, 1, (0, 100)),
            (1, 1, (1, 100)),
            (2, 0, 1),
            (2, 1, 0),
            (3, 0, 100),
            (3, 1, 100),
            (4, 0, 0),
            (4, 1, 0),
        )
        assert not await cut.rows("certified")
        await cut(
            (2, 0, 1, -1),
            (2, 1, 0, -1),
            (2, 0, 0),
            (2, 1, 1),
            (3, 0, 100, -1),
            (3, 0, 125),
        )
        assert await cut.rows("certified") == {((), 2)}
