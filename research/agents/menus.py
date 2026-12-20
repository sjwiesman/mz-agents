"""Combine teams' alternative bundles using the responder slots each would occupy."""

from dataclasses import dataclass
from itertools import product

from .bids import stress
from .dispatch import END, Plan, World, check, optimal, value


@dataclass(frozen=True)
class Bid:
    # The coordinator needs only occupied slots and trusted payoff for selection.
    # The fixture also keeps the plan for independent validation and execution.
    slots: int
    points: int
    plan: Plan


def slots(world: World, plan: Plan):
    return sum(
        1 << (END * "DSN".index(u) + tick)
        for k, t in plan.items()
        for u in world[k].uses
        for tick in range(t, t + world[k].duration)
    )


def menu(team: World):
    """Brute force over job starts and omissions, independent of the time-forward DP."""
    if any(not set(j.after + j.excludes).issubset(team) for j in team.values()):
        raise ValueError("a cross-team dependency needs a broader bid or an explicit constraint")
    choices = [[-1, *range(j.ready, min(j.deadline, END) - j.duration + 1)] for j in team.values()]
    bids = []
    for times in product(*choices):
        p = {k: t for k, t in zip(team, times, strict=True) if t != -1}
        if p and not check(team, p):
            bids.append(Bid(slots(team, p), value(team, p), p))
    # A better or equal outcome needing a subset of slots dominates
    # only when no one else cares how the team gets that outcome.
    keep = []
    for b in sorted(bids, key=lambda b: (-b.points, b.slots.bit_count(), sum(b.plan.values()), b.slots)):
        if b.points and not any(old.slots & b.slots == old.slots for old in keep):
            keep.append(b)
    return keep


def menus(world: World):
    return [
        menu({k: j for k, j in world.items() if j.team == team}) for team in sorted({j.team for j in world.values()})
    ]


def choose(options: list[list[Bid]], count: int | None = None):
    """One bundle or none per team. Prune branches that cannot improve the winner."""
    choices = [team[:count] for team in options]
    remaining = [0] * (len(choices) + 1)
    for i in reversed(range(len(choices))):
        remaining[i] = remaining[i + 1] + (choices[i][0].points if choices[i] else 0)
    best = 0
    winner = {}

    def visit(i, occupied, score, plan):
        nonlocal best, winner
        if score + remaining[i] <= best:
            return
        if i == len(choices):
            best, winner = score, plan
            return
        for bid in choices[i]:
            if not occupied & bid.slots:
                visit(i + 1, occupied | bid.slots, score + bid.points, plan | bid.plan)
        visit(i + 1, occupied, score, plan)

    visit(0, 0, 0, {})
    return winner


def sweep(urgent=False, count=100):
    rows = []
    for seed in range(10, 10 + count):
        world = stress(seed, urgent)
        options = menus(world)
        row = {k: value(world, choose(options, k)) for k in (1, 3, 8, None)}
        assert row[None] == value(world, optimal(world))
        rows.append((row, sum(map(len, options))))
    for k in (1, 3, 8, None):
        print(k, sum(r[k] for r, _ in rows), "wins", sum(r[k] == r[None] for r, _ in rows))
    print("total bundles", sum(n for _, n in rows), "largest menu set", max(n for _, n in rows))
    return rows


if __name__ == "__main__":
    for urgent in (False, True):
        print("urgent", urgent)
        sweep(urgent)
