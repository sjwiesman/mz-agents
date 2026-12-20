"""Do independent teams have to share their entire plan? Try bids based on the cost of waiting."""

from dataclasses import replace
from random import Random

from .dispatch import END, Plan, World, advance, available, dispatch, fits, incidents, local, optimal, value


def pressure(world: World, plan: Plan, now: int, eager: bool):
    """For each team's preferred starts, measure value lost by refusing that start now."""
    for team in sorted({j.team for j in world.values()}):
        own = {k: j for k, j in world.items() if j.team == team}
        prefix = {k: t for k, t in plan.items() if k in own}
        best = optimal(own, prefix, now, eager=eager)
        for k, t in best.items():
            if t != now:
                continue
            delayed = own | {k: replace(own[k], ready=now + 1)}
            loss = value(own, best) - value(delayed, optimal(delayed, prefix, now))
            assert loss >= 0
            yield k, loss


def auction(world: World, priced=True, eager=False) -> Plan:
    """Teams know their own accepted starts. Only the dispatcher sees other teams' occupations."""
    plan = {}
    done = frozenset()
    busy = ()
    for t in range(END):
        offers = dict(pressure(world, plan, t, eager))
        allowed = available(world, t, done, busy)
        chosen = ""
        for k in sorted(offers, key=lambda k: (-offers[k] if priced else 0, -world[k].points, world[k].deadline, k)):
            if k in allowed and fits(world, chosen, k):
                chosen += k
                plan[k] = t
        done, busy = advance(world, t, done, busy, chosen)
    return plan


def stress(seed, urgent):
    jobs = incidents(seed)
    if urgent:
        rng = Random(seed)
        # Same structure, but a much higher penalty if one business service misses its deadline.
        key = rng.choice("BFH")
        jobs[key] = replace(jobs[key], points=150)
    return jobs


def measure(seed, urgent):
    jobs = stress(seed, urgent)
    plans = {
        "greedy": dispatch(jobs),
        "static": dispatch(jobs, local(jobs)),
        "replan": auction(jobs, False),
        "bid": auction(jobs),
        "eager": auction(jobs, False, True),
        "eager_bid": auction(jobs, True, True),
        "global": optimal(jobs),
    }
    return {name: value(jobs, p) for name, p in plans.items()}


def sweep(urgent=False, count=100):
    rows = {seed: measure(seed, urgent) for seed in range(10, 10 + count)}
    for key in next(iter(rows.values())):
        total = sum(r[key] for r in rows.values())
        worst = min(rows, key=lambda s: rows[s][key] / rows[s]["global"])
        print(key, total, "worst", worst, rows[worst][key], rows[worst]["global"], flush=True)
    return rows


if __name__ == "__main__":
    for urgent in (False, True):
        print("urgent", urgent)
        sweep(urgent)
