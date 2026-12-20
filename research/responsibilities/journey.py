"""Which responsibility survives an interrupted itinerary? Track money, location and arrival."""

import asyncio
from collections import Counter
from dataclasses import dataclass
from random import Random

from research.agents.model import Tape

from .judgment import PATH, observe


@dataclass(frozen=True)
class Leg:
    origin: str
    destination: str
    depart: int
    arrive: int
    fare: int
    accessible: bool
    fragile: bool


def services(seed):
    """A scheduled network and an independent draw of realized delays/cancellations."""
    rng = Random(848 + seed)
    routes = []
    for origin, dest, start, end, count in (
        ("home", "venue", 2, 10, 4),
        ("home", "hub", 1, 5, 4),
        ("hub", "venue", 5, 13, 7),
    ):
        for i in range(count):
            t = rng.randint(start, end)
            direct = origin == "home" and dest == "venue"
            fragile = rng.random() < 0.5
            cost = rng.randint(310, 480) if direct else rng.randint(80, 180)
            routes.append(
                Leg(
                    origin,
                    dest,
                    t,
                    t + (4 if direct else 2),
                    cost - 30 * fragile,
                    i == 0 or rng.random() < 0.65,
                    fragile,
                )
            )
    reality = [rng.choices((0, 3, None), weights=(6, 2, 2) if leg.fragile else (17, 2, 1))[0] for leg in routes]
    return routes, reality


def options(route, policy, location, time, remaining, deadline):
    """At most one transfer. The traveler must leave a free slot between legs."""
    for i, leg in enumerate(route):
        if leg.origin != location or leg.depart < time or leg.arrive > deadline or leg.fare > remaining:
            continue
        if policy == "accessible" and not leg.accessible:
            continue
        if leg.destination == "venue":
            yield (i,)
        elif policy != "direct":
            for rest in options(route, policy, leg.destination, leg.arrive + 1, remaining - leg.fare, deadline):
                yield (i, *rest)


def choose(routes, paths, strategy, deadline):
    # No planner sees the realized outcomes. A buffer can be a free hedge
    # against a three-slot delay on the first leg.
    def rank(path):
        legs = [routes[i] for i in path]
        cost = sum(leg.fare for leg in legs)
        if strategy == "buffer":
            reliability = 1
            for i, leg in enumerate(legs):
                latest = deadline if i == len(legs) - 1 else legs[i + 1].depart - 1
                reliability *= (0.6 if leg.fragile else 0.85) + (
                    (0.2 if leg.fragile else 0.1) if leg.arrive + 3 <= latest else 0
                )
            return (-round(reliability, 6), cost)
        return (cost, legs[-1].arrive)

    return min(paths, key=rank)


def travel(seed, policy, strategy):
    routes, actual = services(seed)
    budget = 440
    time = 0
    deadline = 14
    location = "home"
    stats = Counter()
    while location != "venue" and time < deadline:
        candidates = list(options(routes, policy, location, time, budget, deadline))
        if not candidates:
            break
        # A preference for reliability cannot silently replace a binding
        # lowest-fare instruction. The unconstrained buffer is a counterfactual.
        selector = strategy
        if strategy == "respect":
            selector = "rebook" if policy == "economy" else "buffer"
        path = choose(routes, candidates, selector, deadline)
        if policy == "economy" and path != choose(routes, candidates, "rebook", deadline):
            lowest = min(sum(routes[k].fare for k in p) for p in candidates)
            stats["overrides"] += int(sum(routes[k].fare for k in path) > lowest)
        budget -= sum(routes[i].fare for i in path)
        assert budget >= 0
        stats["itineraries"] += 1
        for i in path:
            leg = routes[i]
            assert location == leg.origin and (policy != "accessible" or leg.accessible)
            if time > leg.depart:
                # A missed connection is nonrefundable in this fixture.
                stats["missed_connection"] += 1
                break
            if actual[i] is None:
                # Only the cancelled leg is refunded. A stranded downstream
                # booking is nonrefundable. The receipt arrives one slot later.
                budget += leg.fare
                time = leg.depart + 1
                stats["cancelled"] += 1
                break
            location = leg.destination
            time = leg.arrive + actual[i] + int(location != "venue")
        if strategy == "one_shot":
            break
    stats["spent"] = 440 - budget
    stats["arrived"] = int(location == "venue" and time <= deadline)
    stats["late"] = int(location == "venue" and time > deadline)
    return stats


def compare(labels, total=1000):
    # Only travel policies with a resolved instruction enter the booking simulator.
    resolved = [p for p in labels["travel"] if p != "ask"]
    results = {}
    for strategy in ("one_shot", "rebook", "respect", "buffer"):
        stats = Counter()
        for i in range(total):
            stats.update(travel(i, resolved[i % len(resolved)], strategy))
        results[strategy] = dict(stats)
    return results


async def main():
    for name, stats in compare(await observe(Tape(path=PATH))).items():
        print(name, stats)


if __name__ == "__main__":
    asyncio.run(main())
