"""Local proposal and counteroffer rounds. Only suppliers allocate their own stock."""

from collections import Counter
from dataclasses import dataclass
from random import Random


@dataclass(frozen=True)
class Buyer:
    value: int
    cap: int
    sources: tuple[int, ...]


def accounts(size):
    rng = Random(409)
    return [Buyer(rng.randint(21, 80), rng.randint(13, 20), tuple(rng.sample(range(20), 6))) for _ in range(size)]


def negotiate(people, day, age, policy, quota):
    """A supplier quotes a list price and can concede to a buyer's cap down to a fixed floor.

    Buyers prefer a lower final price, then a lower supplier ID. A tentative
    acceptance may be displaced. No permanent order exists until convergence.
    """
    floor = [9 + (i + day // 3) % 5 for i in range(20)]

    def quote(buyer, supplier):
        reserve = floor[supplier]
        if policy == "posted":
            return reserve + 4
        return min(reserve + 4, buyer.cap) if reserve <= buyer.cap else reserve

    options = [sorted((quote(b, s), s) for s in b.sources if quote(b, s) <= b.cap) for b in people]
    held = [[] for _ in floor]
    cursor = [0] * len(people)
    open_buyers = list(range(len(people)))

    def rank(i):
        return (-age[i] if policy == "age" else 0, -people[i].value, i)

    stats = Counter()
    while open_buyers:
        stats["rounds"] += 1
        competing = [list(winners) for winners in held]
        for i in open_buyers:
            if cursor[i] >= len(options[i]):
                continue
            price, s = options[i][cursor[i]]
            cursor[i] += 1
            stats["proposals"] += 1
            stats["concessions"] += int(price < floor[s] + 4)
            competing[s].append(i)
        open_buyers = []
        for s, offers in enumerate(competing):
            ranked = sorted(offers, key=rank)
            stats["displacements"] += len(set(held[s]) - set(ranked[:quota]))
            held[s] = ranked[:quota]
            if policy != "one":
                open_buyers.extend(i for i in ranked[quota:] if cursor[i] < len(options[i]))
    orders = {}
    for s, winners in enumerate(held):
        assert len(winners) <= quota
        for i in winners:
            price = quote(people[i], s)
            assert i not in orders and floor[s] <= price <= people[i].cap
            orders[i] = (s, price)
            stats["surplus"] += people[i].value - price
    assert stats["proposals"] <= 6 * len(people)
    return orders, stats


def month(policy, size=1000, days=30):
    people = accounts(size)
    age = [0] * size
    filled = [0] * size
    stats = Counter()
    for day in range(days):
        orders, row = negotiate(people, day, age, policy, max(1, size * 34 // 1000))
        stats["max_rounds"] = max(stats["max_rounds"], row["rounds"])
        stats.update(row)
        for i in range(size):
            filled[i] += int(i in orders)
            age[i] = 0 if i in orders else age[i] + 1
        stats["longest_miss"] = max(stats["longest_miss"], max(age))
    return dict(stats, orders=sum(filled), never_served=filled.count(0), min_orders=min(filled))


if __name__ == "__main__":
    for mode in ("posted", "one", "value", "age"):
        print(mode, month(mode))
