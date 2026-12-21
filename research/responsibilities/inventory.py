"""Can we commit to fulfill a flexible order before missing transfer receipts settle?"""

from collections import Counter
from dataclasses import dataclass
from itertools import product
from random import Random

# One supplier owns two depots. A missing receipt is either no change or
# this entire signed delta. A transfer has one identity on both legs.
type Move = tuple[int, int]
type Stock = tuple[int, int]


@dataclass(frozen=True)
class Capacity:
    east: int
    west: int
    total: int

    def covers(self, demand):
        e, w, flexible = demand
        return e <= self.east and w <= self.west and e + w + flexible <= self.total


def prove(stock: Stock, moves: list[Move]):
    """Minimize each constraint separately over all possible provider replies."""
    e, w = stock
    return Capacity(
        e + sum(min(0, x) for x, _ in moves),
        w + sum(min(0, y) for _, y in moves),
        e + w + sum(min(0, x + y) for x, y in moves),
    )


def outcomes(stock, moves):
    for mask in product((0, 1), repeat=len(moves)):
        e, w = stock
        for active, (x, y) in zip(mask, moves, strict=True):
            if active:
                e += x
                w += y
        yield e, w


def possible(actual, demand):
    """Independent check. Try every split of flexible orders across the sites."""
    e, w, flexible = demand
    return any(e + k <= actual[0] and w + flexible - k <= actual[1] for k in range(flexible + 1))


def admit(capacity, requests, *, independent=False):
    # Admit against the whole portfolio. A service that reads availability
    # independently for every request can approve a jointly infeasible set.
    used = [0, 0, 0]
    for kind in requests:
        proposed = [0, 0, 0] if independent else used.copy()
        proposed[kind] += 1
        if capacity.covers(proposed):
            used[kind] += 1
    return tuple(used)


def scenarios(suppliers=100):
    rng = Random(501)
    for _ in range(suppliers):
        stock = (20, 20)
        moves = rng.choices(((-1, 1), (1, -1), (0, -1), (-1, 0)), weights=(4, 4, 1, 1), k=16)
        requests = rng.choices((0, 1, 2), weights=(1, 1, 3), k=50)
        actual = list(stock)
        for x, y in moves:
            if rng.randrange(2):
                actual[0] += x
                actual[1] += y
        yield stock, moves, requests, (actual[0], actual[1])


def compare(suppliers=100):
    stats = {p: Counter() for p in ("independent", "separate", "shared", "informed")}
    for stock, moves, requests, actual in scenarios(suppliers):
        joint = prove(stock, moves)
        # Forgetting the link between the debit and credit is conservative.
        separate = Capacity(joint.east, joint.west, joint.east + joint.west)
        informed = Capacity(*actual, sum(actual))
        for policy, capacity in (
            ("independent", joint),
            ("separate", separate),
            ("shared", joint),
            ("informed", informed),
        ):
            orders = admit(capacity, requests, independent=policy == "independent")
            stats[policy]["promised"] += sum(orders)
            stats[policy]["infeasible"] += int(not possible(actual, orders))
            stats[policy]["flexible"] += orders[2]
    return {k: dict(v) for k, v in stats.items()}


if __name__ == "__main__":
    print(compare())
