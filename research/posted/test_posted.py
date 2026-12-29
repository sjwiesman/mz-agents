"""Compare random histories of one stock item with a serial model, without a worker or Materialize.

The model is one line: available = what the view reports - sum(max(0, units - posted)).
"""

from collections import Counter
from random import Random

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live
from mz_workflows_runtime.codec import Update

from .program import POSTED, drive, patch

ACCOUNT = "stock/x"


class Stock(BaseModel):
    sku: str
    units: Live


app = App("shop")
inventory = app.view("inventory", "sku", Stock)
stock = app.pool("stock", over=inventory, limit="units")


class Shop:
    def __init__(self, desk):
        self.desk, self.net, self.rows = desk, 0, {}

    def report(self, net: int):
        self.net = net
        self.desk.live(inventory, "x", units=net)

    def post(self, order: str, units: int):
        """The row of one order says how much of it the view leaves out. Zero removes the row."""
        for n, diff in ((self.rows.get(order, 0), -1), (units, 1)):
            if n:
                self.desk.pending.append(("posted", Update((order, ACCOUNT), n, diff)))
        self.rows[order] = units

    def ask(self, order: str, units: int, *, commit: bool = False):
        self.desk.allocate(order, [stock.take("x", units)], target=str(units), commit=commit)

    async def used(self) -> int:
        return sum(row.value for row in await self.desk.db.peek("used_now", self.desk.db.epoch, ACCOUNT))


async def history(desk, rng: Random, steps: int, seen: Counter):
    shop, orders = Shop(desk), 0
    legs: dict[str, int] = {}
    paid: set[str] = set()
    posted: dict[str, int] = {}

    def owed(order: str) -> int:
        return max(0, legs[order] - posted.get(order, 0))

    shop.report(rng.randint(5, 15))
    await desk.cut()
    for _ in range(steps):
        op = rng.choice(
            [
                "hold",
                "commit",
                "resize",
                "pay",
                "withdraw",
                "ship",
                "ship",
                "restock",
                "other",
                "early",
                "void",
                "forget",
            ]
        )
        held = [o for o in legs if o not in paid]
        due = [o for o in legs if owed(o)]
        finished = [o for o in legs if o in paid and not owed(o) and shop.rows.get(o)]
        # The order to decide in this cut, how many units it wants and whether it is a commit.
        want = None
        orders += 1
        if op in ("hold", "commit"):
            want = f"o{orders}", rng.randint(1, 6), op == "commit"
        elif op == "early" and shop.net > 4:
            # The view sees a sale before anything was set aside for it, and perhaps for another amount.
            order, units = f"o{orders}", rng.randint(1, 4)
            shop.report(shop.net - units)
            shop.post(order, units)
            posted[order] = units
            want = order, max(1, units + rng.randint(-2, 2)), rng.random() < 0.5
        elif op == "resize" and held:
            order = rng.choice(held)
            want = order, rng.choice([n for n in range(1, 9) if n != legs[order]]), False
        elif op == "pay" and held:
            order = rng.choice(held)
            want = order, legs[order], True
        elif op == "withdraw" and held:
            # Somebody else asks for the units in the same cut.
            order = rng.choice(held)
            desk.withdraw(order)
            del legs[order]
            want = f"o{orders}", max(1, shop.net - sum(map(owed, legs)) + rng.randint(-1, 2)), True
        elif op == "ship" and due:
            # The same report can hide a restock.
            order = rng.choice(due)
            units = rng.randint(1, owed(order))
            posted[order] = posted.get(order, 0) + units
            shop.post(order, posted[order])
            shop.report(shop.net - units + rng.choice([0, 0, 3]))
            seen["shipped in full" if not owed(order) else "shipped in part"] += 1
            seen["shipped while held"] += order not in paid
        elif op == "void" and due and (order := rng.choice(due)) in paid:
            # What will never ship is posted without any change to the stock.
            posted[order] = legs[order]
            shop.post(order, posted[order])
        elif op == "restock":
            shop.report(shop.net + rng.randint(1, 5))
        elif op == "other":
            # Another channel sells, and the view cannot say for whom.
            shop.report(max(0, shop.net - rng.randint(1, 3)))
        elif op == "forget" and finished:
            await desk.cut()
            shop.post(rng.choice(finished), 0)
        else:
            continue
        seen[op] += 1
        if want:
            order, units, commit = want
            before = owed(order) if order in legs else 0
            after = max(0, units - posted.get(order, 0))
            fits = after <= before or sum(map(owed, legs)) - before + after <= shop.net
            shop.ask(order, units, commit=commit)
            ahead = await desk.cut()
            assert (order in ahead) == fits, (op, want, shop.net, legs, posted)
            seen["granted" if fits else "refused"] += 1
            if fits:
                legs[order] = units
                paid |= {order} if commit else set()
            elif not commit:
                desk.withdraw(order)
                legs.pop(order, None)
                await desk.cut()
        else:
            await desk.cut()
        assert await shop.used() == sum(map(owed, legs)), (op, shop.net, legs, posted)
    await desk.cut()
    # Only commits that the view has yet to leave out in full take space.
    kept = {row.key[0] for row in await desk.db.peek("unposted_now", desk.db.epoch)}
    assert kept == {o for o in paid if owed(o)}


def explore(seeds: range, program: str = POSTED) -> Counter:
    seen: Counter = Counter()
    for seed in seeds:
        drive(lambda desk, seed=seed: history(desk, Random(seed), 60, seen), program)
    return seen


@pytest.mark.parametrize("first", range(0, 40, 10))
def test_random_histories_match_the_model(first):
    seen = explore(range(first, first + 10))
    print(dict(seen))
    assert min(seen[k] for k in ("granted", "refused", "shipped in part", "shipped while held", "early", "forget")) > 0


CREDIT = 'join(posted, ((_, a), (n, p)) -> ((a, ""), (0, (n, p) min) sub))'
MUTANTS = {
    "keep a charge that was posted": ("booked + reconcile + discharge", "booked + reconcile"),
    "ignore a partial shipment": ("let units_open = booked_open + credit_open +", "let units_open = booked_open +"),
    "ignore a sale before its commit": ("credits + covers + change_rules", "credits + change_rules"),
    "credit more than was taken": (
        f"let credit_open = hold_legs + unposted_open | {CREDIT}",
        f"let credit_open = hold_legs + unposted_open | {CREDIT.replace('(n, p) min', 'p')}",
    ),
    "forget a partial shipment": ("filter((_, (n, p)) -> (p, n) ge)", "filter((_, (n, p)) -> (p, 0) gt)"),
    "give back what already shipped": ("let given_back = net_by_resource(r", "let given_back = change_by_resource(r"),
}


@pytest.mark.parametrize("name", MUTANTS)
def test_the_model_notices(name):
    with pytest.RaisesGroup(AssertionError, allow_unwrapped=True, flatten_subgroups=True):
        explore(range(20), patch(POSTED, *MUTANTS[name]))


@pytest.mark.parametrize(
    ("track", "available", "granted"), [(False, [10, 8, 8, 6, 11], False), (True, [10, 8, 8, 8, 13], True)]
)
def test_a_sale_and_a_restock(track, available, granted):
    async def scenario(desk):
        shop, found = Shop(desk), []

        async def cut():
            await desk.cut()
            found.append(shop.net - await shop.used())

        shop.report(10)
        await cut()
        shop.ask("A", 2)
        await cut()
        shop.ask("A", 2, commit=True)
        await cut()
        shop.report(8)
        if track:
            shop.post("A", 2)
        await cut()
        shop.report(13)
        await cut()
        assert found == available
        shop.ask("B", 12, commit=True)
        assert (await desk.cut() == ["B"]) == granted

    drive(scenario)


@pytest.mark.parametrize(("first", "units", "granted"), [("stock", 5, False), ("posting", 9, True)])
def test_halves_of_a_sale_that_arrive_apart_mislead_the_engine(first, units, granted):
    """Six are left either way. Five would fit and nine would not."""

    async def scenario(desk):
        shop = Shop(desk)
        shop.report(10)
        shop.ask("A", 4, commit=True)
        assert await desk.cut() == ["A"]
        if first == "stock":
            shop.report(6)
        else:
            shop.post("A", 4)
        shop.ask("B", units, commit=True)
        assert (await desk.cut() == ["B"]) == granted

    drive(scenario)
