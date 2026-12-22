"""One ledger decides final decisions, local allocations and provider calls."""

from dataclasses import replace
from random import Random

import pytest
from pydantic import BaseModel

from mz_workflows import App, require, wait_for
from mz_workflows.sdk.rules import UNIT, Pool

from .desk import drive
from .functions.serial import Serial, request


class Limit(BaseModel):
    side: str
    units: int
    price: int


def seats(limit: int = 10):
    return App("hall").pool("seats", limit=limit)


def test_each_pass_counts_the_one_before_it():
    pool = seats()

    async def scenario(desk):
        desk.decide("sale", [pool.take("h", 5)])
        desk.allocate("group", [pool.take("h", 4)], wait=True)
        desk.ask("call", lambda: [pool.take("h", 2)])
        assert await desk.cut() == ["group", "sale"]
        await desk.cut()
        assert await desk.balance("seats/h") == 9
        # The group leaves and the call takes its seats in the same cut.
        desk.withdraw("group")
        assert await desk.cut() == ["call", "group"]
        await desk.cut()
        assert await desk.balance("seats/h") == 7

    drive(scenario)


@pytest.mark.parametrize("waiting", ["group", "call"])
def test_a_new_decision_cannot_pass_a_waiting_request(waiting):
    pool = seats()

    async def scenario(desk):
        desk.ask("first", lambda: [replace(pool, reusable=True).take("h", 6)])
        assert await desk.cut() == ["first"]
        if waiting == "group":
            desk.allocate("group", [pool.take("h", 8)], wait=True)
        else:
            desk.ask("call", lambda: [pool.take("h", 8)])
        assert await desk.cut() == []
        desk.decide("sale", [pool.take("h", 3)])
        assert await desk.cut() == [] and desk.refused == ["sale"]
        desk.settle("first")
        assert await desk.cut() == [waiting]
        desk.decide("small", [pool.take("h", 2)])
        assert await desk.cut() == ["small"]

    drive(scenario)


def test_an_impossible_request_blocks_no_decision():
    pool = seats()

    async def scenario(desk):
        desk.allocate("huge", [pool.take("h", 11)], wait=True)
        desk.ask("vast", lambda: [pool.take("h", 12)])
        assert await desk.cut() == []
        desk.decide("sale", [pool.take("h", 10)])
        assert await desk.cut() == ["sale"]

    drive(scenario)


def test_a_review_holds_until_the_vote():
    app = App("desk")
    limits = app.view("limits", "side", Limit, live=["units", "price"])
    room = app.pool("room", over=limits, limit="units", price="price")

    def trade(shares):
        yield room.take("buy", shares)
        yield room.add("sell", shares)

    async def scenario(desk):
        for side in ("buy", "sell"):
            desk.live(limits, side, units=100, price=1)
        for name in ("won", "lost"):
            desk.decide(name, trade(50), review=("approved", "rejected"))
        assert await desk.cut() == ["lost", "won"]
        await desk.cut()
        assert (await desk.balance("room/buy"), await desk.balance("room/sell")) == (100, 0)
        # The price doubles. A held trade keeps its price, and an approved one does not.
        for side in ("buy", "sell"):
            desk.live(limits, side, price=2)
        await desk.cut()
        assert await desk.balance("room/buy") == 100
        desk.vote("won", "approved")
        desk.vote("lost", "rejected")
        await desk.cut()
        assert (await desk.balance("room/buy"), await desk.balance("room/sell")) == (100, -100)

    drive(scenario)


def test_a_refusal_posts_only_its_own_penalty():
    app = App("bank")
    wallet, strikes = app.pool("wallet"), app.counter("strikes", window_ms=20)

    def pay(cents):
        yield require(strikes.count("ann") <= 0)
        yield wallet.take("ann", cents).otherwise(strikes.add("ann"))

    async def scenario(desk):
        desk.decide("deposit", [wallet.add("ann", 10)])
        assert await desk.cut(10) == ["deposit"]
        desk.decide("over", pay(11))
        await desk.cut(20)
        assert desk.refused == ["over"]
        desk.decide("early", pay(5))
        await desk.cut(30)
        assert desk.refused == ["early"] and await desk.balance("strikes/ann") == 1
        desk.decide("late", pay(5))
        assert await desk.cut(40) == ["late"]

    drive(scenario)


def test_a_refused_hold_is_granted_when_it_fits():
    pool = seats()

    async def scenario(desk):
        desk.allocate("a", [pool.take("h", 7)])
        assert await desk.cut() == ["a"]
        desk.allocate("b", [pool.take("h", 5)])
        desk.allocate("c", [pool.take("h", 5)], commit=True)
        assert await desk.cut() == [] and desk.refused == ["b", "c"]
        await desk.cut()
        assert desk.refused == [] and await desk.names("refusals") == ["b", "c"]
        desk.decide("sale", [pool.take("h", 2)])
        assert await desk.cut() == ["sale"]
        desk.withdraw("a")
        assert await desk.cut() == ["a", "b"]
        await desk.cut()
        # A refused commit is final.
        assert await desk.names("refusals") == ["c"]
        assert await desk.balance("seats/h") == 7

    drive(scenario)


def test_a_refused_hold_keeps_no_place():
    pool = seats()

    async def scenario(desk):
        desk.ask("call", lambda: [replace(pool, reusable=True).take("h", 7)])
        assert await desk.cut() == ["call"]
        desk.allocate("b", [pool.take("h", 5)])
        assert await desk.cut() == [] and desk.refused == ["b"]
        await desk.cut()
        desk.decide("sale", [pool.take("h", 3)])
        assert await desk.cut() == ["sale"]
        desk.settle("call")
        assert await desk.cut() == ["b"]

    drive(scenario)


def test_a_refusal_ends_when_its_owner_leaves():
    pool = seats(1)

    async def scenario(desk):
        desk.allocate("a", [pool.take("h", 2)])
        await desk.cut()
        await desk.cut()
        assert await desk.names("refusals") == ["a"]
        desk.withdraw("a")
        await desk.cut()
        assert await desk.names("refusals") == []

    drive(scenario)


def test_a_resize_is_tested_as_if_the_old_target_were_given_back():
    pool = seats()

    async def scenario(desk):
        desk.allocate("a", [pool.take("h", 4), pool.take("h", 2)])
        desk.decide("sale", [pool.take("h", 3)])
        assert await desk.cut() == ["a", "sale"]
        await desk.cut()
        for target, units, granted in (("8", 8, []), ("7", 7, ["a"]), ("2", 2, ["a"])):
            desk.allocate("a", [pool.take("h", units)], target=target)
            assert await desk.cut() == granted, target
            await desk.cut()
        assert await desk.balance("seats/h") == 5
        assert await desk.names("refusals") == []

    drive(scenario)


def test_a_hold_can_shrink_after_the_limit_falls():
    app = App("shrink")
    limits = app.view("limits", "side", Limit, live=["units"])
    pool = app.pool("seats", over=limits, limit="units")

    async def scenario(desk):
        desk.live(limits, "h", units=10)
        desk.allocate("a", [pool.take("h", 8)])
        assert await desk.cut() == ["a"]
        await desk.cut()
        desk.live(limits, "h", units=5)
        await desk.cut()
        desk.allocate("a", [pool.take("h", 6)], target="6")
        assert await desk.cut() == ["a"]
        await desk.cut()
        desk.allocate("a", [pool.take("h", 7)], target="7")
        assert await desk.cut() == [] and desk.refused == ["a"]

    drive(scenario)


def test_a_missing_limit_decides_nothing():
    app = App("missing")
    limits = app.view("limits", "side", Limit, live=["units"])
    pool = app.pool("seats", over=limits, limit="units")

    async def scenario(desk):
        desk.decide("sale", [pool.take("h", 1), require(pool.used("h") >= 1)])
        desk.allocate("a", [pool.take("h", 1)])
        assert await desk.cut() == [] and desk.refused == []
        assert await desk.names("unknown_now") == ["sale"]
        desk.live(limits, "h", units=1)
        assert await desk.cut() == ["a"]

    drive(scenario)


def test_an_allocation_can_wait_for_a_counter():
    app = App("yard")
    chemicals, food = app.counter("chemicals"), app.counter("food")

    async def scenario(desk):
        desk.allocate("acid", [require(food.count("t") <= 0), chemicals.add("t")])
        assert await desk.cut() == ["acid"]
        desk.allocate("bread", [wait_for(chemicals.count("t") <= 0), food.add("t")])
        assert await desk.cut() == [] and desk.refused == []
        desk.withdraw("acid")
        assert await desk.cut() == ["acid", "bread"]

    drive(scenario)


@pytest.mark.parametrize("seed", range(12))
def test_random_cuts_against_one_queue(seed):
    """The three passes grant what one queue ordered by (place, pass, name) would grant.

    Every waiter holds its place and only calls are deferred. ledger.ddp explains why.
    """
    random = Random(seed)
    pools = [Pool(name, limit=30) for name in ("x", "y")]
    # Calls share the balances but give the units back, so the pools do not fill up for good.
    calls = [replace(pool, reusable=True) for pool in pools]

    async def scenario(desk):
        serial = Serial()
        held: set[str] = set()
        fresh: set[str] = set()
        takes_of: dict[str, list[tuple[str, int]]] = {}
        allocated: set[str] = set()
        for t in range(1, 60):
            quiet = random.random() < 0.3
            settled = []
            if quiet:
                # Allocations give their units back in pass 2, after new decisions.
                for name in sorted(allocated):
                    if random.random() < 0.6:
                        allocated.remove(name)
                        desk.withdraw(name)
                        for account, n in takes_of[name]:
                            serial.post(account, UNIT, -n, 0, t)
            else:
                for i in range(random.randrange(4)):
                    kind = random.choice("123")
                    name, units = f"{kind}{t:02}{i}", [random.randrange(20 if kind > "1" else 2) for _ in pools]
                    if not any(units):
                        continue
                    source = calls if kind == "3" else pools
                    takes = [pool.take("k", n) for pool, n in zip(source, units, strict=True) if n]
                    defer = random.choice([0, 0, 4]) if kind == "3" else 0
                    if kind == "1":
                        desk.decide(name, takes)
                        rows = request(name, takes)
                    elif kind == "2":
                        desk.allocate(name, takes, wait=True, defer_ms=defer)
                        rows = request(name, takes, wait=True, defer_ms=defer)
                    else:
                        desk.ask(name, lambda takes=takes: takes, defer_ms=defer)
                        rows = request(name, takes, wait=True, settles_on="done", defer_ms=defer)
                    load(serial, name, rows)
                    takes_of[name] = [(pool.id("k"), n) for pool, n in zip(pools, units, strict=True) if n]
            for name in sorted(held - fresh):
                if random.random() < 0.4:
                    held.remove(name)
                    desk.settle(name)
                    settled.append((name, "done", 0))
            before = set(serial.decided)
            serial.step(t, settled)
            expected = {n for n in set(serial.decided) - before if serial.decided[n][0] == "granted"}
            granted = {name for name in await desk.cut(t) if name not in before}
            assert granted == expected, t
            allocated |= {name for name in expected if name[0] == "2"}
            # A call settles once its authorization has been a cut of its own.
            fresh = {name for name in expected if name[0] == "3"}
            held |= fresh

    drive(scenario, workers=60)


@pytest.mark.parametrize("seed", range(4))
def test_no_mix_of_options_exceeds_a_limit(seed):
    random = Random(seed)
    pools = [Pool(name, limit=20) for name in ("x", "y")]
    calls = [replace(pool, reusable=True) for pool in pools]

    async def scenario(desk):
        holding: set[str] = set()
        fresh: set[str] = set()
        granted = 0
        for t in range(1, 50):
            for i in range(random.randrange(4)):
                kind = random.choice("123")
                name = f"{kind}{t:02}{i}"
                takes = [p.take("k", random.randint(1, 9)) for p in (calls if kind == "3" else pools)]
                line = {"defer_ms": random.choice([0, 4]), "reserve_after_ms": random.choice([0, 3, None])}
                if kind == "1":
                    # A review that is turned down gives everything back.
                    desk.decide(name, takes, review=("yes", "no"))
                elif kind == "2":
                    desk.allocate(name, takes, wait=True, **line)
                else:
                    desk.ask(name, lambda takes=takes: takes, **line)
            for name in sorted(holding - fresh):
                if random.random() < 0.5:
                    holding.remove(name)
                    if name[0] == "1":
                        desk.vote(name, "no")
                    elif name[0] == "2":
                        desk.withdraw(name)
                    else:
                        desk.settle(name)
            # A withdrawn allocation shows up once more, for giving its units back.
            fresh = {n for n in await desk.cut(t) if n[0] != "2" or n in desk.owners} - holding
            granted += len(fresh)
            holding |= fresh
            for name in ("x", "y"):
                assert await desk.balance(f"{name}/k") <= 20, t
        assert granted > 30

    drive(scenario, workers=60)


def load(serial: Serial, name: str, rows):
    """Give the interpreter the rows that Python would send for one request."""
    terms, posts = [], []
    for channel, row in rows:
        if channel == "asks":
            defer, deadline, reserve, timeout = row.value
        elif channel == "posts":
            posts.append(row.value)
        else:
            terms.append((channel.split("_")[0], *row.value))
    serial.asks[name] = defer, deadline, terms, posts, None if reserve < 0 else reserve, timeout
