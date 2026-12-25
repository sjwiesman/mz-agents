"""One ledger decides final decisions, local allocations and provider calls."""

from dataclasses import replace
from datetime import timedelta
from random import Random
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel

from mz_workflows import App, Ctx, Live, require, wait_for
from mz_workflows.sdk.rules import Pool
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.bridge import publish
from mz_workflows_runtime.codec import Update, present, some
from mz_workflows_runtime.deployment import load as load_artifact
from mz_workflows_runtime.evidence import Policy
from mz_workflows_runtime.identities import Account
from tests.rules import allocation_policy, request as supplied

from .desk import drive
from .functions.serial import UNIT, Serial, request


class Limit(BaseModel):
    side: str
    units: Live
    price: Live


def seats(limit: int = 10):
    return App("hall").pool("seats", limit=limit)


def test_every_kind_of_request_shares_one_pool():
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
    limits = app.view("limits", "side", Limit)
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
    wallet, strikes = app.pool("wallet"), app.counter("strikes", window=timedelta(milliseconds=20))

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


def test_an_impossible_refused_hold_does_not_block_another_owner():
    app = App("stock")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", over=limits, limit="units")

    async def scenario(desk):
        desk.live(limits, "h", units=1)
        for owner, units in ("a", 10), ("b", 5):
            desk.allocate(owner, [pool.take("h", units)], resource="r")
            for _ in range(3):
                assert await desk.cut() == []
        desk.live(limits, "h", units=5)
        assert await desk.cut() == ["r"]
        await desk.cut()
        assert await desk.balance("seats/h") == 5
        # The holder leaves. Then its rival fits.
        desk.live(limits, "h", units=10)
        assert await desk.cut() == []
        desk.withdraw("b")
        assert await desk.cut() == ["r"]
        assert await desk.cut() == ["r"]
        await desk.cut()
        assert await desk.balance("seats/h") == 10

    drive(scenario)


@pytest.mark.parametrize("stuck", ["missing", "large"])
def test_a_stuck_newcomer_does_not_block_a_refused_hold(stuck):
    app = App("stuck")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", over=limits, limit="units")

    async def scenario(desk):
        desk.live(limits, "h", units=1)
        desk.allocate("b", [pool.take("h", 5)], resource="r")
        for _ in range(3):
            assert await desk.cut() == []
        units = limits.live("nobody").units if stuck == "missing" else 20
        desk.allocate("a", [pool.take("h", units)], resource="r", wait=True)
        for _ in range(3):
            assert await desk.cut() == []
        assert set(await desk.why()) == {"a"}
        desk.live(limits, "h", units=5)
        assert await desk.cut() == ["r"]
        await desk.cut()
        assert await desk.balance("seats/h") == 5
        assert await desk.why() == {}

    drive(scenario)


@pytest.mark.parametrize("first", ["a", "b"])
def test_one_refused_hold_wins_a_resource(first):
    """Rivals can fit together, use different pools and ask for the same target. The first in line wins."""
    app = App("rivals")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", over=limits, limit="units")
    second = "ab".replace(first, "")

    async def scenario(desk):
        for hall in "ab":
            desk.live(limits, hall, units=0)
        for owner in (first, second):
            desk.allocate(owner, [pool.take(owner, 1)], resource="r")
            for _ in range(3):
                assert await desk.cut() == []
        for hall in "ab":
            desk.live(limits, hall, units=1)
        assert await desk.cut() == ["r"]
        for _ in range(3):
            assert await desk.cut() == []
        assert (await desk.balance(f"seats/{first}"), await desk.balance(f"seats/{second}")) == (1, 0)

    drive(scenario)


def test_a_newcomer_that_loses_a_resource_is_not_refused():
    """Both would fit. The refused hold was here first, and the newcomer's own rules passed."""
    app = App("newcomer")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", over=limits, limit="units")

    async def scenario(desk):
        for hall in "ab":
            desk.live(limits, hall, units=0)
        desk.allocate("b", [pool.take("b", 1)], resource="r")
        for _ in range(3):
            assert await desk.cut() == []
        for hall in "ab":
            desk.live(limits, hall, units=1)
        desk.allocate("a", [pool.take("a", 1)], resource="r")
        assert await desk.cut() == ["r"] and desk.refused == []
        await desk.cut()
        assert (await desk.balance("seats/a"), await desk.balance("seats/b")) == (0, 1)

    drive(scenario)


@pytest.mark.parametrize("size", ["fits", "missing"])
def test_a_refusal_belongs_to_the_owner_whose_rules_failed(size):
    app = App("blame")
    items = app.view("items", "sku", Limit)
    pool = app.pool("seats", limit=10)

    async def scenario(desk):
        desk.allocate("a", [pool.take("h", 15)], resource="r")
        assert await desk.cut() == [] and desk.refused == ["r"]
        await desk.cut()
        units = 5 if size == "fits" else items.live("x").units
        desk.allocate("b", [pool.take("h", units)], resource="r", commit=True)
        if size == "missing":
            for _ in range(3):
                assert await desk.cut() == [] and desk.refused == [] and await desk.settled() == []
            desk.live(items, "x", units=5)
        assert await desk.cut() == ["r"] and desk.refused == []
        assert await desk.settled() == ["r"]
        await desk.cut()
        assert await desk.balance("seats/h") == 5

    drive(scenario)


def test_a_resource_settles_once_in_a_cut():
    """Every operation needs its own entry in the history, so two owners take turns to be refused."""
    app = App("turns")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", over=limits, limit="units")

    async def scenario(desk):
        desk.live(limits, "h", units=10)
        for owner, units in ("a", 15), ("b", 12):
            desk.allocate(owner, [pool.take("h", units)], resource="r")
        for settled in ["r"], ["r"], [], []:
            assert await desk.cut() == [] and await desk.settled() == settled
        desk.live(limits, "h", units=20)
        assert await desk.cut() == ["r"] and await desk.settled() == ["r"]

    drive(scenario)


def test_a_win_and_a_refusal_do_not_share_a_cut():
    pool = seats()

    async def scenario(desk):
        for owner, units in ("a", 15), ("b", 5):
            desk.allocate(owner, [pool.take("h", units)], resource="r")
        assert await desk.cut() == ["r"] and desk.refused == [] and await desk.settled() == ["r"]
        await desk.cut()
        assert await desk.balance("seats/h") == 5

    drive(scenario)


def test_an_impossible_waiter_does_not_hide_a_rival():
    pool = seats()

    async def scenario(desk):
        desk.allocate("a", [pool.take("h", 15)], resource="r", wait=True)
        assert await desk.cut() == []
        desk.allocate("b", [pool.take("h", 5)], resource="r", wait=True)
        assert await desk.cut() == ["r"]
        await desk.cut()
        assert await desk.balance("seats/h") == 5 and await desk.why() == {}

    drive(scenario)


def test_owners_that_commit_the_same_thing_pay_once():
    pool = seats()

    async def scenario(desk):
        for owner in "ab":
            desk.allocate(owner, [pool.take("h", 4)], resource="r", commit=True)
        # Only one of the two pays, so there is room for 5 more in the same cut.
        desk.allocate("c", [pool.take("h", 5)], resource="z", commit=True)
        assert await desk.cut() == ["r", "z"] and desk.refused == [] and await desk.settled() == ["r", "z"]
        for _ in range(3):
            assert await desk.cut() == [] and await desk.settled() == []
        assert await desk.balance("seats/h") == 9

    drive(scenario)


@pytest.mark.parametrize("taken", ["resource", "key", "absent key", "closed resource"])
def test_a_waiter_leaves_the_line_when_a_later_request_takes_what_it_needs(taken):
    app = App("overtaken")
    pool, other = app.pool("seats", limit=10), app.pool("desks", limit=10)

    async def scenario(desk):
        desk.decide("review", [pool.take("h", 6)], review=("yes", "no"))
        await desk.cut()
        # The first request needs 5 and reserves them. The second takes 3 of something else.
        first, second = [pool.take("h", 5)], [other.take("h", 3)]
        if "resource" in taken:
            closed = taken == "closed resource"
            desk.allocate("a", first, resource="r", commit=True, wait=True)
            desk.allocate(
                "b", [other.take("h", 11)] if closed else second, resource="r", commit=True, wait=not closed, defer_ms=2
            )
        elif taken == "key":
            desk.decide("a", first, wait=True, page=("k", "l"))
            desk.decide("b", second, page=("k", "m"), defer_ms=2)
        else:
            desk.decide("a", first, wait=True, absent=("b",))
            desk.decide("b", second, defer_ms=2)
        # The waiter still had its place when this one was tested.
        desk.decide("between", [pool.take("h", 3)], defer_ms=1)
        desk.decide("behind", [pool.take("h", 3)], defer_ms=3)
        ahead = await desk.cut()
        assert "behind" in ahead and "between" in desk.refused and "behind" not in desk.refused
        assert await published(desk) == {}
        await desk.cut()
        assert await desk.balance("seats/h") == 9

    drive(scenario)


@pytest.mark.parametrize("kind", ["decision", "commit"])
@pytest.mark.parametrize("place", [None, 0])
def test_nobody_is_refused_because_of_a_call_without_a_worker_or_a_place(kind, place):
    pool = seats()

    async def scenario(desk):
        desk.ask("busy", lambda: [])
        assert await desk.cut() == ["busy"]
        desk.ask("call", lambda: [pool.take("h", 8)], reserve_after_ms=place)
        await desk.cut()
        if kind == "decision":
            desk.decide("buy", [pool.take("h", 6)])
        else:
            desk.allocate("buy", [pool.take("h", 6)], commit=True)
        for _ in range(3):
            assert await desk.cut() == []
            if place is not None:
                assert desk.refused == ["buy"]
                return
            assert desk.refused == []
        assert await published(desk) == {"buy": [("balance", "seats/h", 6)], "call": [("worker", "", 0)]}
        # Once the call takes the units, the answer is final.
        desk.settle("busy")
        assert await desk.cut() == ["call"]
        assert desk.refused == [] and await desk.cut() == [] and desk.refused == ["buy"]

    drive(scenario, workers=1)


@pytest.mark.parametrize("place", [None, 0])
def test_nobody_is_refused_because_a_call_would_put_units_back(place):
    app = App("low")
    pool, count = app.pool("seats", limit=10), app.counter("signed")

    async def scenario(desk):
        desk.decide("stock", [pool.take("h", 3), count.add("k", 3)])
        desk.ask("busy", lambda: [])
        assert await desk.cut() == ["busy", "stock"]
        desk.ask("call", lambda: [pool.add("h", 2), count.add("k", -2)], reserve_after_ms=place)
        await desk.cut()
        desk.decide("pool", [require(pool.used("h") >= 3)])
        desk.decide("counter", [require(count.count("k") >= 3)])
        assert await desk.cut() == []
        if place is not None:
            assert desk.refused == ["counter", "pool"]
            return
        assert desk.refused == []
        desk.withdraw("call")
        assert await desk.cut() == ["counter", "pool"]

    drive(scenario, workers=1)


def test_products_beyond_the_range_leave_no_room():
    app = App("wide")
    view = app.view("app.limits", "side", Limit)
    cash = app.pool("cash", over=view, limit="units", price="price")

    async def scenario(desk):
        desk.live(view, "k", units=MAX_NUMBER, price=1)
        desk.decide("first", [cash.take("k", 3_000_000_000)])
        assert await desk.cut() == ["first"]
        # The units in use are now worth 12 * 10**18, more than a 64-bit integer holds.
        desk.live(view, "k", price=4_000_000_000)
        desk.decide("one", [cash.take("k", 1)])
        desk.decide("many", [cash.take("k", MAX_NUMBER)])
        assert await desk.cut() == [] and desk.refused == ["many", "one"]
        assert MAX_NUMBER < await desk.balance("cash/k") <= 2 * MAX_NUMBER
        desk.live(view, "k", price=1)
        desk.decide("again", [cash.take("k", 1)])
        assert await desk.cut() == ["again"]
        assert await published(desk) == {}

    drive(scenario)


def test_the_longest_delays_keep_their_order():
    pool = App("late").pool("seats", limit=5, window=timedelta(milliseconds=MAX_NUMBER))

    async def scenario(desk):
        desk.decide("last", [pool.take("h", 5)], wait=True, defer_ms=MAX_NUMBER)
        desk.decide("first", [pool.take("h", 5)], wait=True, reserve_after_ms=MAX_NUMBER)
        assert await desk.cut() == ["first"]
        desk.decide("more", [pool.take("h", 1)])
        assert await desk.cut() == [] and desk.refused == ["more"]

    drive(scenario)


def test_a_test_that_compares_only_constants_says_so():
    pool = seats()
    never = wait_for(pool.left("h") - pool.left("h") >= 1)

    async def scenario(desk):
        desk.decide("sale", [never], wait=True)
        desk.allocate("group", [never, pool.take("h", 1)], wait=True)
        desk.ask("call", lambda: [never])
        assert await desk.cut() == []
        assert await published(desk) == {name: [("never", "", 0)] for name in ("sale", "group", "call")}

    drive(scenario)


def test_a_pool_and_a_live_field_can_share_a_name():
    app = App("names")
    items = app.view("items", "sku", Limit)
    pool = app.pool("items.units", limit=10)

    async def scenario(desk):
        desk.live(items, "h", units=1)
        desk.decide("a", [wait_for(items.live("h").units <= 0), pool.take("h", 11)], wait=True)
        assert await desk.cut() == []
        assert await published(desk) == {"a": [("balance", "items.units/h", 11), ("field", "items.units/h", 0)]}

    drive(scenario)


async def published(desk):
    """The reasons to wait, once the mirror has accepted them."""
    rows = await desk.db.peek("waiting", desk.db.epoch)
    await publish(AsyncMock(), desk.db.epoch, {"waiting": [replace(row, time=desk.db.epoch) for row in rows]})
    return await desk.why()


@pytest.mark.parametrize("wait", [False, True])
def test_rival_owners_have_separate_rows_in_the_mirror(wait):
    app = App("mirror")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", over=limits, limit="units")

    async def scenario(desk):
        desk.live(limits, "h", units=1)
        for owner in "ab":
            desk.allocate(owner, [pool.take("h", 5)], resource="r", wait=wait)
        for _ in range(3):
            assert await desk.cut() == []
        short, missing = ("balance", "seats/h", 5), ("missing", "limits.units/h", 0)
        # A refused hold has its answer, so it is not listed even while nobody could decide it.
        assert await published(desk) == ({"a": [short], "b": [short]} if wait else {})
        desk.pending.append(("blocked_sources", Update("limits", ())))
        assert await desk.cut() == []
        assert await published(desk) == ({"a": [missing], "b": [missing]} if wait else {})
        desk.pending.append(("blocked_sources", Update("limits", (), -1)))
        assert await desk.cut() == []
        assert await published(desk) == ({"a": [short], "b": [short]} if wait else {})
        desk.live(limits, "h", units=5)
        assert await desk.cut() == ["r"]
        await desk.cut()
        assert await published(desk) == {}

    drive(scenario)


@pytest.mark.parametrize("kind", ["sale", "group", "call"])
def test_part_of_an_amount_says_nothing_about_its_sign(kind):
    app = App("partial")
    items = app.view("items", "sku", Limit)
    pool = app.pool("seats", limit=10)

    async def scenario(desk):
        rules = [pool.take("h", items.live("x").units - 5)]
        if kind == "sale":
            desk.decide("a", rules)
        elif kind == "group":
            desk.allocate("a", rules)
        else:
            desk.ask("a", lambda: rules)
        for units, reason in (None, "missing"), (3, "field"):
            if units:
                desk.live(items, "x", units=units)
            assert await desk.cut() == [] and desk.refused == []
            assert await published(desk) == {"a": [(reason, "items.units/x", 0)]}
        desk.live(items, "x", units=9)
        assert await desk.cut() == ["a"]
        await desk.cut()
        assert await desk.balance("seats/h") == 4

    drive(scenario)


@pytest.mark.parametrize("gap", [1, 2])
def test_a_hold_can_change_in_the_next_millisecond(gap):
    pool = seats()

    async def scenario(desk):
        desk.allocate("a", [pool.take("h", 1)], resource="r", target="1")
        assert await desk.cut(10) == ["r"]
        desk.allocate("a", [pool.take("h", 3)], resource="r", target="3")
        assert await desk.cut(10 + gap) == ["r"]
        await desk.cut()
        assert await desk.balance("seats/h") == 3

    drive(scenario)


@pytest.mark.parametrize("price", [-1, None])
@pytest.mark.parametrize("booked", [False, True])
def test_an_empty_pool_needs_its_price_too(price, booked):
    app = App("empty")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("room", over=limits, limit="units", price="price")

    async def scenario(desk):
        desk.live(limits, "h", units=10, price=1)
        if booked:
            desk.allocate("hold", [pool.take("h", 2)])
            assert await desk.cut() == ["hold"]
            await desk.cut()
            desk.withdraw("hold")
            assert await desk.cut() == ["hold"]
        desk.live(limits, "h", price=price)
        desk.decide("reader", [require(pool.left("h") >= 10)])
        desk.allocate("taker", [pool.take("h", 1)])
        for _ in range(2):
            assert await desk.cut() == [] and desk.refused == []
        reason = [("field" if price else "missing", "limits.price/h", 0)]
        assert await published(desk) == {"reader": reason, "taker": reason}
        desk.live(limits, "h", price=1)
        assert await desk.cut() == ["reader", "taker"]

    drive(scenario)


def test_a_negative_price_makes_a_balance_unknown():
    """Units already booked would otherwise count as room that nobody has."""
    app = App("position")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("room", over=limits, limit="units", price="price")

    async def used(desk):
        rows = await desk.db.peek("balances", desk.db.epoch)
        return {row.key[0]: row.value for row in rows if row.key == ("used", Account.POOL_USE(("room", "h")))}

    async def scenario(desk):
        desk.live(limits, "h", units=10, price=1)
        desk.decide("position", [pool.take("h", 6)])
        desk.allocate("hold", [pool.take("h", 2)])
        assert await desk.cut() == ["hold", "position"]
        await desk.cut()
        assert await used(desk) == {"used": 8}
        desk.live(limits, "h", price=-1)
        desk.decide("reader", [require(pool.left("h") >= 15)])
        # The price is an ordinary number to a rule that only tests it.
        desk.decide("rate", [require(limits.live("h").price <= 0)])
        assert await desk.cut() == ["rate"] and desk.refused == []
        assert await desk.why() == {"reader": [("field", "limits.price/h", 0)]}
        assert await used(desk) == {}
        desk.withdraw("hold")
        assert await desk.cut() == ["hold"] and desk.refused == []
        desk.live(limits, "h", price=1)
        assert await desk.cut() == [] and desk.refused == ["reader"]
        assert await used(desk) == {"used": 6}

    drive(scenario)


@pytest.mark.parametrize("kind", ["review", "call"])
def test_a_live_expression_holds_what_it_adds_up_to(kind):
    app = App("sum")
    items = app.view("items", "sku", Limit)
    pool = app.pool("seats", limit=10)

    async def held(desk):
        return {
            m: n
            for (m, a), n in [(r.key, r.value) for r in await desk.db.peek("balances", desk.db.epoch)]
            if a == Account.POOL_USE(("seats", "h"))
        }

    async def scenario(desk):
        desk.live(items, "x", units=10)
        # One take of 15 - 10 and an equal plain one, which must stay two takes.
        rules = [pool.take("h", 15 - items.live("x").units), pool.take("h", 5)]
        if kind == "review":
            # An addition that is still under review gives nobody room.
            desk.decide("first", [rules[0], pool.add("h", items.live("x").units - 7)], review=("yes", "no"))
            assert await desk.cut() == ["first"]
        else:
            desk.ask("first", lambda: rules[:1])
            assert await desk.cut() == ["first"]
        # Only the grant fixes the amount.
        desk.live(items, "x", units=0)
        await desk.cut()
        assert await held(desk) == {"used": 5, "held": 5}
        desk.decide("large", [pool.take("h", 6)])
        assert await desk.cut() == [] and desk.refused == ["large"]
        desk.decide("second", [pool.take("h", 5)])
        assert await desk.cut() == ["second"]
        if kind == "review":
            desk.vote("first", "yes")
        else:
            desk.settle("first")
        await desk.cut()
        await desk.cut()
        assert await desk.balance("seats/h") == (7 if kind == "review" else 10)

    drive(scenario)


def test_equal_takes_with_different_expressions_both_count():
    app = App("equal")
    items = app.view("items", "sku", Limit)
    pool = app.pool("seats", limit=10)

    async def scenario(desk):
        desk.live(items, "x", units=10)
        rules = [pool.take("h", 13 - items.live("x").units), pool.take("h", 3)]
        desk.decide("now", rules)
        assert await desk.cut() == ["now"]
        await desk.cut()
        assert await desk.balance("seats/h") == 6
        desk.decide("later", [*rules[:1], pool.take("h", 1)], review=("yes", "no"))
        assert await desk.cut() == ["later"]
        await desk.cut()
        assert await desk.balance("seats/h") == 10
        desk.vote("later", "yes")
        await desk.cut()
        await desk.cut()
        assert await desk.balance("seats/h") == 10

    drive(scenario)


@pytest.mark.parametrize("kind", ["sale", "group"])
@pytest.mark.parametrize("move", ["take", "add", "price"])
def test_a_negative_amount_moves_nothing(kind, move):
    """A live quantity or price below zero would turn a take into an addition."""
    app = App("negative")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", limit=10)
    priced = app.pool("room", over=limits, limit="units", price="price")
    field = "price" if move == "price" else "units"
    rules = {
        "take": [pool.take("h", limits.live("x").units)],
        "add": [pool.add("h", limits.live("x").units)],
        "price": [priced.take("x", 1)],
    }[move]
    if (kind, move) == ("group", "add"):
        with pytest.raises(ValueError, match="cannot add to a pool"):
            allocation_policy(rules)
        return

    async def scenario(desk):
        desk.live(limits, "x", **{"units": 10, "price": 1, field: -5})
        if kind == "sale":
            desk.decide("odd", rules)
        else:
            desk.allocate("odd", rules)
        assert await desk.cut() == [] and desk.refused == []
        assert await desk.why() == {"odd": [("field", f"limits.{field}/x", 0)]}
        desk.decide("large", [pool.take("h", 15)])
        assert await desk.cut() == [] and desk.refused == ["large"]
        desk.live(limits, "x", **{field: 5})
        assert await desk.cut() == ["odd"]
        await desk.cut()
        sign = -1 if move == "add" else 1
        assert await desk.balance("room/x" if move == "price" else "seats/h") == 5 * sign

    drive(scenario)


def test_a_negative_penalty_is_never_added():
    """Nobody knows what the penalty is worth, so the request is not even refused."""
    app = App("penalty")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", limit=10)

    async def scenario(desk):
        desk.live(limits, "x", units=-5)
        desk.decide("over", [pool.take("h", 11).otherwise(pool.add("fund", limits.live("x").units))])
        assert await desk.cut() == [] and desk.refused == []
        desk.live(limits, "x", units=5)
        assert await desk.cut() == [] and desk.refused == ["over"]
        await desk.cut()
        assert await desk.balance("seats/fund") == -5

    drive(scenario)


def test_a_hold_can_shrink_while_its_price_is_negative():
    app = App("shrink")
    limits = app.view("limits", "side", Limit)
    pool = app.pool("seats", over=limits, limit="units", price="price")

    async def scenario(desk):
        desk.live(limits, "h", units=10, price=1)
        desk.allocate("a", [pool.take("h", 8)])
        assert await desk.cut() == ["a"]
        await desk.cut()
        desk.live(limits, "h", price=-1)
        await desk.cut()
        desk.allocate("a", [pool.take("h", 9)], target="9")
        assert await desk.cut() == [] and desk.refused == []
        desk.allocate("a", [pool.take("h", 3)], target="3")
        assert await desk.cut() == ["a"]
        desk.live(limits, "h", price=1)
        await desk.cut()
        await desk.cut()
        assert await desk.balance("seats/h") == 3

    drive(scenario)


@pytest.mark.parametrize("held", [False, True])
def test_a_recount_clears_the_quantity_that_was_booked(held):
    """The purchase takes a live quantity, which changes before the warehouse is counted again."""

    class Item(BaseModel):
        sku: str
        units: Live

    app = App("warehouse")
    items = app.view("app.items", "sku", Item)

    @app.observable(ttl=timedelta(seconds=1))
    async def count(sku: str) -> int:
        return 0

    @app.action(key="self")
    async def hold(sku: str) -> str:
        return sku

    stock = app.pool("stock", over=count)

    @app.allocation(applied_by=hold)
    def seat(sku: str):
        yield stock.take(sku, items.live(sku).units)

    @app.workflow(over=items, maintain=[seat], commit=[seat, hold])
    async def buy(ctx: Ctx, item: Item) -> str:
        return item.sku

    deployed = load_artifact(app.build_artifact())

    def bind(action, kind):
        rules = supplied(app, seat, "k") if action == "seat" else None
        declared = pb.Declaration(action=action, kind=kind, payload='"k"', rules=rules)
        return Policy(deployed, "buy:k").bind(deployed.functions["buy"], declared)

    async def scenario(desk):
        desk.pending += [
            ("sample_sources", Update("stock", "count")),
            ("observables", Update("count", some(1000))),
        ]
        desk.live(items, "k", units=5)
        desk.bind("order", bind("seat", "maintain" if held else "commit"))
        assert await desk.cut() == ["stock/k"]
        await desk.cut()
        desk.count("stock/k", 10)
        local = bind("seat", "commit").intent.resource
        assert await desk.cut() == [local]
        await desk.cut()
        assert await desk.balance("stock/k") == 5
        # Only the grant fixes the amount.
        desk.live(items, "k", units=7)
        if held:
            desk.bind("order", bind("seat", "commit"))
            assert await desk.cut() == [local]
        purchase = bind("hold", "commit")
        desk.bind("shipping", purchase)
        assert await desk.cut() == [purchase.intent.resource]
        await desk.cut()
        desk.settle(purchase.intent.resource)
        # The purchase was still under way when this cut opened, so the count waits for the next.
        assert await desk.cut() == []
        assert await desk.cut() == ["stock/k"]
        await desk.cut()
        assert await desk.balance("stock/k") == 5
        # A failed count clears nothing. It is kept like any other, so the next one waits until it expires.
        desk.count("stock/k", None)
        assert await desk.cut() == []
        failed = desk.db.epoch
        assert await desk.cut(failed + 999) == [] and await desk.balance("stock/k") == 5
        assert await desk.cut(failed + 1000) == ["stock/k"]
        await desk.cut()
        # A count of zero is as good as any other.
        desk.count("stock/k", 0)
        await desk.cut()
        await desk.cut()
        assert await desk.balance("stock/k") == 0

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
    limits = app.view("limits", "side", Limit)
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
    limits = app.view("limits", "side", Limit)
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


def test_a_decision_can_wait_for_room():
    pool = seats()

    async def scenario(desk):
        desk.decide("held", [pool.take("h", 7)], review=("yes", "no"))
        assert await desk.cut() == ["held"]
        desk.decide("large", [pool.take("h", 6)], wait=True)
        assert await desk.cut() == [] and desk.refused == []
        # Its place keeps every kind of later request out of the three free seats.
        desk.decide("sale", [pool.take("h", 1)], wait=True)
        desk.allocate("group", [pool.take("h", 1)], wait=True)
        desk.ask("call", lambda: [pool.take("h", 1)])
        for _ in range(3):
            assert await desk.cut() == [] and desk.rerun == []
        assert await desk.result("large") is None
        desk.vote("held", "no")
        assert await desk.cut() == ["call", "group", "large", "sale"]
        assert await desk.result("large") == ("yes", "direct")
        await desk.cut()
        assert await desk.balance("seats/h") == 9

    drive(scenario)


def test_a_decision_without_a_place_can_be_passed():
    pool = seats()

    async def scenario(desk):
        desk.decide("held", [pool.take("h", 7)], review=("yes", "no"))
        await desk.cut(1)
        desk.decide("large", [pool.take("h", 6)], wait=True, reserve_after_ms=5)
        assert await desk.cut(2) == []
        desk.decide("early", [pool.take("h", 1)])
        assert await desk.cut(6) == ["early"]
        desk.decide("late", [pool.take("h", 1)])
        assert await desk.cut(7) == [] and desk.refused == ["late"]

    drive(scenario)


@pytest.mark.parametrize("kind", ["decision", "allocation", "call"])
@pytest.mark.parametrize("place", [0, 5, None])
def test_only_a_missing_delay_never_holds_a_place(kind, place):
    """The delay counts from the first attempt, even if the request has a new target since."""
    pool = seats()

    async def scenario(desk):
        def ask(target):
            line = {"wait": True, "reserve_after_ms": place}
            if kind == "decision":
                desk.decide("large", [pool.take("h", 6)], **line)
            elif kind == "allocation":
                desk.allocate("large", [pool.take("h", 6)], target=target, **line)
            else:
                desk.ask("large", lambda: [pool.take("h", 6)], target=target, reserve_after_ms=place)

        desk.decide("held", [pool.take("h", 6)], review=("yes", "no"))
        await desk.cut(1)
        ask("1")
        assert await desk.cut(2) == []
        if kind != "decision":
            ask("2")
        assert await desk.cut(4) == []
        for t in (6, 7, 5000):
            name = f"small{t}"
            desk.decide(name, [pool.take("h", 1)])
            passes = place is None or t < 2 + place
            assert await desk.cut(t) == ([name] if passes else []), t
            assert desk.refused == ([] if passes else [name]), t

    drive(scenario)


def test_a_deferred_decision_lines_up_later():
    pool = seats()

    async def scenario(desk):
        desk.decide("held", [pool.take("h", 10)], review=("yes", "no"))
        await desk.cut(1)
        desk.decide("batch", [pool.take("h", 6)], wait=True, defer_ms=5)
        await desk.cut(2)
        desk.decide("urgent", [pool.take("h", 6)], wait=True)
        await desk.cut(3)
        desk.vote("held", "no")
        assert await desk.cut(4) == ["urgent"]

    drive(scenario)


def test_a_waiting_decision_stops_at_its_deadline():
    app = App("deadline")
    limits = app.view("limits", "side", Limit)
    priced, strikes = app.pool("seats", over=limits, limit="units"), app.counter("strikes")

    async def scenario(desk):
        desk.live(limits, "h", units=1)
        # One waits for room and one for a limit nobody has set.
        desk.decide("short", [priced.take("h", 2)], wait=True, deadline=10)
        desk.decide("unknown", [priced.take("x", 1).otherwise(strikes.add("ann"))], deadline=10)
        desk.decide("fits", [priced.take("h", 1)], wait=True, deadline=10)
        assert await desk.cut(5) == ["fits"]
        assert await desk.cut(9) == [] and desk.refused == []
        assert await desk.names("unknown_now") == ["unknown"]
        # Nothing arrives at 10 except the time.
        assert await desk.cut(10) == [] and desk.refused == ["short", "unknown"]
        assert await desk.result("short") == ("no", "direct")
        desk.live(limits, "h", units=9)
        desk.live(limits, "x", units=9)
        assert await desk.cut(11) == [] and desk.refused == []
        assert await desk.balance("strikes/ann") == 0
        desk.decide("over", [priced.take("h", 1)], wait=True, deadline=10)
        assert await desk.cut(12) == [] and desk.refused == ["over"]

    drive(scenario)


def test_a_price_change_does_not_run_the_worker_again():
    app = App("market")
    rates = app.view("rates", "side", Limit)

    async def scenario(desk):
        desk.live(rates, "eur", price=130)
        desk.decide("pay", [wait_for(rates.live("eur").price <= 120)])
        assert await desk.cut() == []
        desk.live(rates, "eur", price=125)
        assert await desk.cut() == [] and desk.rerun == []
        desk.live(rates, "eur", price=119)
        assert await desk.cut() == ["pay"] and desk.rerun == []

    drive(scenario)


def test_a_changed_read_keeps_the_place():
    pool = seats()

    async def scenario(desk):
        desk.pending += [("tracked", Update("notes")), ("rows", Update(("notes", "n"), "old"))]
        desk.decide("held", [pool.take("h", 10)], review=("yes", "no"))
        await desk.cut()
        desk.decide("first", [pool.take("h", 6)], wait=True, reads=(("notes", "n"),))
        await desk.cut()
        desk.decide("second", [pool.take("h", 6)], wait=True)
        await desk.cut()
        # The room appears as the note changes. The old answer must not be used.
        desk.pending += [("rows", Update(("notes", "n"), "old", -1)), ("rows", Update(("notes", "n"), "new"))]
        assert await desk.cut() == [] and desk.rerun == ["first"]
        desk.decide("first", [pool.take("h", 6)], wait=True, reads=(("notes", "n"),))
        assert await desk.cut() == []
        desk.vote("held", "no")
        assert await desk.cut() == ["first"]

    drive(scenario)


@pytest.mark.parametrize("gone", [True, False])
def test_only_a_confirmed_removal_gives_up_the_place(gone):
    pool = seats()

    async def scenario(desk):
        def ask():
            desk.decide("first", [pool.take("h", 6)], wait=True, reads=(("requests", "first"),))

        desk.pending.append(("tracked", Update("requests")))
        desk.appear("first")
        desk.decide("held", [pool.take("h", 10)], review=("yes", "no"))
        await desk.cut()
        ask()
        await desk.cut()
        desk.decide("second", [pool.take("h", 6)], wait=True)
        await desk.cut()
        if not gone:
            desk.pending.append(("blocked_sources", Update("requests", ())))
        desk.forget("first")
        await desk.cut()
        if not gone:
            desk.pending.append(("blocked_sources", Update("requests", (), -1)))
        desk.appear("first")
        await desk.cut()
        ask()
        assert await desk.cut() == []
        desk.vote("held", "no")
        assert await desk.cut() == (["second"] if gone else ["first"])

    drive(scenario)


def test_a_waiting_decision_runs_again_once_an_absent_key_is_bound():
    pool = seats()

    async def scenario(desk):
        desk.decide("held", [pool.take("h", 10)], review=("yes", "no"))
        await desk.cut()
        desk.decide("careful", [pool.take("h", 5)], wait=True, absent=("other",))
        assert await desk.cut() == [] and desk.rerun == []
        desk.decide("other", [])
        assert await desk.cut() == ["other"]
        assert "careful" in desk.rerun or (await desk.cut() == [] and "careful" in desk.rerun)

    drive(scenario)


def test_a_review_can_time_out():
    pool = seats()

    async def scenario(desk):
        labels = ("yes", "no", "expired")
        for name in ("tie", "early", "silent"):
            desk.decide(name, [pool.take("h", 3)], review=labels, timeout_ms=10)
        assert await desk.cut(5) == ["early", "silent", "tie"]
        desk.decide("next", [pool.take("h", 4)], wait=True)
        desk.vote("early", "yes")
        assert await desk.cut(14) == []
        desk.vote("tie", "yes")
        assert await desk.cut(15) == ["next"]
        assert await desk.result("early") == ("yes", "resolved")
        for name in ("tie", "silent"):
            assert await desk.result(name) == ("expired", "resolved")
        desk.vote("silent", "yes")
        await desk.cut(16)
        assert await desk.result("silent") == ("expired", "resolved")
        assert await desk.balance("seats/h") == 7

    drive(scenario)


def test_a_waiting_decision_sees_a_returned_hold():
    pool = seats()

    async def scenario(desk):
        desk.allocate("group", [pool.take("h", 8)])
        await desk.cut()
        desk.decide("sale", [pool.take("h", 6)], wait=True)
        await desk.cut()
        desk.withdraw("group")
        desk.allocate("other", [pool.take("h", 6)], wait=True)
        assert await desk.cut() == ["group", "sale"]

    drive(scenario)


def test_a_call_that_goes_ahead_without_a_worker_counts_for_that_cut():
    pool = seats()

    async def scenario(desk):
        desk.ask("busy", lambda: [])
        assert await desk.cut() == ["busy"]
        desk.ask("call", lambda: [pool.take("h", 8)], reserve_after_ms=None)
        assert await desk.cut() == []
        desk.decide("sale", [pool.take("h", 6)], wait=True)
        assert await desk.cut() == []
        assert await desk.why() == {"call": [("worker", "", 0)], "sale": [("balance", "seats/h", 6)]}
        assert await desk.balance("seats/h") == 0

    drive(scenario, workers=1)


def test_every_waiting_request_says_why():
    app = App("why")
    limits = app.view("limits", "side", Limit)
    room = app.pool("seats", over=limits, limit="units", price="price")
    fixed, errors = app.pool("desks", limit=4), app.counter("errors")

    async def scenario(desk):
        desk.live(limits, "h", units=10, price=2)
        desk.decide("held", [room.take("h", 4), errors.add("h")], review=("yes", "no"))
        await desk.cut()
        desk.decide("sale", [room.take("h", 3), room.add("h", 1)], wait=True)
        desk.decide("cheap", [wait_for(limits.live("h").price <= 1)])
        desk.allocate("group", [room.take("x", 1), fixed.take("h", 1)], wait=True)
        desk.allocate("calm", [wait_for(errors.count("h") <= 0), fixed.take("h", 1)], wait=True)
        desk.allocate("refused", [fixed.take("h", 5)])
        # Nothing supplies row y, whatever a rule needs it for.
        desk.decide("blind", [require(limits.live("y").price <= 1)])
        desk.allocate("sized", [fixed.take("h", limits.live("y").units)], wait=True)
        desk.ask("lost", lambda: [fixed.take("h", limits.live("y").units)])
        desk.ask("call", lambda: [fixed.take("h", 5), fixed.take("i", 1)])
        assert await desk.cut() == []
        why = {
            "sale": [("balance", "seats/h", 6)],
            "cheap": [("field", "limits.price/h", 0)],
            "group": [("missing", "limits.price/x", 0), ("missing", "limits.units/x", 0)],
            "calm": [("balance", "errors/h", 0)],
            "call": [("balance", "desks/h", 5)],
            "blind": [("missing", "limits.price/y", 0)],
            "sized": [("missing", "limits.units/y", 0)],
            "lost": [("missing", "limits.units/y", 0)],
        }
        assert await desk.why() == why
        # The rows stay the same while other requests come and go.
        desk.decide("small", [fixed.take("h", 1)])
        assert await desk.cut() == ["small"]
        assert await desk.why() == why
        desk.live(limits, "h", units=11, price=1)
        desk.live(limits, "x", units=1, price=1)
        assert await desk.cut() == ["cheap", "group", "sale"]
        left = {"calm", "call", "blind", "sized", "lost"}
        assert set(await desk.why()) == left
        for name in left - {"blind"}:
            desk.withdraw(name)
        desk.live(limits, "y", price=1)
        await desk.cut()
        assert await desk.why() == {}

    drive(scenario)


def test_a_call_can_wait_for_a_worker():
    pool = seats()

    async def scenario(desk):
        for name in ("a", "b", "c"):
            desk.ask(name, (lambda: [pool.take("h", 1)]) if name != "c" else (lambda: []))
        [first] = await desk.cut()
        waiting = {"a", "b", "c"} - {first}
        assert await desk.why() == {name: [("worker", "", 0)] for name in waiting}

    drive(scenario, workers=1)


@pytest.mark.parametrize("seed", range(12))
def test_random_cuts_against_one_queue(seed):
    """Decisions, allocations and calls go in one line ordered by place, whatever options they mix."""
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
            settled = []
            for name in sorted(allocated):
                if random.random() < 0.2:
                    allocated.remove(name)
                    desk.withdraw(name)
                    for balance, n in takes_of[name]:
                        serial.post(balance, UNIT, -n, 0, t)
            for i in range(random.randrange(4)):
                kind = random.choice("123")
                name, units = f"{kind}{t:02}{i}", [random.randrange(20 if kind > "1" else 5) for _ in pools]
                if not any(units):
                    continue
                source = calls if kind == "3" else pools
                takes = [pool.take("k", n) for pool, n in zip(source, units, strict=True) if n]
                line: dict = {"defer_ms": random.choice([0, 0, 4]), "reserve_after_ms": random.choice([0, 3, None])}
                if kind == "1":
                    line["wait"], deadline = random.random() < 0.7, random.choice([None, t + 6])
                    desk.decide(name, takes, deadline=deadline, **line)
                    # The serial model writes no deadline as zero.
                    rows = request(name, takes, deadline=deadline or 0, **line)
                elif kind == "2":
                    desk.allocate(name, takes, wait=True, **line)
                    rows = request(name, takes, wait=True, **line)
                else:
                    desk.ask(name, lambda takes=takes: takes, **line)
                    rows = request(name, takes, wait=True, settles_on="done", **line)
                load(serial, name, rows)
                takes_of[name] = [(f"{pool.name}/k", n) for pool, n in zip(pools, units, strict=True) if n]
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
                line: dict = {"defer_ms": random.choice([0, 4]), "reserve_after_ms": random.choice([0, 3, None])}
                if kind == "1":
                    # A review that is turned down gives everything back.
                    line |= {"wait": random.random() < 0.7, "deadline": random.choice([None, t + 5])}
                    desk.decide(name, takes, review=("yes", "no"), **line)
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
    serial.asks[name] = defer, deadline, terms, posts, present(reserve), timeout
