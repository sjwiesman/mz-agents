"""What the compiler sends to the ledger, what it counts, and how the ledger's answers reach the mirror."""

import asyncio
import json
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live, require, wait_for
from mz_workflows_runtime.bridge import publish
from mz_workflows_runtime.codec import NONE, Update, present, some
from mz_workflows_runtime.identities import Account, RuleFact, account_name, fact_name
from mz_workflows_runtime.inputs import WaitReason
from mz_workflows_runtime.rules import Ending, Operand, PostingChange, PostingEvent, Rule, live
from mz_workflows_runtime.sizes import policy_size
from tests.ddir.desk import drive
from tests.rules import allocation_policy, call_policy, decision_policy


class Limit(BaseModel):
    units: Live
    price: Live


def test_equal_policies_have_one_order():
    """The engine compares policies, so only the rules may matter and not how a worker spells them."""
    app = App("order")
    limits, log = app.view("v", "k", Limit), app.counter("log", window=timedelta(milliseconds=5))
    pool, desks = app.pool("room", over=limits, limit="units", price="price"), app.pool("desks", limit=9)
    # The first of these is below the second by code point and by UTF-8 bytes, but above it by UTF-16 units.
    low, high = "\uff61", "\U0001f69a"
    first, second = limits.live(low).units, limits.live(high).units
    moves = [log.add(high), log.add(low), log.add("a", 2), log.add("a", 10), log.add("a", 2)]
    line = {"accept": "yes", "release": ["no"]}

    one = decision_policy([require(first + second * 2 <= 7), *moves, log.add("a", when="no")], **line)
    two = decision_policy([log.add("a", when="no"), *reversed(moves), require(second * 2 + first <= 7)], **line)
    assert one and one == two
    assert [test.operand.payload for test in one.conditions] == [
        RuleFact.UNIT(),
        live("v", "units", low),
        live("v", "units", high),
    ]
    held = [
        (account_name(post.account), post.units) for post in one.postings if post.event == PostingEvent.WHILE_HELD()
    ]
    # Equal moves add up to 4, which comes before 10 as a number.
    assert held == [("log/a", 4), ("log/a", 10), (f"log/{low}", 1), (f"log/{high}", 1)]
    assert [present(post.lasts) for post in one.postings if post.account.payload == ("log", "a")] == [
        None,
        None,
        5,
        5,
        5,
    ]

    # The checks have the first numbers in their order, then each pool key in the order of its first take.
    found = decision_policy([pool.take(high, 1), desks.take("a", 1), pool.take(low, 1), require(first <= 1)])
    assert found
    balances = [test for test in found.conditions if Operand.of(test.operand) is Operand.BALANCE]
    tested = {test.condition: account_name(test.operand.payload) for test in balances}
    assert tested == {1: f"room/{high}", 2: "desks/a", 3: f"room/{low}"}
    # The sizes follow, by their facts and not by when the rules mention them.
    assert [(size.number, fact_name(size.fact)) for size in found.sizes] == [
        (4, f"v.price/{low}"),
        (5, f"v.price/{high}"),
    ]


def test_a_label_is_data():
    """A review can end with the words that a call uses, or that the sizes count for another event."""
    app = App("labels")
    log = app.counter("log")
    called = call_policy([log.add("a", when="done")])
    voted = decision_policy([log.add("a", when="done")], accept="yes", release=["done"])
    assert called and voted
    ends = [post.event.payload for policy in (called, voted) for post in policy.postings]
    assert [Ending.of(end) for end in ends] == [Ending.CALL_ENDED, Ending.REVIEW_ENDED]
    assert ends[0] != ends[1] and policy_size(called) == policy_size(voted) == 32 + 5 + 4

    async def scenario(desk):
        for name in ("a", "b"):
            desk.decide(
                name, [log.add(name, 3, when="done"), log.add(name, 5, when="failed")], review=("yes", "done", "failed")
            )
        await desk.cut()
        desk.vote("a", "done")
        desk.vote("b", "failed")
        await desk.cut()
        await desk.cut()
        assert (await desk.balance("log/a"), await desk.balance("log/b")) == (3, 5)

    drive(scenario)


def test_what_a_policy_counts():
    """docs/protocol.md has these numbers. A term counts 32 and then its texts, however the rows store it."""
    app = App("sizes")
    limits = app.view("v", "k", Limit)
    # The balance room/A has 6 bytes and the price v.price/A has 9, as has the limit v.units/A.
    room = app.pool("room", over=limits, limit="units", price="price")
    strikes = app.counter("strikes", window=timedelta(milliseconds=5))

    priced = decision_policy([room.take("A", 3)])
    # The limit, the price and the balance refuse. The unit lands at the price, which is a size of its own.
    assert priced and policy_size(priced) == 2 * (32 + 9 + 6) + (32 + 6 + 6) + (32 + 6 + 5 + 9) + (32 + 9 + 4)
    waiting = call_policy([room.take("A", 3)])
    ends = (32 + 6 + 4 + 9) + (32 + 6 + 4 + 9) + (32 + 6 + 6 + 9)
    assert waiting and policy_size(waiting) == 2 * (32 + 9) + (32 + 6) + ends + (32 + 9 + 4)
    # An allocation names the pool key in each term of its condition, and in the size of the price.
    kept = allocation_policy([room.take("A", 3)])
    test = 2 * (32 + 9 + 6 + 6) + (32 + 6 + 6 + 6)
    assert policy_size(kept) == test + (32 + 6 + 5 + 9) + (32 + 9 + 4 + 6)

    # Each penalty belongs to its condition, so equal penalties of two conditions count twice.
    fined = decision_policy([require(strikes.count(k) <= 0).otherwise(strikes.add("A")) for k in "AB"])
    assert fined and policy_size(fined) == 2 * (32 + 9 + 6) + 2 * (32 + 9 + 6)
    assert [post.event for post in fined.postings] == [PostingEvent.ON_REFUSAL(0), PostingEvent.ON_REFUSAL(1)]
    # A penalty in a priced pool gives units back at the price, and that price must not be negative.
    given = decision_policy([require(strikes.count("A") <= 0).otherwise(room.add("A", 2))])
    assert given and policy_size(given) == (32 + 9 + 6) + (32 + 6 + 6 + 9) + (32 + 9 + 4)
    [post] = given.postings
    assert (post.units, post.change, post.lasts) == (-2, PostingChange.FOLLOWS_PRICE(), NONE)


def test_a_sampled_count_is_found_wherever_a_rule_reads_it():
    app = App("sampled")
    log = app.counter("log")
    found = decision_policy([require(log.count("a") <= 0)])
    assert found and not found.sampled
    [test] = found.conditions
    # A balance is never a count, whatever its name.
    odd = found._replace(terms=(Rule.TESTS(test._replace(operand=Operand.BALANCE(Account.POOL_USE(("@p", "a"))))),))
    assert not odd.sampled
    # Neither is a live field, even if its name begins like that of a count.
    field = found._replace(terms=(Rule.TESTS(test._replace(operand=Operand.FACT_VALUE(live("@p", "x", "a")))),))
    assert not field.sampled
    fact = RuleFact.SAMPLED_COUNT(("p", "a/b"))
    count = found._replace(terms=(Rule.TESTS(test._replace(operand=Operand.FACT_VALUE(fact))),))
    assert count.sampled == {("p", "a/b")}


def test_simultaneous_failures_keep_their_order():
    """A refusal lists its reasons by condition. The checks come first, even if a take was sent before them."""
    app = App("reasons")
    # Bytes and not words decide between names, and condition 10 comes after condition 9.
    counters = [app.counter(name) for name in "zyxwvutsrqp"]
    room = app.pool("room", limit=1)

    async def scenario(desk):
        desk.decide("seed", [c.add("k") for c in counters])
        await desk.cut()
        desk.allocate("late", [room.take("k", 3), *(require(c.count("k") <= 0) for c in counters)])
        await desk.cut()
        [row] = [row for row in await desk.db.peek("refusal_texts", desk.db.epoch)]
        assert row.value == ", ".join([*(f"{c.name}/k is 1 over" for c in counters), "room/k is 2 short"])

    drive(scenario, extra='\noutput "refusal_texts" = refusal_text | map((_, text) -> ((), text));')


def waiting(reason, *, action=NONE, place=NONE, diff=1):
    return Update(("r", reason), (("w", "k"), action, place), diff, 7)


SEATS, PRICE = Account.POOL_USE(("seats", "h")), live("v", "price", "h")


@pytest.mark.parametrize(
    "reason, key, columns",
    [
        (
            WaitReason.SHORT_BALANCE((SEATS, 0)),
            ["balance", "pool", "seats", "h"],
            ("balance", "seats/h", 0, "seats", "h"),
        ),
        (
            WaitReason.SHORT_BALANCE((SEATS, 3)),
            ["balance", "pool", "seats", "h"],
            ("balance", "seats/h", 3, "seats", "h"),
        ),
        (
            WaitReason.SHORT_BALANCE((Account.UNDO_USE(("seats", "h")), 3)),
            ["balance", "undo", "seats", "h"],
            ("balance", "seats/h", 3, "seats", "h", True),
        ),
        # A counter has no limit to look up.
        (
            WaitReason.SHORT_BALANCE((Account.COUNTER_USE(("log", "h")), 0)),
            ["balance", "counter", "log", "h"],
            ("balance", "log/h", 0),
        ),
        (WaitReason.UNMET_FIELD(PRICE), ["field", "live", "v", "price", "h"], ("field", "v.price/h")),
        (WaitReason.MISSING_NUMBER(PRICE), ["missing", "live", "v", "price", "h"], ("missing", "v.price/h")),
        (
            WaitReason.MISSING_NUMBER(RuleFact.SAMPLED_COUNT(("drives", "h"))),
            ["missing", "sampled", "drives", "h"],
            ("missing", "@drives/h"),
        ),
        (WaitReason.NO_WORKER(), ["worker"], ("worker",)),
        (WaitReason.IMPOSSIBLE(), ["never"], ("never",)),
    ],
)
def test_the_mirror_has_null_only_for_what_does_not_apply(reason, key, columns):
    db = AsyncMock()
    asyncio.run(publish(db, 7, {"waiting": [waiting(reason)]}))
    asyncio.run(publish(db, 7, {"waiting": [waiting(reason, action=some(("ship", "")), place=some(0))]}))
    plain, named = (call.args[1] for call in db.execute.await_args_list)
    assert plain[:4] == named[:4] == ["waiting", "r", json.dumps(key), 7]
    owner = {"workflow": "w", "row_key": "k"}
    absent = {"name": None, "needs": None, "pool": None, "pool_key": None, "undo": False}
    why = absent | dict(zip(("reason", "name", "needs", "pool", "pool_key", "undo"), columns, strict=False))
    assert json.loads(plain[4]) == {**owner, "action": None, "action_key": None, **why, "place": None}
    # An empty key and a place of zero are values.
    assert json.loads(named[4]) == {**owner, "action": "ship", "action_key": "", **why, "place": 0}


@pytest.mark.parametrize("order", [1, -1])
def test_a_new_quantity_replaces_the_row(order):
    """The quantity is part of the output key, and the mirror still keeps one version of the row."""
    old, new = (WaitReason.SHORT_BALANCE((SEATS, n)) for n in (2, 5))
    db, rows = AsyncMock(), [waiting(old, diff=-1), waiting(new)][::order]
    asyncio.run(publish(db, 7, {"waiting": rows}))
    [call] = db.execute.await_args_list
    assert len(call.args[1]) == 15 and json.loads(call.args[1][4])["needs"] == 5
    with pytest.raises(ValueError, match="multiple current answers"):
        asyncio.run(publish(db, 7, {"waiting": [waiting(old), waiting(new)]}))


def test_only_a_call_without_rules_has_no_place():
    app = App("places")
    pool = app.pool("seats", limit=1)

    async def scenario(desk):
        desk.ask("busy", lambda: [])
        await desk.cut(5)
        desk.ask("free", lambda: [])
        desk.ask("ruled", lambda: [pool.take("h", 9)])
        desk.decide("sale", [wait_for(pool.left("h") >= 2)], defer_ms=3)
        await desk.cut(8)
        found = {row.value[0][1]: row for row in await desk.db.peek("waiting", 8)}
        assert {name: present(row.value[2]) for name, row in found.items()} == {"free": None, "ruled": 8, "sale": 11}
        assert {name for name, row in found.items() if row.value[1] == NONE} == {"sale"}
        assert found["sale"].key[1] == WaitReason.SHORT_BALANCE((SEATS, 0))

    drive(scenario, workers=1)
