"""Accounts, facts and rates are told apart by their parts, whatever their names look like."""

import asyncio
import json
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live, require, wait_for
from mz_workflows_contracts import application_id, digest, dumps
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.bridge import publish
from mz_workflows_runtime.codec import NONE, Update, some, term
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.evidence import Policy
from mz_workflows_runtime.identities import (
    Account,
    Rate,
    RuleFact,
    account_name,
    account_order,
    fact_name,
    fact_order,
    rate_order,
)
from mz_workflows_runtime.inputs import PoolBinding, WaitReason
from mz_workflows_runtime.rules import (
    Operand,
    PostingChange,
    PostingEvent,
    PostingRule,
    Rule,
    live,
    order,
)
from tests.ddir.desk import drive
from tests.rules import call_policy, request


class Limit(BaseModel):
    units: Live
    price: Live


# Each pair has one name and two meanings. No application can declare all of these names.
SAME_FACT = [
    (live("a", "b", "c/d"), live("a", "b/c", "d")),
    (live("a.b", "c", "k"), live("a", "b.c", "k")),
    (RuleFact.SAMPLED_COUNT(("p.x", "k")), live("@p", "x", "k")),
]
SAME_ACCOUNT = [
    (Account.POOL_USE(("a", "b/c")), Account.POOL_USE(("a/b", "c"))),
    (Account.POOL_USE(("a", "k")), Account.COUNTER_USE(("a", "k"))),
    (Account.UNDO_USE(("a", "k")), Account.POOL_USE(("release:a", "k"))),
]


@pytest.mark.parametrize(
    "name, order, pair",
    [(fact_name, fact_order, pair) for pair in SAME_FACT]
    + [(account_name, account_order, pair) for pair in SAME_ACCOUNT],
)
def test_one_name_can_belong_to_two_identities(name, order, pair):
    one, two = pair
    assert name(one) == name(two) and one != two and term(one) != term(two)
    assert order(one) != order(two)


def test_equal_names_still_have_one_order():
    """The engine compares lists of rules, so their order may not depend on the order they arrive in."""

    def posts(account, fact):
        rate = Rate.PRICED_AT(fact)
        return Rule.POSTS(PostingRule(PostingEvent.ON_GRANT(), account, 1, rate, PostingChange.RAISES(), NONE))

    rows = [posts(account, RuleFact.UNIT()) for pair in SAME_ACCOUNT for account in pair]
    rows += [posts(SAME_ACCOUNT[0][0], fact) for pair in SAME_FACT for fact in pair]
    assert sorted(rows, key=order) == sorted(reversed(rows), key=order)
    # A live field can be called like the usage, and is a price all the same.
    field = Rate.PRICED_AT(live("@usage", "x", "k"))
    assert rate_order(field) != rate_order(Rate.REPORTED_USAGE())


def test_equal_names_have_rows_of_their_own_in_the_mirror():
    accounts = [account for pair in SAME_ACCOUNT for account in pair]
    unique = list(dict.fromkeys(accounts))
    db = AsyncMock()
    asyncio.run(publish(db, 7, {"balances": [Update(("used", a), n, time=7) for n, a in enumerate(unique, 1)]}))
    rows = list(zip(*[iter(db.execute.call_args.args[1])] * 15, strict=True))
    assert len({row[2] for row in rows}) == len(rows) == len(unique)
    kinds = {Account.POOL_USE: "pool", Account.UNDO_USE: "undo", Account.COUNTER_USE: "counter"}
    for account, amount, row in zip(unique, range(1, 10), rows, strict=False):
        name, key = account.payload
        assert json.loads(row[4]) == {"kind": kinds[Account.of(account)], "name": name, "key": key}
        assert row[:2] == ("balances", "used") and row[-1] == amount
    # A replacement keeps the key and a removal leaves no value.
    old, new = Update(("used", unique[0]), 1, -1, 8), Update(("used", unique[0]), 5, 1, 8)
    for change, amount in ([old, new], 5), ([new, old], 5), ([old], None):
        db = AsyncMock()
        asyncio.run(publish(db, 8, {"balances": change}))
        [call] = db.execute.await_args_list
        assert (call.args[1][2], call.args[1][-1]) == (rows[0][2], amount)


def test_the_mirror_writes_canonical_text():
    """A retraction finds its row by the exact text of the key, so the spelling is part of the contract."""
    account = Account.POOL_USE(("räume", 'é/"q"'))
    owner = ("work", 'é/"q"')
    waiting = (owner, some(("buy", "ü/1")), some(2))
    short, unmet = WaitReason.SHORT_BALANCE((account, 3)), WaitReason.UNMET_FIELD(live("v", "größe", 'é/"q"'))
    own = r""""row_key":"é/\"q\"","undo":false,"workflow":"work"}"""
    expected = {
        ("balances", "used", r"""["pool","räume","é/\"q\""]"""): r"""{"key":"é/\"q\"","kind":"pool","name":"räume"}""",
        ("waiting", "r", r"""["balance","pool","räume","é/\"q\""]"""): (
            r"""{"action":"buy","action_key":"ü/1","name":"räume/é/\"q\"","needs":3,"place":2,"""
            r""""pool":"räume","pool_key":"é/\"q\"","reason":"balance",""" + own
        ),
        ("waiting", "r", r"""["field","live","v","größe","é/\"q\""]"""): (
            r"""{"action":"buy","action_key":"ü/1","name":"v.größe/é/\"q\"","needs":null,"place":2,"""
            r""""pool":null,"pool_key":null,"reason":"field",""" + own
        ),
    }

    def written(diff, time):
        changes = {
            "balances": [Update(("used", account), 5, diff, time)],
            "waiting": [Update(("r", why), waiting, diff, time) for why in (short, unmet)],
        }
        db = AsyncMock()
        asyncio.run(publish(db, time, changes))
        [call] = db.execute.await_args_list
        return {row[:3]: row[4] for row in zip(*[iter(call.args[1])] * 15, strict=True)}

    assert written(1, 7) == expected
    assert written(-1, 8) == dict.fromkeys(expected)


def test_a_key_can_contain_what_separates_the_parts_of_a_name():
    """The rows of a view are matched by view, field and key, and a pool by its own key."""
    app = App("separators")
    limits = app.view("v", "k", Limit)
    room = app.pool("room", over=limits, limit="units", price="price")
    keys = ("a", "a/b", "a/b/c", "release:a", "@a", "a.units/b", "")

    async def scenario(desk):
        desk.pending += [
            ("pools", Update("v", PoolBinding(measure, "room", field)))
            for measure, field in (("limit", "units"), ("price", "price"))
        ]
        for n, key in enumerate(keys, 1):
            desk.live(limits, key, units=100 * n, price=n)
        await desk.cut()
        for key in keys[:-1]:
            desk.decide(f"d{key}", [room.take(key, 2)])
        assert await desk.cut() == sorted(f"d{key}" for key in keys[:-1])
        await desk.cut()
        rows = {row.key: row.value for row in await desk.db.peek("balances", desk.db.epoch)}
        for n, key in enumerate(keys[:-1], 1):
            account = Account.POOL_USE(("room", key))
            assert [rows[measure, account] for measure in ("limit", "price", "used")] == [100 * n, n, 2 * n], key

    drive(scenario)


def test_a_pool_and_a_field_with_one_name_stay_apart():
    """The pool items.units and the field units of items have the same name for key h."""
    app = App("names")
    items = app.view("items", "sku", Limit)
    pool, log = app.pool("items.units", limit=5), app.counter("items.price")

    async def scenario(desk):
        desk.live(items, "h", units=1, price=7)
        desk.decide("fits", [pool.take("h", 4), log.add("h"), require(items.live("h").units <= 1)])
        desk.decide("both", [pool.take("h", 2), wait_for(items.live("h").units <= 0)], wait=True)
        assert await desk.cut() == ["fits"]
        assert await desk.why() == {"both": [("balance", "items.units/h", 2), ("field", "items.units/h", 0)]}
        # The value of the field moves no balance, and room in the pool answers no rule about the field.
        desk.live(items, "h", units=0)
        assert await desk.cut() == []
        assert await desk.why() == {"both": [("balance", "items.units/h", 2)]}
        assert await desk.balance(Account.POOL_USE(("items.units", "h"))) == 4
        assert await desk.balance(Account.COUNTER_USE(("items.price", "h"))) == 1

    drive(scenario)


def test_an_undo_has_room_of_its_own():
    """A full pool cannot block an undo, and an undo leaves the pool as it is."""
    app = App("undo")
    slots = app.pool("slots", limit=1, window=timedelta(milliseconds=50))
    use, undo = Account.POOL_USE(("slots", "p")), Account.UNDO_USE(("slots", "p"))

    async def scenario(desk):
        desk.ask("hold", lambda: [slots.take("p", 1)])
        assert await desk.cut() == ["hold"]
        await desk.cut()
        desk.settle("hold")
        desk.ask("next", lambda: [slots.take("p", 1)])
        await desk.cut()
        assert (await desk.balance(use), await desk.balance(undo)) == (1, 0)
        assert await desk.why() == {"next": [("balance", "slots/p", 1)]}
        desk.withdraw("hold")
        started = await desk.cut() + await desk.cut()
        assert started == ["hold"]
        await desk.cut()
        assert (await desk.balance(use), await desk.balance(undo)) == (1, 1)

    drive(scenario)


def test_a_release_changes_only_the_balance_of_undoing():
    app = App("release")
    slots = app.pool("slots", limit=1, window=timedelta(milliseconds=50))
    plain, release = (call_policy([slots.take("a/b", 1)], release=undo) for undo in (False, True))
    assert plain and release
    for policy, account in (plain, Account.POOL_USE), (release, Account.UNDO_USE):
        balances = [t.operand.payload for t in policy.conditions if Operand.of(t.operand) is Operand.BALANCE]
        assert balances == [account(("slots", "a/b"))]
        assert {post.account for post in policy.postings} == {account(("slots", "a/b"))}


def shop():
    app = App("shop")

    @app.action(key="self")
    async def buy(item: str) -> str:
        return item

    @app.observable(ttl=timedelta(milliseconds=30))
    async def counted(item: str) -> int:
        return 1

    shelf, bin_ = (app.pool(name, over=counted) for name in ("shelf", "shelf-b"))

    @app.allocation(applied_by=buy)
    def pick(item: str):
        yield bin_.take(item, 1)
        yield shelf.take(item, 1)
        yield shelf.take(item, 1)
        yield require(shelf.left(item) >= 1)

    rows = app.view("app.items", "units", Limit)

    @app.workflow(over=rows, commit=[pick, buy])
    async def work(ctx, row: Limit) -> str:
        return ""

    @app.workflow(over=rows, uses=[counted])
    async def look(ctx, row: Limit) -> str:
        return ""

    return app, pick


def test_a_sampled_partition_is_counted_once():
    """Several rules read one count. The pool and key reach the engine as parts, even with a slash in the key."""
    app, pick = shop()
    deployed = load(app.build_artifact())
    declared = pb.Declaration(action="pick", kind="commit", payload='"a/b"', rules=request(app, pick, "a/b"))
    binding = Policy(deployed, "work:x").bind(deployed.functions["work"], declared)
    assert [(stock.pool, stock.key) for stock in binding.stock] == [("shelf-b", "a/b"), ("shelf", "a/b")]
    # The names of the resources depend on nothing but the declared action, its key and the arguments.
    assert binding.intent.resource == digest("resource", ["pick", "a/b"])
    assert {stock.provider for stock in binding.stock} == {digest("resource", ["buy", "a/b"])}


def test_owners_share_the_count_of_one_partition():
    """The engine asks once for each partition. A slash in a key does not lead to the count of another."""
    app, pick = shop()
    deployed = load(app.build_artifact())

    def bind(owner, item):
        rules = request(app, pick, item)
        declared = pb.Declaration(action="pick", kind="commit", payload=dumps(item), rules=rules)
        return Policy(deployed, f"work:{owner}").bind(deployed.functions["work"], declared)

    async def scenario(desk):
        desk.pending += [("sample_sources", Update(pool, "counted")) for pool in ("shelf", "shelf-b")]
        desk.pending += [
            ("observables", Update("counted", some(1000))),
            ("local_names", Update("pick")),
            ("actions", Update("pick", 1)),
        ]
        for owner, item in ("one", "a/b"), ("two", "a/b"), ("three", "a"):
            desk.bind(owner, bind(owner, item))
        counts = {"shelf/a/b": 3, "shelf-b/a/b": 9, "shelf/a": 1, "shelf-b/a": 9}
        assert await desk.cut() == sorted(counts)
        # Without a count nobody knows the limit.
        why = await desk.why()
        assert why["one"] == why["two"] == [("missing", "@shelf-b/a/b", 0), ("missing", "@shelf/a/b", 0)]
        await desk.cut()
        for name, units in counts.items():
            desk.count(name, units)
        await desk.cut()
        await desk.cut()
        rows = {row.key: row.value for row in await desk.db.peek("balances", desk.db.epoch)}
        limits = {key[1].payload: n for key, n in rows.items() if key[0] == "limit"}
        assert limits == {("shelf", "a/b"): 3, ("shelf-b", "a/b"): 9, ("shelf", "a"): 1, ("shelf-b", "a"): 9}
        # The two owners want the same resource, so one of them took two units. One unit is too few for the third.
        used = {key[1].payload: n for key, n in rows.items() if key[0] == "used"}
        assert used == {("shelf", "a/b"): 2, ("shelf-b", "a/b"): 1}

    drive(scenario)


def test_identities_never_enter_a_digest(monkeypatch):
    """The artifact, resources and observations keep their IDs if the private variants move."""
    app, _ = shop()
    raw = app.build_artifact()

    def names():
        deployed = load(raw)
        policy = Policy(deployed, "work:x")
        query = pb.Query(name="counted", args='["a/b"]')
        declared = pb.Declaration(action="buy", kind="commit", payload='"a/b"')
        intent = policy.bind(deployed.functions["work"], declared).intent
        return deployed.fingerprint, intent.resource, policy.question(deployed.functions["look"], query).fingerprint

    before = names()
    observable = load(raw).observables["counted"]
    build = load(raw).specification.build
    assert before[0] == application_id(raw)
    assert before[2] == digest("observe", [build, "work:x", "counted", observable.version, '["a/b"]'])
    for enum in (Account, RuleFact, Rate):
        monkeypatch.setattr(enum, "__call__", lambda member, payload=(): pytest.fail("an ID used a private variant"))
    assert names() == before
