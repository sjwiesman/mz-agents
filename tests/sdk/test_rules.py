"""Which rules does the SDK send, and what does the runtime make of them?"""

from datetime import timedelta
from typing import Annotated

import pytest
from pydantic import BaseModel, Field, create_model

from mz_workflows import App, Live, Place, Proposal, ReadCtx, require, wait_for
from mz_workflows.sdk.rules import logical
from mz_workflows_contracts.application import MAX_NUMBER
from mz_workflows_runtime.codec import some
from mz_workflows_runtime.identities import Account, Rate, RuleFact
from mz_workflows_runtime.rules import CALL_ENDS, OnFailure, Operand
from tests.rules import call_policy, decision_policy, policy


class Plan(BaseModel):
    team: str
    tokens: Live
    name: str


class Mislabelled(BaseModel):
    team: str
    name: Annotated[str, *Live.__metadata__]


@pytest.fixture
def app():
    app = App("rules")
    app.view("app.plans", "team", Plan)
    return app


def test_declarations_are_checked(app):
    plans = app.views["app.plans"]
    calls = app.pool("calls", limit=1, window=timedelta(milliseconds=10))
    assert app.pools == {"calls": calls}
    for declare in (
        lambda: app.pool("calls", limit=1),
        lambda: app.counter("calls"),
        lambda: app.pool("a/b", limit=1),
        lambda: app.pool("release:x", limit=1),
        lambda: app.pool("x", limit="tokens"),
        lambda: app.pool("x", over=plans, limit="name"),
        lambda: app.pool("x", limit=-1),
        lambda: app.pool("x", limit=1, reusable=True, window=timedelta(milliseconds=5)),
        lambda: App("other").pool("x", over=plans, limit="tokens"),
        lambda: app.view("bad", "team", Mislabelled),
        lambda: plans.live("a").name,
    ):
        with pytest.raises(ValueError):
            declare()


def test_a_call_waits_and_makes_one_estimate(app):
    calls = app.pool("calls", limit=10, window=timedelta(milliseconds=10))
    money = app.pool("money", limit=10, window=timedelta(milliseconds=10))
    sessions, strikes = app.pool("sessions", limit=2, reusable=True), app.counter("strikes")
    for rules in (
        [require(calls.left("a") >= 1).otherwise(strikes.add("a"))],
        [calls.take("a", 1).otherwise(strikes.add("a"))],
        [calls.take("a", 1, estimate=True), calls.take("a", 1, estimate=True)],
        [calls.take("a", 1, estimate=True), money.take("a", 2, estimate=True)],
        [sessions.take("a", 1, estimate=True)],
    ):
        with pytest.raises(ValueError):
            call_policy(rules)
    with pytest.raises(TypeError):
        call_policy(["later"])  # ty: ignore[invalid-argument-type]
    assert call_policy([]) is None


def test_a_rule_refuses_an_action_and_only_delays_a_read(app):
    check = require(app.counter("booked").count("L") <= 0)
    found = call_policy([check])
    assert found and not found.sizes and not found.postings
    assert [(test.operand, test.on_failure) for test in found.conditions] == [
        (Operand.BALANCE(Account.COUNTER_USE(("booked", "L"))), OnFailure.REFUSE())
    ]
    with pytest.raises(ValueError, match="wait_for"):
        call_policy([check], firm=False)


def test_equal_moves_add_up(app):
    failures = app.counter("failures", window=timedelta(milliseconds=10))
    twice = call_policy([failures.add("a", when="failed"), failures.add("a", when="failed")])
    assert twice
    assert [(post.event, post.units, post.lasts) for post in twice.postings] == [(CALL_ENDS[1], 2, some(10))]


def test_a_release_keeps_only_what_comes_back(app):
    calls = app.pool("calls", limit=10, window=timedelta(milliseconds=10))
    money = app.pool("money", limit=10)
    failures = app.counter("failures")
    rules = [
        calls.take("a", 3, estimate=True),
        money.take("a", 5),
        wait_for(failures.count("a") <= 1),
        failures.add("a", when="failed"),
    ]
    release = call_policy(rules, release=True)
    assert release
    undo = Account.UNDO_USE(("calls", "a"))
    assert {test.operand for test in release.conditions} == {
        Operand.FACT_VALUE(RuleFact.UNIT()),
        Operand.BALANCE(undo),
    }
    assert {post.account for post in release.postings} == {undo}
    assert {post.event for post in release.postings if post.rate == Rate.REPORTED_USAGE()} == set(CALL_ENDS)


def test_rules_use_only_registered_names(app):
    stranger = App("other").pool("stranger", limit=1)

    @app.observable(rules=lambda key: [stranger.take(key, 1)])
    async def ask(key: str) -> str:
        return key

    with pytest.raises(ValueError, match="unknown pool"):
        policy(app, ask, "a")


def test_another_app_cannot_lend_its_pools(app):
    """The other app's limit would come with the pool, but the balance would be ours."""
    other = App("other")
    ours, theirs = app.pool("p", limit=10), other.pool("p", limit=100)
    count, foreign = app.counter("c"), other.counter("c", window=timedelta(milliseconds=5))
    rules: list = []

    @app.observable(rules=lambda key: rules)
    async def ask(key: str) -> str:
        return key

    @app.allocation(key="self")
    def hold(key: str):
        yield from rules

    def choices(plan: Plan):
        yield from rules

    @app.decision(over=app.views["app.plans"], rules=choices)
    def choose(ctx: ReadCtx, plan: Plan) -> Proposal[str]:
        return Proposal("yes", otherwise="no")

    row = Plan(team="a", tokens=1, name="a")

    def compile_each():
        return (
            lambda: policy(app, ask, "a"),
            lambda: policy(app, hold, "a"),
            lambda: policy(app, choose, row),
        )

    for bad in (
        theirs.take("a", 1),
        theirs.add("a", 1),
        foreign.add("a"),
        wait_for(theirs.left("a") >= 1),
        wait_for(ours.left("a") - theirs.used("a") >= 1),
        wait_for(foreign.count("a") * 2 <= 1),
        require(count.count("a") <= 1).otherwise(foreign.add("a")),
        ours.take("a", 1).otherwise(theirs.add("a", 1)),
    ):
        rules[:] = [ours.take("a", 1), bad]
        for compile_rules in compile_each():
            with pytest.raises(ValueError, match="unknown pool, counter or view"):
                compile_rules()
    rules[:] = [ours.take("a", 1), wait_for(count.count("a") <= 1), count.add("a")]
    for compile_rules in compile_each():
        assert compile_rules()


def test_amounts_known_to_be_negative_are_refused(app):
    pool, live = app.pool("p", limit=10), app.views["app.plans"].live("a").tokens
    for units in (-1, live - live - 1):
        for move in (pool.take, pool.add):
            with pytest.raises(ValueError, match="positive"):
                move("a", units)


def test_a_place_in_line_needs_rules(app):
    with pytest.raises(ValueError):
        app.observable(place=Place(defer=timedelta(milliseconds=5)))
    with pytest.raises(ValueError):
        app.action(key="self", rules=lambda key: [], place=Place(defer=timedelta(milliseconds=-1)))

    async def later(key):
        return []

    with pytest.raises(ValueError):
        app.action(key="self", rules=later)


def test_the_fingerprint_covers_pools_and_places():
    def build(**line):
        app = App("one")
        pool = app.pool("calls", limit=line.pop("limit", 1), window=timedelta(milliseconds=10))

        def rules(key):
            yield pool.take(key, 1)

        @app.observable(rules=rules, **line)
        async def ask(key: str) -> str:
            return key

        return app.fingerprint

    assert build() == build()
    assert (
        len(
            {
                build(),
                build(limit=2),
                build(place=Place(defer=timedelta(seconds=1))),
                build(place=Place(reserve_after=None)),
            }
        )
        == 4
    )


def test_the_fingerprint_covers_keys():
    def build(key):
        app = App("one")

        @app.action(key=key)
        async def move(plan: Plan) -> str:
            return plan.name

        return app.fingerprint

    assert len({build(key) for key in ("team", "name", ("team", "name"), ("name", "team"))}) == 4


def test_the_fingerprint_ignores_docs_and_defaults():
    def build(model):
        app = App("one")
        app.view("app.items", "id", model)
        return app.fingerprint

    def item(doc, **fields):
        return create_model("Item", __doc__=doc, id=(str, ...), **fields)

    one, two = (create_model("Part", __doc__=doc, n=(int, ...)) for doc in ("a", "b"))
    assert build(item("a")) == build(item("b")) == build(item(None))
    assert build(item("a", x=(int, Field(description="a")))) == build(item("a", x=(int, Field(description="b"))))
    assert build(item("a", x=(one, ...))) == build(item("a", x=(two, ...)))
    # A default is code of the worker. A row and every value on the wire have all of their fields.
    assert build(item("a", x=(int, 1))) == build(item("a", x=(int, 2)))
    # A field can be called description too.
    assert (
        len(
            {
                build(item("a")),
                build(item("a", description=(str, ...))),
                build(item("a", description=(int, ...))),
                build(item("a", x=(dict, ...))),
                build(item("a", x=(int, Field(ge=1)))),
                build(item("a", x=(int, Field(ge=2)))),
            }
        )
        == 6
    )


def test_view_names_and_live_fields_are_checked():
    """A live field is called view.field/key, so a view must not contain what separates the parts."""
    app = App("names")
    for name in ("", "@items", "items.units/x", "release:items"):
        with pytest.raises(ValueError, match="invalid or duplicate input"):
            app.view(name, "team", Plan)
    assert app.view("items", "team", Plan).fields == ("tokens",)


def test_a_long_sum_checks_each_price_once():
    app = App("sum")
    plans = app.view("app.plans", "team", Plan)
    pool = app.pool("room", over=plans, limit=9, price="tokens")
    total = sum((pool.used(str(i % 50)) for i in range(200)), start=pool.used("0"))
    rules = [require(total <= 5000)]
    [rule] = logical(rules).rules
    assert sorted(term.times for term in rule.check.amount.terms) == [4] * 49 + [5]
    compiled = decision_policy(rules)
    assert compiled and len(compiled.sizes) == 50


def test_a_rule_reads_only_views_of_its_own_app():
    app, other = App("mine"), App("yours")
    pool = app.pool("p", limit=1)
    for owner in (app, other):
        owner.view("app.plans", "team", Plan)
    mine, yours = (owner.views["app.plans"].live("k").tokens for owner in (app, other))

    rules: list = []

    @app.observable(rules=lambda key: rules)
    async def ask(key: str) -> str:
        return key

    for number in (mine, yours):
        for rule in (wait_for(number <= 5), pool.take("k", number), pool.add("k", number)):
            rules[:] = [rule]
            if number is mine:
                assert policy(app, ask, "k")
            else:
                with pytest.raises(ValueError, match=r"view: app\.plans"):
                    policy(app, ask, "k")


def test_numbers_have_a_range(app):
    pool, counter = app.pool("p", limit=MAX_NUMBER), app.counter("c", window=timedelta(milliseconds=MAX_NUMBER))
    assert decision_policy([pool.take("a", MAX_NUMBER), require(counter.count("a") * 1000 <= MAX_NUMBER)])
    for rule, message in (
        (pool.take("a", MAX_NUMBER + 1), "at most"),
        (pool.take("a", 2**63), "at most"),
        (counter.add("a", MAX_NUMBER + 1), "at most"),
        (require(counter.count("a") * 1001 <= 1), "too often"),
        # Each part is in range, and the engine still has to add them up.
        (require(counter.count("a") + pool.used("a") * 600 - pool.left("a") * 600 <= 1), "at most"),
    ):
        with pytest.raises(ValueError, match=message):
            decision_policy([rule])
    for options in ({"limit": MAX_NUMBER + 1}, {"window": timedelta(milliseconds=MAX_NUMBER + 1)}):
        with pytest.raises(ValueError, match="whole number"):
            app.pool("q", **options)
    for window in (timedelta(microseconds=5), 5):
        with pytest.raises(ValueError, match="timedelta"):
            app.pool("q", window=window)


def test_a_pool_with_a_window_takes_nothing_back(app):
    with pytest.raises(ValueError, match="window"):
        app.pool("w", limit=5, window=timedelta(milliseconds=10)).add("a", 1)
