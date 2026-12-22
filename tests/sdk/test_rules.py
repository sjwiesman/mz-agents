"""Which call rules does the SDK accept, and what does it store for them?"""

import pytest
from pydantic import BaseModel

from mz_workflows import App, require, wait_for
from mz_workflows.sdk.rules import RELEASE, USAGE, call_policy


class Plan(BaseModel):
    team: str
    tokens: int
    name: str


@pytest.fixture
def app():
    app = App("rules")
    app.view("plans", "team", Plan, live=["tokens"])
    return app


def test_declarations_are_checked(app):
    plans = app.views["plans"]
    calls = app.pool("calls", limit=1, window_ms=10)
    assert app.pools == {"calls": calls}
    for declare in (
        lambda: app.pool("calls", limit=1),
        lambda: app.counter("calls"),
        lambda: app.pool("a/b", limit=1),
        lambda: app.pool("release:x", limit=1),
        lambda: app.pool("x", limit="tokens"),
        lambda: app.pool("x", over=plans, limit="name"),
        lambda: app.pool("x", limit=-1),
        lambda: app.pool("x", limit=1, reusable=True, window_ms=5),
        lambda: App("other").pool("x", over=plans, limit="tokens"),
        lambda: app.view("bad", "team", Plan, live=["name"]),
        lambda: plans.live("a").name,
    ):
        with pytest.raises(ValueError):
            declare()


def test_a_call_waits_and_makes_one_estimate(app):
    calls = app.pool("calls", limit=10, window_ms=10)
    money = app.pool("money", limit=10, window_ms=10)
    sessions = app.pool("sessions", limit=2, reusable=True)
    for rules in (
        [require(calls.left("a") >= 1)],
        [calls.take("a", 1).otherwise(app.counter("strikes").add("a"))],
        [calls.take("a", 1, estimate=True), calls.take("a", 1, estimate=True)],
        [calls.take("a", 1, estimate=True), money.take("a", 2, estimate=True)],
        [sessions.take("a", 1, estimate=True)],
    ):
        with pytest.raises(ValueError):
            call_policy(rules)
    with pytest.raises(TypeError):
        call_policy(["later"])  # ty: ignore[invalid-argument-type]
    assert call_policy([]) is None


def test_equal_moves_add_up(app):
    failures = app.counter("failures", window_ms=10)
    twice = call_policy([failures.add("a", when="failed"), failures.add("a", when="failed")])
    assert twice
    assert [(t.event, t.units, t.lasts) for t in twice.terms if t.event] == [("failed", 2, 10)]


def test_a_release_keeps_only_what_comes_back(app):
    calls = app.pool("calls", limit=10, window_ms=10)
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
    assert {t.name for t in release.terms if t.name} == {f"{RELEASE}calls/a"}
    assert {t.event for t in release.terms if t.rate == USAGE} == {"done", "failed"}


def test_rules_use_only_registered_names(app):
    stranger = App("other").pool("stranger", limit=1)

    @app.observable(rules=lambda key: [stranger.take(key, 1)])
    async def ask(key: str) -> str:
        return key

    with pytest.raises(ValueError, match="unknown pool"):
        app.call_policy(ask, "a")


def test_a_place_in_line_needs_rules(app):
    with pytest.raises(ValueError):
        app.observable(defer_ms=5)
    with pytest.raises(ValueError):
        app.action(key=str, rules=lambda key: [], defer_ms=-1)

    async def policy(key):
        return []

    with pytest.raises(ValueError):
        app.action(key=str, rules=policy)


def test_the_manifest_covers_pools_and_places():
    def build(**line):
        app = App("one")
        pool = app.pool("calls", limit=line.pop("limit", 1), window_ms=10)

        def rules(key):
            yield pool.take(key, 1)

        @app.observable(rules=rules, **line)
        async def ask(key: str) -> str:
            return key

        return app.manifest

    assert build() == build()
    assert len({build(), build(limit=2), build(defer_ms=5), build(reserve_after_ms=None)}) == 4
