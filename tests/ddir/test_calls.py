"""Provider calls start only when their rules pass, and hold what they take until they settle."""

from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live, require, wait_for
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.identities import Account
from mz_workflows_runtime.inputs import Outcome

from .desk import drive


class Gate(BaseModel):
    id: str
    open: Live


def test_a_waiting_call_keeps_later_calls_behind_it():
    pool = App("line").pool("tokens", limit=10, window=timedelta(milliseconds=20))

    async def scenario(desk):
        desk.ask("A", lambda: [pool.take("t", 6)])
        assert await desk.cut() == ["A"]
        desk.ask("B", lambda: [pool.take("t", 8)])
        assert await desk.cut() == []
        # C fits beside A, but it would push B back.
        desk.ask("C", lambda: [pool.take("t", 3)])
        # D can never fit, so it cannot hold a place against anyone.
        desk.ask("D", lambda: [pool.take("t", 11)])
        assert await desk.cut() == []
        assert await desk.balance("tokens/t") == 6
        desk.settle("A")
        await desk.cut(10)
        assert await desk.cut(29) == []
        assert await desk.cut(30) == ["B"]
        await desk.cut(31)
        desk.settle("B")
        await desk.cut(32)
        assert await desk.cut(51) == []
        assert await desk.cut(52) == ["C"]

    drive(scenario)


@pytest.mark.parametrize("size", [{"a": 99, "b": 5}, {"a": 5, "b": 99}])
def test_an_impossible_call_does_not_hide_a_rival(size):
    pool = App("rivals").pool("tokens", limit=10)
    fits = min(size, key=lambda owner: size[owner])

    async def scenario(desk):
        for owner, units in size.items():
            desk.ask(owner, lambda units=units: [pool.take("t", units)], resource="R")
        assert await desk.cut() == ["R"]
        assert desk.callers["R"] == fits
        await desk.cut()
        assert await desk.balance("tokens/t") == 5

    drive(scenario)


def test_rival_calls_start_once_and_all_say_why_they_wait():
    pool = App("rivals").pool("tokens", limit=10)

    async def scenario(desk):
        desk.ask("busy", lambda: [])
        assert await desk.cut() == ["busy"]
        desk.ask("a", lambda: [pool.take("t", 6)], resource="R", defer_ms=5)
        desk.ask("b", lambda: [pool.take("t", 6)], resource="R")
        desk.ask("c", lambda: [pool.take("t", 11)], resource="R")
        for _ in range(2):
            assert await desk.cut() == []
            why = await desk.why()
            assert why == {owner: [("worker", "", 0)] for owner in "abc"}
        # A new owner has a place of its own, even if it replaces the first in line.
        desk.withdraw("b")
        desk.ask("d", lambda: [pool.take("t", 6)], resource="R", defer_ms=9)
        await desk.cut()
        desk.settle("busy")
        assert await desk.cut() == ["R"]
        assert desk.callers["R"] == "a"
        await desk.cut()
        assert await desk.balance("tokens/t") == 6

    drive(scenario, workers=1)


def test_a_call_without_a_worker_holds_nothing():
    pool = App("slots").pool("sessions", limit=2, reusable=True)

    async def scenario(desk):
        for name in "ABC":
            desk.ask(name, lambda: [pool.take("p", 1)])
            await desk.cut()
        assert list(desk.running) == ["A"]
        # B and C wait for the worker. The next cut counts A alone.
        await desk.cut()
        assert await desk.balance("sessions/p") == 1
        for name, following in ("A", ["B"]), ("B", ["C"]), ("C", []):
            desk.settle(name)
            assert await desk.cut() == following
            await desk.cut()
        await desk.cut()
        assert await desk.balance("sessions/p") == 0

    drive(scenario, workers=1)


def test_failures_hold_later_calls_until_they_age_out():
    failures = App("breaker").counter("failures", window=timedelta(milliseconds=20))

    def rules():
        yield wait_for(failures.count("p") <= 1)
        yield failures.add("p", when="failed")

    async def scenario(desk):
        for name, at in ("A", 5), ("B", 8):
            desk.ask(name, rules)
            assert await desk.cut() == [name]
            await desk.cut()
            desk.settle(name, Outcome.REFUSAL)
            await desk.cut(at)
        desk.withdraw("A")
        desk.withdraw("B")
        desk.ask("C", rules)
        assert await desk.cut() == []
        assert await desk.cut(24) == []
        assert await desk.cut(25) == ["C"]
        await desk.cut()
        desk.settle("C")
        await desk.cut()
        assert await desk.balance("failures/p") == 1

    drive(scenario)


def test_a_live_limit_applies_when_the_call_starts():
    class Plan(BaseModel):
        id: str
        tokens: Live

    app = App("live")
    plans = app.view("plans", "id", Plan)
    tokens = app.pool("tokens", over=plans, limit="tokens", window=timedelta(milliseconds=20))

    async def scenario(desk):
        desk.pending.append(("tracked", Update("plans")))
        desk.ask("A", lambda: [tokens.take("t", 6)])
        # Nobody knows the limit yet.
        assert await desk.cut() == []
        desk.live(plans, "t", tokens=5)
        assert await desk.cut() == []
        desk.live(plans, "t", tokens=6)
        assert await desk.cut() == ["A"]

    drive(scenario)


def test_a_deferred_call_lines_up_later():
    pool = App("defer").pool("sessions", limit=1, reusable=True)

    async def scenario(desk):
        desk.ask("A", lambda: [pool.take("p", 1)])
        assert await desk.cut() == ["A"]
        desk.ask("batch", lambda: [pool.take("p", 1)], defer_ms=50)
        assert await desk.cut(5) == []
        desk.ask("person", lambda: [pool.take("p", 1)])
        assert await desk.cut(20) == []
        desk.settle("A")
        assert await desk.cut(21) == ["person"]
        await desk.cut(22)
        desk.settle("person")
        assert await desk.cut(23) == ["batch"]

    drive(scenario)


def test_a_used_up_pool_cannot_block_an_undo():
    app = App("undo")
    calls = app.pool("calls", limit=1, window=timedelta(seconds=1))
    spend = app.pool("spend", limit=100)

    def rules():
        yield calls.take("p", 1)
        yield spend.take("p", 60)

    async def scenario(desk):
        desk.ask("A", rules)
        assert await desk.cut() == ["A"]
        await desk.cut()
        desk.settle("A")
        await desk.cut()
        assert await desk.balance("calls/p") == 1
        desk.withdraw("A")
        assert await desk.cut() == ["A"]
        await desk.cut()
        # Only the rate limit applies to the release. Its money is already spent.
        assert await desk.balance(Account.UNDO_USE(("calls", "p"))) == 1
        assert await desk.balance(Account.UNDO_USE(("spend", "p"))) == 0
        assert await desk.balance("spend/p") == 60

    drive(scenario)


@pytest.mark.parametrize("reusable", [True, False])
def test_a_refused_undo_leaves_the_worker_free(reusable):
    app = App("refused")
    pool = (
        app.pool("sessions", limit=1, reusable=True)
        if reusable
        else app.pool("calls", limit=1, window=timedelta(milliseconds=5))
    )

    async def scenario(desk):
        desk.ask("A", lambda: [pool.take("p", 1)])
        assert await desk.cut() == ["A"]
        await desk.cut()
        desk.settle("A")
        await desk.cut()
        desk.withdraw("A")
        assert await desk.cut() == ["A"]
        await desk.cut()
        desk.settle("A", Outcome.REFUSAL)
        assert await desk.cut(20) == []
        assert await desk.cut(30) == [] and await desk.why() == {}
        desk.ask("B", lambda: [])
        assert await desk.cut() == ["B"]

    drive(scenario, workers=1)


@pytest.mark.parametrize("field", ["units", "price"])
def test_a_call_waits_while_its_amount_is_negative(field):
    class Size(BaseModel):
        id: str
        units: Live
        price: Live

    app = App("sizes")
    sizes = app.view("sizes", "id", Size)
    plain, priced = app.pool("plain", limit=10), app.pool("priced", over=sizes, price="price", limit="units")
    take = plain.take("p", sizes.live("p").units) if field == "units" else priced.take("p", 2)

    async def scenario(desk):
        desk.live(sizes, "p", **{"units": 9, "price": 1, field: -4})
        desk.ask("A", lambda: [take])
        assert await desk.cut() == []
        assert await desk.why() == {"A": [("field", f"sizes.{field}/p", 0)]}
        desk.live(sizes, "p", **{field: 4})
        assert await desk.cut() == ["A"]

    drive(scenario)


def test_a_rule_refuses_a_commit_for_good_and_says_why():
    booked = App("once").counter("booked")

    def rules():
        yield require(booked.count("L") <= 0)
        yield booked.add("L", when="done")

    async def scenario(desk):
        desk.ask("X", rules, commit=True)
        assert await desk.cut() == ["X"]
        await desk.cut()
        desk.settle("X")
        await desk.cut()
        desk.ask("Y", rules, commit=True)
        assert await desk.cut() == []
        assert desk.refused == ["Y"] and await desk.settled() == ["Y"]
        await desk.cut()
        assert await desk.answer("Y") == (Outcome.UNFIT, "short: booked/L is 1 over")
        # The refusal is on record for everyone, and nobody is told that it waits.
        desk.ask("other", rules, resource="Y", commit=True)
        for _ in range(3):
            assert await desk.cut() == [] and await desk.settled() == []
        assert await desk.why() == {}

    drive(scenario)


def test_a_refused_hold_starts_once_the_rule_passes():
    app = App("again")
    gates = app.view("app.gates", "id", Gate)

    def rules():
        yield require(gates.live("G").open >= 1)

    async def scenario(desk):
        desk.live(gates, "G", open=0)
        desk.ask("X", rules)
        assert await desk.cut() == []
        await desk.cut()
        assert await desk.answer("X") == (Outcome.UNFIT, "short: app.gates.open/G is 1 short")
        for _ in range(2):
            assert await desk.cut() == [] and await desk.settled() == []
        assert await desk.why() == {}
        desk.live(gates, "G", open=1)
        assert await desk.cut() == ["X"]
        await desk.cut()
        desk.settle("X")
        await desk.cut()
        assert await desk.answer("X") == (Outcome.SUCCESS, "null")

    drive(scenario)


def test_a_refused_hold_can_end_in_doubt():
    app = App("again")
    gates = app.view("app.gates", "id", Gate)

    async def scenario(desk):
        desk.live(gates, "G", open=0)
        desk.ask("X", lambda: [require(gates.live("G").open >= 1)])
        await desk.cut()
        desk.live(gates, "G", open=1)
        assert await desk.cut() == ["X"]
        await desk.cut()
        desk.settle("X", Outcome.UNKNOWN)
        await desk.cut()
        assert await desk.answer("X") == (Outcome.UNKNOWN, "null")
        desk.find("X", Outcome.REFUSAL, "gone")
        await desk.cut()
        assert await desk.answer("X") == (Outcome.REFUSAL, "gone")
        # The provider has the last word, so the rule passing is not enough.
        assert await desk.cut() == [] and not desk.running

    drive(scenario)


def test_a_refused_rival_leaves_the_resource_to_the_other():
    booked = App("rivals").counter("booked")

    async def scenario(desk):
        desk.ask("a", lambda: [require(booked.count("L") >= 1)], resource="R")
        desk.ask("b", lambda: [require(booked.count("L") <= 0)], resource="R")
        assert await desk.cut() == ["R"]
        assert desk.callers["R"] == "b" and await desk.settled() == []

    drive(scenario)


def test_an_undo_that_starts_with_the_reply_keeps_its_rules():
    pool = App("release").pool("slots", limit=1, window=timedelta(milliseconds=50))

    async def scenario(desk):
        desk.ask("X", lambda: [pool.take("p", 1)])
        assert await desk.cut() == ["X"]
        await desk.cut()
        # The owner leaves while the call runs, so the undo is due the moment the reply arrives.
        desk.withdraw("X")
        await desk.cut()
        desk.settle("X")
        assert await desk.cut() == ["X"]
        await desk.cut()
        assert await desk.balance(Account.UNDO_USE(("slots", "p"))) == 1

    drive(scenario)
