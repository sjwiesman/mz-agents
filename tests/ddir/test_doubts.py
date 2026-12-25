"""A call whose outcome is unknown is never sent again, and settling it corrects everything it touched."""

from datetime import timedelta

import pytest

from mz_workflows import App, require, wait_for
from mz_workflows_runtime.codec import Update
from mz_workflows_runtime.identities import Account
from mz_workflows_runtime.inputs import Outcome

from .desk import drive
from .programs import Context, Evidence


def carrier(window: timedelta | None = None):
    app = App("doubts")
    booked, failed = app.counter("booked"), app.counter("failed", window=timedelta(milliseconds=20))
    tokens = app.pool("tokens", limit=10, window=window)

    def rules():
        yield require(booked.count("L") <= 0)
        yield booked.add("L", when="done")
        yield failed.add("L", when="failed")
        yield tokens.take("t", 4)

    return rules


async def doubt(desk, rules, **line):
    desk.ask("X", rules, **line)
    assert await desk.cut() == ["X"]
    await desk.cut()
    caller, _ = desk.running["X"]
    desk.settle("X", Outcome.UNKNOWN)
    await desk.cut(10)
    return caller


@pytest.mark.parametrize("commit", [True, False])
@pytest.mark.parametrize("happened", [Outcome.SUCCESS, Outcome.REFUSAL])
def test_an_unknown_outcome_counts_until_it_is_settled(commit, happened):
    async def scenario(desk):
        await doubt(desk, carrier(), commit=commit)
        assert await desk.answer("X") == (Outcome.UNKNOWN, "null")
        # The rival would book the load a second time.
        desk.ask("Y", carrier(), commit=True)
        assert await desk.cut() == []
        assert await desk.cut() == []
        assert await desk.answer("Y") == (Outcome.UNFIT, "short: booked/L is 1 over")
        assert (await desk.balance("booked/L"), await desk.balance("failed/L")) == (1, 0)
        assert await desk.balance("tokens/t") == 4
        # Nothing is sent again, however long it takes.
        assert await desk.cut(1000) == [] and not desk.running
        reason = "null" if happened is Outcome.SUCCESS else "no such booking"
        desk.find("X", happened, reason)
        assert await desk.cut() == []
        assert await desk.settled() == ["X"]
        assert await desk.answer("X") == (happened, reason)
        await desk.cut()
        assert await desk.balance("booked/L") == (happened is Outcome.SUCCESS)
        # The failure dates from the time the call ended, so its window is over.
        assert await desk.balance("failed/L") == 0
        assert await desk.balance("tokens/t") == 4
        assert await desk.cut() == [] and not desk.running

    drive(scenario)


def test_a_correction_dates_from_the_end_of_the_call():
    async def scenario(desk):
        await doubt(desk, carrier(timedelta(milliseconds=15)), commit=True)
        await desk.cut()
        assert (await desk.balance("tokens/t"), await desk.balance("failed/L")) == (4, 0)
        desk.find("X", Outcome.REFUSAL)
        await desk.cut(20)
        await desk.cut()
        assert (await desk.balance("booked/L"), await desk.balance("failed/L")) == (0, 1)
        await desk.cut(24)
        assert await desk.balance("tokens/t") == 4
        await desk.cut(25)
        assert (await desk.balance("tokens/t"), await desk.balance("failed/L")) == (0, 1)
        await desk.cut(29)
        assert await desk.balance("failed/L") == 1
        await desk.cut(30)
        assert await desk.balance("failed/L") == 0

    drive(scenario)


@pytest.mark.parametrize("happened", [Outcome.SUCCESS, Outcome.REFUSAL])
def test_a_hold_in_doubt_is_undone_only_once_it_is_known_to_exist(happened):
    pool = App("release").pool("slots", limit=1, window=timedelta(milliseconds=50))

    async def scenario(desk):
        await doubt(desk, lambda: [pool.take("p", 1)])
        desk.withdraw("X")
        for _ in range(3):
            assert await desk.cut() == [] and not desk.running
        desk.find("X", happened)
        assert await desk.cut() == (["X"] if happened is Outcome.SUCCESS else [])
        if happened is Outcome.SUCCESS:
            # The undo keeps the rules it was declared with, on a balance of its own.
            await desk.cut()
            assert await desk.balance(Account.UNDO_USE(("slots", "p"))) == 1
            desk.settle("X")
            assert await desk.cut() == []
        assert await desk.cut() == [] and not desk.running

    drive(scenario)


def test_a_replacement_in_doubt_hides_the_old_receipt():
    async def scenario(desk):
        desk.pending += [
            ("actions", Update("hold", 0, -1)),
            ("actions", Update("hold", 1)),
        ]
        desk.ask("X", lambda: [])
        assert await desk.cut() == ["X"]
        await desk.cut()
        desk.settle("X")
        await desk.cut()
        assert await desk.answer("X") == (Outcome.SUCCESS, "null")
        desk.ask("X", lambda: [], target="2")
        assert await desk.cut() == ["X"]
        desk.operations["X"] = f"X@{desk.db.epoch}"
        await desk.cut()
        desk.settle("X", Outcome.UNKNOWN)
        await desk.cut()
        assert await desk.answer("X", target="2") == (Outcome.UNKNOWN, "null")
        # Going back to the old target waits as well, because the old hold may be gone.
        desk.ask("X", lambda: [], target="1")
        for _ in range(2):
            assert await desk.cut() == []
            assert await desk.answer("X") is None
        desk.find("X", Outcome.REFUSAL)
        await desk.cut()
        assert await desk.answer("X") == (Outcome.SUCCESS, "null")
        assert await desk.cut() == []

    drive(scenario)


def test_a_lookup_waits_its_turn_and_asks_until_it_can_tell():
    async def scenario(desk):
        desk.pending.append(("lookups", Update("hold", 30)))
        await doubt(desk, carrier(), commit=True)
        assert await desk.cut(39) == []
        assert await desk.cut(40) == ["X"]
        assert await desk.why() == {}
        await desk.cut(41)
        desk.settle("X", Outcome.UNKNOWN)
        assert await desk.cut(45) == []
        assert await desk.answer("X") == (Outcome.UNKNOWN, "null")
        assert await desk.cut(74) == []
        assert await desk.cut(75) == ["X"]
        await desk.cut()
        desk.settle("X", Outcome.SUCCESS)
        assert await desk.cut() == []
        assert await desk.answer("X") == (Outcome.SUCCESS, "null")
        await desk.cut()
        assert await desk.balance("booked/L") == 1
        assert await desk.cut(500) == [] and not desk.running

    drive(scenario)


def test_a_person_overrules_a_lookup_and_the_late_answer_changes_nothing():
    async def scenario(desk):
        desk.pending.append(("lookups", Update("hold", 5)))
        await doubt(desk, carrier(), commit=True)
        assert await desk.cut(15) == ["X"]
        await desk.cut()
        desk.find("X", Outcome.SUCCESS)
        assert await desk.cut() == []
        desk.settle("X", Outcome.REFUSAL)
        assert await desk.cut() == []
        assert await desk.settled() == []
        assert await desk.answer("X") == (Outcome.SUCCESS, "null")
        await desk.cut()
        assert await desk.balance("booked/L") == 1

    drive(scenario)


@pytest.mark.parametrize("first", [Outcome.SUCCESS, Outcome.REFUSAL])
def test_both_answers_in_one_cut_settle_it_once(first):
    async def scenario(desk):
        desk.pending.append(("lookups", Update("hold", 5)))
        await doubt(desk, carrier(), commit=True)
        assert await desk.cut(15) == ["X"]
        await desk.cut()
        desk.find("X", first)
        desk.settle("X", Outcome.REFUSAL if first is Outcome.SUCCESS else Outcome.SUCCESS)
        await desk.cut()
        assert await desk.settled() == ["X"]
        assert await desk.answer("X") == (first, "null")

    drive(scenario)


@pytest.mark.parametrize("threads", [1, 3])
@pytest.mark.parametrize("asked", [False, True], ids=["person", "lookup"])
@pytest.mark.parametrize("ended", [Outcome.SUCCESS("null"), Outcome.REFUSAL("")], ids=["success", "refusal"])
def test_settling_a_doubt_wakes_its_reader_once(ended, asked, threads):
    """The operation keeps its ID, so only the kind of evidence tells the reader that something changed."""

    async def scenario(desk):
        desk.pending.append(("lookups", Update("hold", 30)))
        caller = await doubt(desk, carrier(), commit=True)
        operation = desk.operations["X"]
        desk.cite("X", carrier(), Evidence.DISPUTED(operation), commit=True)
        for _ in range(3):
            assert await desk.cut() == [] and desk.rerun == []
        if asked:
            # The worker that made the call is busy. Another one asks about the same operation.
            desk.ask("Z", lambda: [], commit=True)
            assert await desk.cut() == ["Z"] and desk.running["Z"][0] == caller
            await desk.cut()
            assert await desk.cut(40) == ["X"]
            assert desk.running["X"][0] != caller
            await desk.cut()
            [sent] = [row for row in await desk.db.peek("delivery", desk.db.epoch) if row.key == desk.running["X"]]
            _, _, (_, _, context), _ = sent.value
            assert Context.of(context) is Context.INQUIRING and context.payload[0] == operation
            assert desk.rerun == []
            desk.settle("X", Outcome.of(ended), text=ended.payload)
        else:
            desk.find("X", Outcome.of(ended), ended.payload)
        woken = []
        for _ in range(3):
            await desk.cut()
            woken += desk.rerun
        assert woken == ["X"]
        assert await desk.answer("X") == (Outcome.of(ended), ended.payload)
        # The definitive outcome of the same operation is all that the next run cites.
        desk.cite("X", carrier(), Evidence.APPLIED(operation), commit=True)
        for _ in range(3):
            assert await desk.cut() == [] and desk.rerun == []

    drive(scenario, threads=threads)


def test_a_waiting_rival_starts_after_a_failure():
    booked = App("rivals").counter("booked")

    def rules():
        yield wait_for(booked.count("L") <= 0)
        yield booked.add("L", when="done")

    async def scenario(desk):
        await doubt(desk, rules, commit=True)
        desk.ask("Y", rules, commit=True)
        for _ in range(2):
            assert await desk.cut() == []
        assert await desk.why() == {"Y": [("balance", "booked/L", 0)]}
        desk.find("X", Outcome.REFUSAL)
        assert await desk.cut() == ["Y"]

    drive(scenario)
