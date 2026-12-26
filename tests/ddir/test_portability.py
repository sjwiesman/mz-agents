"""The order of a private enum is a detail of the runtime, and no answer depends on it.

One scenario runs on the installed declarations and on reordered ones. Only the lanes of the matching
Variant change with a declaration, so any other place that knows a lane makes the two runs differ.
"""

import re

import pytest
from pydantic import BaseModel

from mz_workflows import App, Live
from mz_workflows_runtime.codec import NONE, Tagged, Variant, checked
from mz_workflows_runtime.identities import Account, Rate, RuleFact
from mz_workflows_runtime.inputs import Operation, Outcome
from mz_workflows_runtime.providers import HISTORY, History
from mz_workflows_runtime.rules import PostingChange
from tests.ddir import desk as harness


class Limit(BaseModel):
    units: Live
    price: Live


def rotate(source: str, enum: type[Variant]) -> str:
    """Declare the first variant last, so that every variant gets another lane."""

    def moved(found: re.Match) -> str:
        first, *rest = found[2].split(" | ")
        assert len(rest) + 1 == len(enum)
        return f"{found[1]}{' | '.join([*rest, first])};"

    source, count = re.subn(rf"^(enum {enum.__name__} = )([^;]+);", moved, source, flags=re.MULTILINE)
    assert count == 1
    return source


def remap(patch: pytest.MonkeyPatch, enum: type[Variant]):
    """Give the members the lanes of the rotated declaration, for building terms and for reading them."""
    first, *rest = enum
    members = dict(enumerate([*rest, first]))
    lanes = {member: lane for lane, member in members.items()}
    patch.setattr(enum, "__call__", lambda member, payload=(): Tagged(lanes[member], payload))
    patch.setattr(enum, "of", classmethod(lambda cls, term: members[term.lane]))


def observe() -> dict:
    """Run holds, commits, an undo and priced decisions, and return what each of them led to."""
    app = App("portable")
    limits = app.view("limits", "side", Limit)
    room = app.pool("room", over=limits, limit="units", price="price")
    seen: dict = {"started": [], "assigned": [], "history": [], "answers": {}, "balances": []}

    async def scenario(desk):
        async def cut():
            seen["started"].append(await desk.cut())
            epoch = desk.db.epoch
            seen["assigned"] += sorted((row.key, desk.callers[row.value[0].payload]) for row in await rows("assigned"))
            seen["history"] += sorted((epoch, row.key, checked(HISTORY, row.value)) for row in await rows("history"))
            seen["balances"].append([await desk.balance(f"room/{side}") for side in ("buy", "sell")])

        async def rows(name):
            return await desk.db.peek(name, desk.db.epoch)

        for side in ("buy", "sell"):
            desk.live(limits, side, units=100, price=1)
        desk.decide("trade", [room.take("buy", 20), room.add("sell", 20)], review=("yes", "no"))
        await cut()
        # One worker takes the calls in turn. A hold and a commit compete for it.
        desk.ask("hold", lambda: [room.take("buy", 10)])
        desk.ask("commit", lambda: [room.take("buy", 5)], commit=True)
        desk.ask("lost", lambda: [room.take("buy", 7)], commit=True)
        desk.ask("large", lambda: [room.take("buy", 99)], commit=True)
        endings = {"hold": Outcome.SUCCESS, "commit": Outcome.REFUSAL, "lost": Outcome.UNKNOWN}
        await cut()
        for _ in endings:
            [name] = desk.running
            await cut()
            desk.settle(name, endings[name], text=name)
            await cut()
        # The approved trade and the calls that ended follow the new price.
        for side in ("buy", "sell"):
            desk.live(limits, side, price=2)
        desk.vote("trade", "yes")
        await cut()
        for name in (*endings, "large"):
            seen["answers"][name] = await desk.answer(name)
        seen["waiting"] = await desk.why()
        seen["decision"] = await desk.result("trade")
        # Without its owner the hold is undone.
        desk.withdraw("hold")
        await cut()
        assert list(desk.running) == ["hold"]
        await cut()
        desk.settle("hold")
        await cut()

    harness.drive(scenario, workers=1)
    return seen


@pytest.fixture(scope="module")
def baseline():
    return observe()


def test_the_scenario_reaches_the_variants(baseline):
    """Equal runs say something only if the calls differ in what they do and how they end."""
    history = [History(*row) for _, _, row in baseline["history"]]
    assert {(row.key, row.kind, row.status) for row in history} >= {
        ("hold", "maintain", "result"),
        ("commit", "commit", "refusal"),
        ("lost", "commit", "unknown"),
    }
    assert any(row.kind == "maintain" and row.target == NONE for row in history), "the undo has no target"
    assert baseline["answers"] == {
        "hold": (Outcome.SUCCESS, "hold"),
        "commit": (Outcome.REFUSAL, "commit"),
        "lost": (Outcome.UNKNOWN, "lost"),
        "large": None,
    }
    assert baseline["waiting"] == {"large": [("balance", "room/buy", 198)]}
    assert baseline["decision"] == ("yes", "resolved")
    assert len({tuple(row) for row in baseline["balances"]}) > 3


@pytest.mark.parametrize("enum", [Outcome, Operation, PostingChange, Account, RuleFact, Rate])
def test_a_private_enum_can_be_reordered(enum, baseline, monkeypatch):
    lanes = {member: member().lane for member in enum}
    program = harness.program
    monkeypatch.setattr(harness, "program", lambda workers: rotate(program(workers), enum))
    remap(monkeypatch, enum)
    assert all(member().lane != lane and enum.of(member()) is member for member, lane in lanes.items())
    assert observe() == baseline
