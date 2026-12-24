"""The facts that a saga sends for each sequence of outcomes."""

import asyncio
import json

import pytest

from mz_workflows import App, Saga
from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_core.batch import answer_kind
from tests.protocol.test_actions import Command

MINE = pb.Answer(result='"r"', acquired=True)
THEIRS = pb.Answer(result='"r"')
UNDONE = pb.Answer(result="null")
FULL = pb.Answer(refusal="full")
LATE = pb.Answer(refusal="too late")
LOST = pb.Answer(unknown="timed out")
MISSING = pb.Answer()

app = App("sagas")
commands = app.view("app.commands", "id", Command)


@app.action(key="self")
async def take(name: str) -> str:
    return name


@take.undo
async def release(receipt: str) -> None:
    pass


@app.saga(over=commands, actions=[take])
async def three(saga: Saga, command: Command) -> str:
    for name in "abc":
        assert await saga.commit(take, name) == "r"
    return "done"


@app.saga(over=commands, actions=[take])
async def stubborn(saga: Saga, command: Command) -> str:
    for name in "abc":
        try:
            await saga.commit(take, name)
        except BaseException:  # noqa: BLE001
            pass
    return "done"


def trace(fn: str, *answers: pb.Answer) -> list[pb.Fact]:
    """Run the saga on these outcomes. It has to ask for all of them and no more."""
    facts, left = [], list(answers)

    async def exchange(batch):
        facts.extend(batch.facts)
        return pb.Frame(values=pb.Values(answers=[left.pop(0)])) if answer_kind(batch) else None

    asyncio.run(evaluate(app, pb.Invoke(fn=fn, owner=f"{fn}:k", args='{"name":"k"}'), exchange))
    assert not left
    return facts


def declared(facts: list[pb.Fact]) -> list[str]:
    return [json.loads(fact.declare.payload) for fact in facts if fact.HasField("declare")]


def reversals(facts: list[pb.Fact]) -> list[int]:
    return [fact.compensate for fact in facts if fact.HasField("compensate")]


COMPENSATED = {"status": "compensated", "failed_action": "take", "reason": "full"}
BLOCKED = {"status": "blocked", "failed_action": "take", "compensation": "take", "reason": "too late"}


# Each commit is a declaration and a fetch, so a, b and c are the facts 1, 3 and 5.
@pytest.mark.parametrize(
    ("answers", "reversed_", "result"),
    [
        ((MINE, THEIRS, MINE), [], {"status": "succeeded", "value": "done"}),
        ((FULL,), [], COMPENSATED),
        ((MINE, MINE, FULL, UNDONE, UNDONE), [3, 1], COMPENSATED),
        ((MINE, THEIRS, FULL, UNDONE), [1], COMPENSATED),
        ((MINE, MINE, FULL, LATE), [3], BLOCKED),
    ],
)
def test_how_a_saga_ends(answers, reversed_, result):
    facts = trace("three", *answers)
    assert reversals(facts) == reversed_
    assert json.loads(facts[-1].end.result) == result


@pytest.mark.parametrize(
    ("answers", "reversed_", "end"),
    [
        ((MINE, LOST), [], pb.End(paused=True)),
        ((MINE, MINE, FULL, LOST), [3], pb.End(paused=True)),
        ((MINE, MISSING), [], pb.End(suspended=True)),
        ((MINE, FULL, MISSING), [1], pb.End(suspended=True)),
    ],
)
def test_when_a_saga_waits(answers, reversed_, end):
    facts = trace("three", *answers)
    assert reversals(facts) == reversed_
    assert facts[-1].end == end


@pytest.mark.parametrize("missing", [LOST, MISSING])
def test_a_replay_repeats_the_facts_and_goes_on(missing):
    before = trace("three", MINE, MINE, FULL, missing)
    after = trace("three", MINE, MINE, FULL, UNDONE, UNDONE)
    assert after[: len(before) - 1] == before[:-1]
    assert reversals(after) == [3, 1]


def test_a_body_cannot_go_on_after_a_failure():
    facts = trace("stubborn", MINE, FULL, UNDONE)
    assert (declared(facts), reversals(facts)) == (["a", "b"], [1])
    assert json.loads(facts[-1].end.result) == COMPENSATED

    facts = trace("stubborn", MINE, LOST)
    assert (declared(facts), reversals(facts)) == (["a", "b"], [])
    assert facts[-1].end.paused
