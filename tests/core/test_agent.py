"""Script a run of an agent with plain data. No model, tool or schema is involved."""

import json
import subprocess
import sys
from typing import Any

import pytest

from mz_workflows_contracts import dumps
from mz_workflows_contracts.schema_pb2 import Identity
from mz_workflows_core.agent import (
    PROPOSED,
    UNKNOWN,
    Ask,
    Call,
    Check,
    Conversation,
    Limits,
    Prepare,
    Reply,
    State,
    Stepped,
    Task,
    Use,
)
from mz_workflows_core.events import Left
from mz_workflows_core.tools import Declined, Effect

TASK = Task("agent", "team", "Be brief.", "Hé", [{"name": "look"}, {"name": "act"}], {"type": "object"})
TOOLS = ["look", "act"]
GO, END = Stepped(), Stepped(stop=True)


def start(state: State | None = None, **limits: int) -> Conversation:
    return Conversation(Limits(**limits), state or State())


def calls(*tools: str) -> Reply:
    return Reply(calls=[Call(str(i), tool, {"n": i}) for i, tool in enumerate(tools)])


def request(run: Conversation) -> dict[str, Any]:
    assert run.next(TOOLS) == Prepare()
    found = run.request(TASK)
    assert isinstance(found, Ask)
    return json.loads(found.request)


def last(run: Conversation) -> tuple[bool, Any]:
    result = run.state.history[-1].results[-1]
    return result.error, result.content


def test_imports_nothing_from_an_sdk():
    code = (
        "import sys, mz_workflows_core.agent\n"
        "names = {name.partition('.')[0] for name in sys.modules}\n"
        "print(sorted(names & {'mz_workflows', 'mz_workflows_runtime', 'pydantic', 'greenlet', 'websockets'}))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


def test_a_run_takes_one_step_for_each_turn_and_call():
    run = start()
    first = request(run)
    assert first == {
        "agent": "agent",
        "account": "team",
        "instructions": "Be brief.",
        "prompt": "Hé",
        "tools": TASK.tools,
        "output": TASK.output,
        "history": [],
    }
    assert run.replied(calls("look", "act")) == GO
    # A new object takes over at each step, as another worker would.
    run = start(run.state)
    assert run.next(TOOLS) == Use(Call("0", "look", {"n": 0}))
    assert run.used(Left({}), content=3) == GO
    effects = {"pay/a": Effect("commit", '"a"', result="1")}
    run = start(run.state)
    assert run.next(TOOLS) == Use(Call("1", "act", {"n": 1}))
    assert run.used(Left(effects), content="Done.") == GO
    assert run.state.effects == effects and run.state.calls == 2

    [past] = request(run)["history"]
    assert past["results"] == [
        {"id": "0", "tool": "look", "content": 3, "error": False},
        {"id": "1", "tool": "act", "content": "Done.", "error": False},
    ]
    assert run.replied(Reply(output={"ok": 1})) == Check({"ok": 1})
    assert run.accepted({"ok": True}) == END
    assert run.state.output == {"ok": True} and run.state.stopped is None


def test_a_wrong_answer_is_corrected_until_the_turns_run_out():
    run = start(turns=2)
    for _ in range(2):
        assert run.next(TOOLS) == Prepare()
        run.replied(Reply(output=1))
        assert run.rejected("too short") == GO
    assert run.state.history[0].note == "That is not a valid answer. too short"
    assert run.next(TOOLS) == END
    assert (run.state.stopped, run.state.detail) == ("schema", "That is not a valid answer. too short")


def test_turns_run_out():
    run = start(turns=1)
    run.replied(calls("look"))
    run.used(Left({}), content=1)
    assert run.next(TOOLS) == END
    assert (run.state.stopped, run.state.detail) == ("limit", "no answer in 1 turns")


def test_a_model_can_end_the_run():
    run = start()
    assert run.replied(Reply(stopped="refused", detail="policy")) == END
    assert (run.state.stopped, run.state.detail, run.state.history) == ("refused", "policy", [])
    run = start()
    assert run.unanswered("no such model") == END
    assert (run.state.stopped, run.state.detail) == ("failed", "no such model")


def test_calls_that_cannot_run_are_answered():
    run = start(calls=1)
    run.replied(calls("other", "look"))
    assert run.next(TOOLS) == GO
    assert last(run) == (True, "There is no tool other.")
    # The mistake counts.
    assert run.next(TOOLS) == GO
    assert last(run) == (True, "The limit on tool calls is reached. Give the final answer.")
    assert run.next(TOOLS) == Prepare()


def test_the_size_of_a_request_is_that_of_its_canonical_bytes():
    found = start().request(TASK)
    assert isinstance(found, Ask) and found.request == dumps(json.loads(found.request))
    size = len(found.request.encode())
    assert size > len(found.request)
    assert start(request_bytes=size).request(TASK) == found
    run = start(request_bytes=size - 1)
    assert run.request(TASK) == END
    assert (run.state.stopped, run.state.detail) == ("limit", f"the request reached {size} bytes")


DOUBT = f"{UNKNOWN} (timed out)"


@pytest.mark.parametrize(
    ("left", "failure", "told"),
    [
        (Left({}), None, (False, "value")),
        (Left({}), "broken", (True, "broken")),
        (Left({}, refusal="full"), None, (True, "full")),
        (Left({}, refusal=""), None, (True, "The action was refused.")),
        (Left({}, refusal="full"), "broken", (True, "broken")),
        (Left({}, unknown="timed out"), None, (True, DOUBT)),
        (Left({}, unknown="timed out", refusal="full"), None, (True, DOUBT)),
        (Left({}, unknown="timed out"), "broken", (True, f"broken {DOUBT}")),
    ],
)
def test_what_the_model_hears_when_a_tool_ends(left, failure, told):
    run = start()
    run.replied(calls("act"))
    run.used(left, content="value", failure=failure)
    assert last(run) == told


def test_the_last_proposal_for_a_key_counts():
    run, by = start(proposals=1), Identity(fields=["id"])
    assert run.propose("buy", by, '{"id":"a","units":1}') == PROPOSED
    assert run.propose("buy", by, '{"id":"a","units":1}') == PROPOSED
    assert run.propose("buy", by, '{"id":"a","units":2}').endswith("replaces the earlier proposal for buy/a.")
    with pytest.raises(Declined, match="1 proposals"):
        run.propose("buy", by, '{"id":"b","units":1}')
    [proposed] = run.state.proposals.values()
    assert (proposed.action, proposed.target) == ("buy", {"id": "a", "units": 2})


@pytest.mark.parametrize("limits", [{"turns": 0}, {"calls": -1}, {"request_bytes": 0}, {"proposals": True}])
def test_invalid_limits(limits):
    with pytest.raises(ValueError, match="invalid agent limit"):
        Limits(**limits)
