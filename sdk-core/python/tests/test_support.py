"""What the host does with an agent, on the support example.

The core decides each step. Most tests script the session, and the last one runs the whole core against
a scripted runtime.
"""

from typing import Any

import pytest
from example.support import APPLICATION, SUPPORT, script, support
from mz_sdk_python import Call, ModelRequest, ObservationFailed, Reply, Worker
from mz_sdk_python.codec import encode
from mz_sdk_python.declarations import build
from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import TypeAdapter
from test_actions import IDLE, drive
from test_python_host import runtime

from mz_workflows_contracts import application_pb2, decode_application, dumps, loads
from mz_workflows_contracts.protocol import runtime_pb2 as wire

TICKET = '{"id":"k1","order":"o1","text":"Where is it?"}'
ORDER = '{"id": "o1", "cents": 500}'
REFUND = '{"cents":500,"order":"o1"}'
INPUTS = dumps({"case": TICKET, "prompt": "Where is it?"})
DOUBT = "Nobody knows yet whether this happened."


def resume(**fields: Any) -> pb.Output:
    return pb.Output(resume=pb.Resume(token=1, **fields))


def replied(reply: Reply) -> str:
    return encode(TypeAdapter(Reply), reply)


def use(tool: str, **arguments: Any) -> Reply:
    return Reply(calls=[Call(id="c1", tool=tool, arguments=arguments)])


def step(state: Any, *outputs: pb.Output) -> tuple[list[pb.Input], bool, Any]:
    """Run one step of the agent. Return what it asked for, whether the run is over, and its state."""
    run = pb.Output(run=pb.Run(token=1, fn="support$turn", args=dumps([0, dumps(state), INPUTS])))
    *asked, end = drive(support(), run, *outputs, IDLE)
    stopped, _, after = loads(end.complete.result)
    return asked, stopped, loads(after)


def ask(state: Any, reply: Reply) -> tuple[list[pb.Input], bool, Any]:
    return step(state, resume(handle=1), resume(results=[replied(reply)]))


def told(state: Any) -> dict[str, Any]:
    """The last thing that the model hears about a call."""
    return state["history"][-1]["results"][-1]


def left(effect: pb.Remembered | None = None, **missed: str) -> pb.Output:
    return resume(left=pb.Left(effects={"refund/o1": effect} if effect is not None else {}, **missed))


def refund(**answer: str) -> pb.Remembered:
    return pb.Remembered(kind="commit", target=REFUND, answer=pb.Answer(**answer))


def test_the_example_builds_and_binds():
    app = decode_application(build(APPLICATION).data)
    names = [function.name for function in app.functions]
    assert names == sorted(support().functions) == ["support", "support$turn", "support$turn$range"]
    with pytest.raises(ValueError, match="bind exactly the tools"):
        Worker().agent(SUPPORT, prompt=lambda ticket: ticket.text)


def test_a_step_asks_the_model_what_the_artifact_declares():
    (observe, wait), stopped, state = ask({}, use("look"))
    assert observe.observe.name == "model"
    (request,) = TypeAdapter(tuple[ModelRequest]).validate_json(observe.observe.args, strict=True)
    assert (request.agent, request.prompt, request.history) == ("support", "Where is it?", [])
    assert [tool.name for tool in request.tools] == ["look", "pay_back", "suggest"]
    # The core adds this sentence, so the request can only have it from the artifact.
    assert request.tools[2].description.endswith("It does not carry it out.")
    assert wait == pb.Input(wait=pb.Wait(token=1, handles=[1]))
    assert not stopped
    assert state["history"][0]["reply"]["calls"][0]["tool"] == "look"


def test_a_tool_runs_with_its_own_grants():
    state = ask({}, use("look"))[2]
    (enter, read, leave), stopped, state = step(state, resume(), resume(value=ORDER), left())
    grants = application_pb2.Function.FromString(enter.enter_tool.function)
    assert grants == application_pb2.Function(name="look", views=["app.orders"])
    assert read == pb.Input(read=pb.Read(token=1, source="app.orders", key="o1"))
    assert leave == pb.Input(leave_tool=pb.LeaveTool(token=1))
    assert (told(state)["content"], told(state)["error"], stopped) == ({"id": "o1", "cents": 500}, False, False)


def test_effects_go_from_one_tool_to_the_next():
    state = ask({}, use("pay_back"))[2]
    outputs = (resume(), resume(value=ORDER), resume(handle=2), resume(results=['"r1"']), left(refund(result='"r1"')))
    asked, _, state = step(state, *outputs)
    assert asked[2] == pb.Input(declare=pb.Declare(token=1, action="refund", target=REFUND))
    assert told(state)["content"] == "r1"
    state = ask(state, use("look"))[2]
    enter = step(state, resume(), resume(value=ORDER), left(refund(result='"r1"')))[0][0]
    assert dict(enter.enter_tool.effects) == {"refund/o1": refund(result='"r1"')}


@pytest.mark.parametrize(
    ("outcome", "expected"),
    [
        (resume(refusal="too old"), "too old"),
        (resume(unknown="timeout"), DOUBT),
        (
            pb.Output(rejected=pb.Rejected(token=1, code=pb.Rejected.CODE_DECLINED, message="Asked already.")),
            "Asked already.",
        ),
    ],
    ids=["refused", "unknown", "declined"],
)
def test_the_model_hears_why_an_action_failed(outcome: pb.Output, expected: str):
    state = ask({}, use("pay_back"))[2]
    # The core declines a declaration. The other two come from the wait.
    asked = () if outcome.HasField("rejected") else (resume(handle=2),)
    state = step(state, resume(), resume(value=ORDER), *asked, outcome, left())[2]
    assert told(state)["error"]
    assert told(state)["content"].startswith(expected)


def test_an_unknown_outcome_that_the_tool_missed_reaches_the_model():
    state = ask({}, use("look"))[2]
    missed = left(refund(unknown="timeout"), unknown="timeout")
    state = step(state, resume(), resume(value=ORDER), missed)[2]
    assert told(state)["error"]
    assert told(state)["content"].startswith(DOUBT)


def test_the_model_hears_of_a_tool_error_and_of_invalid_arguments():
    state = step(ask({}, use("look"))[2], resume(), resume(), left())[2]
    assert told(state)["content"] == "There is no order o1."
    state = step(ask({}, use("look", order="o2"))[2], resume(), left())[2]
    assert told(state)["content"] == "Invalid arguments. order: Extra inputs are not permitted"


def test_a_proposal_changes_only_the_state():
    asked, _, state = step(ask({}, use("suggest", percent=10))[2], resume(), left())
    assert [operation.WhichOneof("operation") for operation in asked] == ["enter_tool", "leave_tool"]
    assert told(state)["content"] == "Proposed. Not carried out."
    target = {"order": "o1", "percent": 10}
    assert state["proposals"] == {"discount/o1": {"action": "discount", "target": target}}


def test_an_answer_is_checked():
    _, stopped, state = ask({}, Reply(output={"message": 1}))
    assert not stopped
    assert "message: Input should be a valid string" in state["history"][-1]["note"]
    _, stopped, state = ask(state, Reply(output={"message": "Done"}))
    assert stopped
    assert state["output"] == {"message": "Done"}


def test_a_model_without_an_answer_stops_the_run():
    failed = resume(refusal="no such model", observation_failed=True)
    _, stopped, state = step({}, resume(handle=1), failed)
    assert stopped
    assert (state["stopped"], state["detail"]) == ("failed", "no such model")


def model_job(worker: Worker) -> pb.ProviderResult:
    request = {
        **{name: "" for name in ("agent", "account", "instructions", "prompt")},
        **{"history": [], "tools": [], "output": {}},
    }
    run = pb.RunProvider(token=5, kind=pb.RunProvider.OBSERVE, name="model", timeout_ms=10_000, args=dumps([request]))
    (result,) = drive(worker, pb.Output(provider=run), IDLE)
    return result.provider_result


def test_a_job_asks_the_model():
    expected = replied(Reply(calls=[Call(id="call-0", tool="look", arguments={})]))
    assert model_job(support(script)) == pb.ProviderResult(token=5, returned=expected)

    def fail(request: ModelRequest) -> Reply:
        raise ObservationFailed("no such model")

    assert model_job(support(fail)) == pb.ProviderResult(token=5, refusal="no such model")


def test_the_core_runs_an_agent_to_its_answer():
    def frame(**message: Any) -> wire.Frame:
        return wire.Frame(assignment=wire.AssignmentId(slot=1, epoch=10), **message)

    def missing(position: int) -> wire.Frame:
        """No answer to a call yet, so the worker runs it."""
        return frame(found=wire.Found(reference=wire.Reference(position=position, occurrence="1")))

    def model(reply: Reply) -> wire.Frame:
        return frame(values=wire.Values(observations=[wire.Answer(result=replied(reply))]))

    replies = (
        frame(invoke=wire.Invoke(owner="support:k1", fn="support", args=TICKET)),
        missing(0),
        model(use("pay_back")),
        missing(1),
        frame(values=wire.Values(read_id=1, payload=ORDER)),
        frame(values=wire.Values(answers=[wire.Answer(result='"r1"', acquired=True)])),
        # The third and fourth steps are a range, which calls the third.
        missing(2),
        missing(3),
        model(Reply(output={"message": "It is refunded."})),
    )
    with runtime(*replies) as (url, sent):
        support().serve(build(APPLICATION).data, url)
    facts = [fact for message in sent for fact in message.batch.facts]
    (declared,) = [fact.declare for fact in facts if fact.HasField("declare")]
    assert (declared.action, declared.payload) == ("refund", REFUND)
    expected = {"detail": "", "output": {"message": "It is refunded."}, "proposals": [], "stopped": None}
    assert loads(facts[-1].end.result) == expected
