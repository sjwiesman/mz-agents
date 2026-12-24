"""What the host does with loops and sagas, on the trips example.

The core plans both. Most tests script the session, and the last one runs the whole core against a
scripted runtime.
"""

from typing import Any

import pytest
from example.trips import APPLICATION, FLIGHT, HOTEL, TRIPS, Trip, trips
from mz_sdk_python import Context, Continue, SagaContext, Worker
from mz_sdk_python.declarations import Action, Application, Loop, Saga, build
from mz_sdk_python.planning import Plan, PlanError
from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from test_actions import IDLE, drive
from test_python_host import runtime

from mz_workflows_contracts import ContractError, decode_application, dumps
from mz_workflows_contracts.protocol import runtime_pb2 as wire

TRIP = '{"id":"t1","nights":7}'
INPUT = '"t1"'


def run(fn: str, args: str, token: int = 1) -> pb.Output:
    return pb.Output(run=pb.Run(token=token, fn=fn, args=args))


def resume(token: int = 1, **fields: Any) -> pb.Output:
    return pb.Output(resume=pb.Resume(token=token, **fields))


def call(fn: str, *args: Any) -> pb.Input:
    return pb.Input(call=pb.Call(token=1, fn=fn, args=dumps(list(args))))


def complete(result: Any, token: int = 1) -> pb.Input:
    return pb.Input(complete=pb.Complete(token=token, result=dumps(result)))


def test_the_example_builds_and_binds():
    app = decode_application(build(APPLICATION).data)
    assert [function.name for function in app.functions] == sorted(trips().functions)
    assert {action.name for action in app.actions} == {
        "flight",
        "flight$compensate",
        "hotel",
        "hotel$compensate",
    }


def test_a_loop_calls_steps_and_then_ranges():
    inputs = drive(
        trips(),
        run("quote", TRIP),
        run("fare", dumps([0, "0", INPUT]), token=2),
        resume(2, value='{"id": "t1/0", "fare": 4}'),
        resume(value='[false,1,"4"]'),
        resume(value='[false,2,"9"]'),
        resume(value='[true,3,"9"]'),
        IDLE,
    )
    assert inputs == [
        call("fare", 0, "0", INPUT),
        pb.Input(read=pb.Read(token=2, source="app.legs", key="t1/0")),
        complete([False, 1, "4"], token=2),
        call("fare", 1, "4", INPUT),
        call("fare$range", 2, 2, "9", INPUT),
        complete(9),
    ]


def test_a_range_calls_its_halves_until_one_stops():
    inputs = drive(trips(), run("fare$range", dumps([4, 4, "9", INPUT])), resume(value='[true,5,"9"]'), IDLE)
    assert inputs == [call("fare$range", 4, 2, "9", INPUT), complete([True, 5, "9"])]


def test_a_missing_row_stops_the_loop():
    inputs = drive(trips(), run("fare", dumps([3, "9", INPUT])), resume(), IDLE)
    assert inputs[-1] == complete([True, 4, "9"])


def test_a_loop_returns_continue_or_stop():
    count = Loop("count", int, int)
    worker = Worker()

    @worker.loop(count)
    def step(ctx: Context, position: int, state: int, inputs: int) -> Any:
        return state

    with pytest.raises(TypeError, match="must return Continue or Stop"):
        drive(worker, run("count", '[0,"1","1"]'))
    with pytest.raises(ValueError, match="already has a callback"):
        worker.loop(count)(lambda ctx, position, state, inputs: Continue(state))


def committed(handle: int, **answer: Any) -> tuple[pb.Output, pb.Output, pb.Output]:
    """What the core answers to a declaration or a compensation, the wait for it and the look at it."""
    waited = {"results": [answer["result"]]} if "result" in answer else answer
    return resume(handle=handle), resume(**waited), resume(answer=pb.Answer(**answer))


def settled(handle: int) -> list[pb.Input]:
    return [
        pb.Input(wait=pb.Wait(token=1, handles=[handle])),
        pb.Input(inspect=pb.Inspect(token=1, handle=handle)),
    ]


def declare(action: str) -> pb.Input:
    return pb.Input(declare=pb.Declare(token=1, action=action, target=TRIP))


FLOWN = committed(1, result='"f1"', acquired=True)


def test_a_saga_that_succeeds():
    inputs = drive(trips(), run("book", TRIP), *FLOWN, *committed(2, result='"h1"', acquired=True), IDLE)
    assert inputs == [
        declare("flight"),
        *settled(1),
        declare("hotel"),
        *settled(2),
        complete({"status": "succeeded", "value": "f1 and h1"}),
    ]


def test_a_refusal_reverses_the_earlier_action():
    outputs = (*FLOWN, *committed(2, refusal="full"), *committed(3, result="null"))
    inputs = drive(trips(), run("book", TRIP), *outputs, IDLE)
    assert inputs[6:] == [
        pb.Input(compensate=pb.Compensate(token=1, handle=1)),
        *settled(3),
        complete({"status": "compensated", "failed_action": "hotel", "reason": "full"}),
    ]


def test_a_refused_compensation_blocks():
    outputs = (*FLOWN, *committed(2, refusal="full"), *committed(3, refusal="too late"))
    end = drive(trips(), run("book", TRIP), *outputs, IDLE)[-1]
    assert end == complete(
        {"status": "blocked", "failed_action": "hotel", "compensation": "flight", "reason": "too late"}
    )


@pytest.mark.parametrize(
    "outputs",
    [
        (*FLOWN, *committed(2, unknown="timeout")),
        (*FLOWN, *committed(2, refusal="full"), *committed(3, unknown="timeout")),
    ],
    ids=["commit", "compensation"],
)
def test_an_unknown_outcome_pauses_the_saga(outputs: tuple[pb.Output, ...]):
    assert drive(trips(), run("book", TRIP), *outputs, IDLE)[-1] == pb.Input(pause=pb.Pause(token=1))


def test_a_body_cannot_go_on_after_a_refusal():
    worker = trips()
    del worker.functions["book"]

    @worker.saga(Saga("book", TRIPS, str, actions=(FLIGHT, HOTEL)))
    def book(saga: SagaContext, trip: Trip) -> str:
        try:
            saga.commit(FLIGHT, trip)
        finally:
            # The body stops here again, and the core never hears of the hotel.
            saga.commit(HOTEL, trip)
        return "unreachable"

    inputs = drive(worker, run("book", TRIP), *committed(1, refusal="full"), IDLE)
    ended = complete({"status": "compensated", "failed_action": "flight", "reason": "full"})
    assert inputs == [declare("flight"), *settled(1), ended]


def test_the_compensator_gets_the_receipt_and_the_key_of_the_action(capsys: pytest.CaptureFixture[str]):
    acquired = {"operation": "op-1", "receipt": '"flight-t1"', "target": TRIP}
    provider = pb.RunProvider(
        token=5,
        kind=pb.RunProvider.APPLY,
        name="flight$compensate",
        timeout_ms=10_000,
        target=dumps(acquired),
        operation="op-2",
        owner="book:t1",
        key="op-1",
    )
    (result,) = drive(trips(), pb.Output(provider=provider), IDLE)
    assert result == pb.Input(provider_result=pb.ProviderResult(token=5, returned="null"))
    assert capsys.readouterr().out == "cancelled flight-t1\n"


def test_declarations_and_bindings_agree():
    with pytest.raises(ValueError, match="bind compensate exactly"):
        Worker().action(FLIGHT, apply=lambda request, trip: "f1")
    final = Action("final", Trip, str, key="id")
    with pytest.raises(ContractError, match="an inverse needs an action that can be reversed"):
        build(Application("test-1", (Saga("sell", TRIPS, str, actions=(final,)),)))


def test_a_refused_event_leaves_the_plan_as_it_was():
    plan = Plan("saga")
    with pytest.raises(PlanError, match="nothing is being reversed"):
        plan.send("reversed", answer={"result": "null"})
    assert plan.next == {"proceed": {}}


def test_the_core_reverses_a_commit():
    def frame(**message: Any) -> wire.Frame:
        return wire.Frame(assignment=wire.AssignmentId(slot=1, epoch=10), **message)

    def answer(**fields: Any) -> wire.Frame:
        return frame(values=wire.Values(answers=[wire.Answer(**fields)]))

    replies = (
        frame(invoke=wire.Invoke(owner="book:t1", fn="book", args=TRIP)),
        answer(result='"f1"', acquired=True),
        answer(refusal="full"),
        answer(result="null"),
    )
    with runtime(*replies) as (url, sent):
        trips().serve(build(APPLICATION).data, url)
    facts = [fact for message in sent for fact in message.batch.facts]
    assert [fact.declare.action for fact in facts if fact.HasField("declare")] == ["flight", "hotel"]
    # The flight is the first fact.
    assert [fact.compensate for fact in facts if fact.WhichOneof("site") == "compensate"] == [1]
    assert facts[-1].end.result == '{"failed_action":"hotel","reason":"full","status":"compensated"}'
