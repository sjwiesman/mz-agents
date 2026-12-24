"""What the host does with an agent that a workflow runs on a case."""

from typing import Any

import pytest
from mz_sdk_python import Call, Context, ModelRequest, Reply, Worker
from mz_sdk_python.codec import encode
from mz_sdk_python.declarations import Action, Agent, Application, Model, Tool, View, Workflow, build
from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import BaseModel, TypeAdapter
from test_actions import IDLE, drive
from test_python_host import runtime

from mz_workflows_contracts import decode_application, dumps, loads
from mz_workflows_contracts.protocol import runtime_pb2 as wire


class Order(BaseModel):
    id: str
    boxes: int


class Upgrade(BaseModel):
    order: str
    boxes: int


class Boxes(BaseModel):
    boxes: int


class Advice(BaseModel):
    message: str


ORDERS = View("app.orders", Order, "id")
UPGRADE = Action("upgrade", Upgrade, str, key="order")
RESERVE = Action("reserve", Order, str, key="id")
SUGGEST = Tool("suggest", "Suggest a larger order.", Boxes, proposes=UPGRADE)
HOLD = Tool("hold", "Reserve the boxes.", Boxes, commits=(RESERVE,))
MODEL = Model("model", "scripted-1")
ADVISOR = Agent("advisor", Order, Advice, model=MODEL, instructions="Advise the desk.", tools=(SUGGEST, HOLD))
WATCHER = Agent("watcher", ORDERS, Advice, model=MODEL, instructions="Watch.")
SHIP = Workflow("ship", ORDERS, str, calls=(ADVISOR,), commits=(RESERVE,))
APPLICATION = Application("case-1", (SHIP,))

ORDER = '{"boxes":3,"id":"A"}'
RUN = pb.Output(run=pb.Run(token=1, fn="ship", args=ORDER))


def suggest(ctx: Context, order: Order, arguments: Boxes) -> Upgrade:
    return Upgrade(order=order.id, boxes=arguments.boxes)


def hold(ctx: Context, order: Order, arguments: Boxes) -> str:
    return ctx.commit(RESERVE, order).await_result()


def advise(request: ModelRequest) -> Reply:
    raise AssertionError("the runtime answers for the model")


def worker() -> Worker:
    found = Worker()
    found.model(MODEL, advise)
    found.agent(ADVISOR, tools={SUGGEST: suggest, HOLD: hold})
    found.action(RESERVE, apply=lambda request, order: "r1")

    @found.workflow
    def ship(ctx: Context, order: Order) -> str:
        run = ctx.run(ADVISOR, order, f"Advise on {order.id}")
        boxes = [upgrade.boxes for upgrade in run.proposed(UPGRADE)]
        if run.output is None:
            return f"{run.stopped}: {run.detail} {boxes}"
        return f"{run.output.message} {boxes}"

    return found


def ship(**changes: Any) -> list[pb.Input]:
    """Run the workflow against an agent that ended like this."""
    ended = {
        "detail": "",
        "output": {"message": "Grow"},
        "proposals": [{"action": "upgrade", "target": {"order": "A", "boxes": 4}}],
        "stopped": None,
    }
    answer = pb.Output(resume=pb.Resume(token=1, value=dumps(ended | changes)))
    return drive(worker(), RUN, answer, IDLE)


def test_the_artifact_declares_a_compute():
    functions = {function.name: function for function in decode_application(build(APPLICATION).data).functions}
    assert functions.keys() == worker().functions.keys() == {"advisor", "advisor$turn", "advisor$turn$range", "ship"}
    advisor = functions["advisor"]
    assert advisor.HasField("compute")
    assert len(advisor.compute.args.root.tuple.items) == 2
    assert list(advisor.commit) == ["reserve"]
    assert "advisor" in functions["ship"].calls


def test_a_workflow_gets_the_typed_answer_and_the_proposals():
    call, end = ship()
    assert call == pb.Input(call=pb.Call(token=1, fn="advisor", args=f'[{ORDER},"Advise on A"]'))
    assert loads(end.complete.result) == "Grow [4]"


def test_a_run_that_stopped_has_no_output_and_no_targets():
    end = ship(output=None, stopped="limit", detail="12 turns")[-1]
    assert loads(end.complete.result) == "limit: 12 turns []"


def test_only_an_agent_over_a_view_has_a_prompt():
    with pytest.raises(ValueError, match="bind prompt exactly"):
        Worker().agent(ADVISOR, prompt=lambda order: order.id, tools={SUGGEST: suggest, HOLD: hold})
    with pytest.raises(ValueError, match="bind prompt exactly"):
        Worker().agent(WATCHER)


@pytest.mark.parametrize(
    ("agent", "error", "message"),
    [
        (ADVISOR, LookupError, "belongs to another worker"),
        (WATCHER, TypeError, "runs for each row of its view"),
    ],
    ids=["unbound", "over a view"],
)
def test_a_workflow_runs_only_a_bound_agent_with_a_case(
    agent: Agent[Order, Advice], error: type[Exception], message: str
):
    found = Worker()
    found.agent(WATCHER, prompt=lambda order: order.id)

    @found.workflow
    def ship(ctx: Context, order: Order) -> str:
        return ctx.run(agent, order, "Go").detail

    with pytest.raises(error, match=message):
        drive(found, RUN)


def test_the_core_runs_the_agent_inside_the_workflow():
    def frame(**message: Any) -> wire.Frame:
        return wire.Frame(assignment=wire.AssignmentId(slot=1, epoch=10), **message)

    def missing(position: int) -> wire.Frame:
        """No answer to a call yet, so the worker runs it."""
        return frame(found=wire.Found(reference=wire.Reference(position=position, occurrence="1")))

    def model(reply: Reply) -> wire.Frame:
        return frame(values=wire.Values(observations=[wire.Answer(result=encode(TypeAdapter(Reply), reply))]))

    replies = (
        frame(invoke=wire.Invoke(owner="ship:A", fn="ship", args=ORDER)),
        # The agent, and then its first two steps.
        missing(0),
        missing(1),
        model(Reply(calls=[Call(id="c1", tool="suggest", arguments={"boxes": 4})])),
        missing(2),
        # The third and fourth steps are a range, which calls the third.
        missing(3),
        missing(4),
        model(Reply(output={"message": "Grow"})),
    )
    with runtime(*replies) as (url, sent):
        worker().serve(build(APPLICATION).data, url)
    facts = [fact for message in sent for fact in message.batch.facts]
    assert loads(facts[-1].end.result) == "Grow [4]"
