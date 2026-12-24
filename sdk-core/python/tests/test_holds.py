"""What the host does with holds, on the holds example.

Some tests script the session. The others run the whole core against a scripted runtime.
"""

from datetime import timedelta
from typing import Any

import pytest
from example.holds import APPLICATION, REQUESTS, RESERVE, Request, holds
from mz_sdk_python import ActionContext, Context, RequestRejected, Worker
from mz_sdk_python.declarations import Action, Application, Workflow, build
from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from test_actions import IDLE, drive
from test_python_host import runtime

from mz_workflows_contracts import ContractError, decode_application
from mz_workflows_contracts.protocol import runtime_pb2 as wire

ROW = '{"id":"r1"}'
RUN = pb.Output(run=pb.Run(token=1, fn="hold", args=ROW))
HANDLE = pb.Output(resume=pb.Resume(token=1, handle=7))


def frame(epoch: int = 10, **message: Any) -> wire.Frame:
    return wire.Frame(assignment=wire.AssignmentId(slot=1, epoch=epoch), **message)


INVOKE = frame(invoke=wire.Invoke(owner="hold:r1", fn="hold", args=ROW))


def test_the_artifact_has_the_grant_and_the_handler():
    app = decode_application(build(APPLICATION).data)
    (function,), (action,) = app.functions, app.actions
    assert (list(function.maintain), list(function.commit)) == (["reserve"], [])
    provider = action.provider
    assert (provider.undo, provider.update, provider.compensate) == (True, False, False)
    assert (provider.timeout_ms, provider.lookup_ms, provider.HasField("rules")) == (10_000, 0, False)


@pytest.mark.parametrize(
    ("answer", "end"),
    [
        ({"results": ['"seat-r1"']}, pb.Input(complete=pb.Complete(token=1, result='"seat-r1"'))),
        ({"refusal": "full"}, pb.Input(complete=pb.Complete(token=1, result='"refused"'))),
        ({"unknown": "timeout"}, pb.Input(pause=pb.Pause(token=1))),
    ],
    ids=["receipt", "refused", "unknown"],
)
def test_how_a_hold_ends(answer: dict[str, Any], end: pb.Input):
    inputs = drive(holds(), RUN, HANDLE, pb.Output(resume=pb.Resume(token=1, **answer)), IDLE)
    assert inputs == [
        pb.Input(declare=pb.Declare(token=1, action="reserve", target=ROW, maintain=True)),
        pb.Input(wait=pb.Wait(token=1, handles=[7])),
        end,
    ]


def provide(worker: Worker, kind: int, **fields: Any) -> pb.ProviderResult:
    run = pb.RunProvider(
        token=5, kind=kind, name="reserve", timeout_ms=10_000, operation="op-2", owner="hold:r1", key="r1", **fields
    )
    (result,) = drive(worker, pb.Output(provider=run), IDLE)
    return result.provider_result


def test_undo_checks_the_receipt():
    undo = pb.RunProvider.UNDO
    assert provide(holds(), undo, receipt='"seat-r1"') == pb.ProviderResult(token=5, returned="null")
    assert provide(holds(), undo, receipt='"seat-r2"') == pb.ProviderResult(token=5, failed=True)


def test_update_gets_the_receipt_and_the_new_target():
    seen: list[tuple[ActionContext, str, Request]] = []

    def update(operation: ActionContext, receipt: str, request: Request) -> str:
        seen.append((operation, receipt, request))
        return "seat-new"

    action = Action("reserve", Request, str, key="id", undo=True, update=True)
    worker = Worker()
    worker.action(action, apply=lambda op, request: "seat", undo=lambda op, receipt: None, update=update)
    result = provide(worker, pb.RunProvider.UPDATE, receipt='"seat-old"', target=ROW)
    assert result == pb.ProviderResult(token=5, returned='"seat-new"')
    assert seen == [(ActionContext("op-2", "hold:r1", "r1"), "seat-old", Request(id="r1"))]


def test_declarations_and_bindings_agree():
    plain = Action("plain", Request, str, key="id")
    with pytest.raises(ValueError, match="bind undo exactly"):
        Worker().action(RESERVE, apply=lambda op, request: "seat")
    with pytest.raises(ValueError, match="bind undo exactly"):
        Worker().action(plain, apply=lambda op, request: "seat", undo=lambda op, receipt: None)
    with pytest.raises(ValueError, match="bind update exactly"):
        Worker().action(
            RESERVE,
            apply=lambda op, request: "seat",
            undo=lambda op, receipt: None,
            update=lambda op, receipt, request: "seat",
        )
    with pytest.raises(ContractError, match="maintain needs an undo handler"):
        build(Application("test-1", (Workflow("hold", REQUESTS, str, maintains=(plain,)),)))


def test_the_core_declares_a_hold_and_later_undoes_it():
    replies = (
        INVOKE,
        frame(values=wire.Values(answers=[wire.Answer(result='"seat-r1"')])),
        frame(11, act=wire.Act(owner="hold:r1", action="reserve", key="r1", receipt='"seat-r1"', operation="op-2")),
    )
    with runtime(*replies) as (url, sent):
        holds().serve(build(APPLICATION).data, url)
    facts = [fact for message in sent for fact in message.batch.facts]
    (declared,) = [fact.declare for fact in facts if fact.HasField("declare")]
    assert declared == wire.Declaration(action="reserve", payload=ROW, kind="maintain")
    assert facts[-1].end.result == '"seat-r1"'
    assert [message.outcome.result for message in sent if message.HasField("outcome")] == ["null"]


def promote(flow: Workflow[Request, str]) -> list[wire.Declaration]:
    """Ask the core for a hold with a promotion, and return what it declared."""
    worker = Worker()

    @worker.workflow
    def hold(ctx: Context, request: Request) -> str:
        ctx.maintain(RESERVE, request, promote_after=timedelta(seconds=90))
        return "asked"

    worker.action(RESERVE, apply=lambda op, request: "seat", undo=lambda op, receipt: None)
    with runtime(INVOKE) as (url, sent):
        worker.serve(build(Application("test-1", (flow,))).data, url)
    return [fact.declare for message in sent for fact in message.batch.facts if fact.HasField("declare")]


def test_a_promotion_needs_the_grant_to_commit():
    both = Workflow("hold", REQUESTS, str, maintains=(RESERVE,), commits=(RESERVE,))
    (declared,) = promote(both)
    assert (declared.kind, declared.promote_after_ms) == ("maintain", 90_000)


def test_the_core_refuses_a_promotion_without_the_grant():
    worker = Worker()

    @worker.workflow
    def hold(ctx: Context, request: Request) -> str:
        with pytest.raises(RequestRejected, match="CODE_NOT_GRANTED"):
            ctx.maintain(RESERVE, request, promote_after=timedelta(seconds=90))
        return "refused"

    worker.action(RESERVE, apply=lambda op, request: "seat", undo=lambda op, receipt: None)
    with runtime(INVOKE) as (url, sent):
        worker.serve(build(APPLICATION).data, url)
    facts = [fact for message in sent for fact in message.batch.facts]
    assert [fact.WhichOneof("site") for fact in facts] == ["end"]
    assert facts[0].end.result == '"refused"'
