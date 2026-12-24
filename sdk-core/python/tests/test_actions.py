"""What the host does with actions, against a scripted core.

The script holds the outputs of a core, and each test compares the inputs that the host gives it. The
tests of the core check the frames that belong to them.
"""

import threading
from collections.abc import Callable, Iterable
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from mz_sdk_python import ActionContext, Context, EffectRefused, EffectUnknown, Worker
from mz_sdk_python.declarations import Action, Pool, Take
from mz_sdk_python.worker import _Connection
from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import BaseModel
from websockets.exceptions import ConnectionClosedOK

from mz_workflows_contracts.rules_pb2 import Rules


class Order(BaseModel):
    id: str
    boxes: int


TRUCKS = Pool("trucks", 5)
BOOK = Action("book", Order, str, key="id", lookup_every=timedelta(seconds=30), limited_by=(TRUCKS,))
ORDER = '{"boxes":3,"id":"A"}'
FRAME = pb.Input(frame=b"assignment")
RUN = pb.Output(run=pb.Run(token=1, fn="ship", args=ORDER))
POLICY = pb.Output(policy=pb.RunPolicy(token=2, name="book", payload=ORDER))
HANDLE = pb.Output(resume=pb.Resume(token=1, handle=7))
IDLE = pb.Output(idle=pb.Idle())
REJECTED = pb.Output(rejected=pb.Rejected(code=pb.Rejected.CODE_UNEXPECTED_INPUT))
WAIT = pb.Input(wait=pb.Wait(token=1, handles=[7]))
CANCELLED = pb.Input(abort=pb.Abort(reason=pb.Abort.REASON_CANCELLED))
HOST_FAILED = pb.Input(abort=pb.Abort(reason=pb.Abort.REASON_HOST_FAILED))


class Script:
    """The session and the socket of one connection, which delivers one assignment and then closes."""

    def __init__(self, *outputs: pb.Output):
        self.outputs = list(outputs)
        self.inputs: list[pb.Input] = []
        self.assignments = [FRAME.frame]

    def step(self, raw: bytes) -> bytes:
        self.inputs.append(pb.Input.FromString(raw))
        if self.inputs[-1].HasField("abort"):
            return pb.Output(closed=pb.Closed(code=pb.Closed.CODE_CANCELLED)).SerializeToString()
        return self.outputs.pop(0).SerializeToString()

    def close(self) -> None:
        pass

    def send(self, frame: bytes) -> None:
        raise AssertionError("the script has no frames")

    def recv(self) -> bytes:
        if not self.assignments:
            raise ConnectionClosedOK(None, None)
        return self.assignments.pop()


def drive(worker: Worker, *outputs: pb.Output) -> list[pb.Input]:
    """Serve one assignment, and return what the core heard after its frame."""
    script: Any = Script(*outputs)
    try:
        _Connection(worker, script, script).serve(IDLE)
    finally:
        assert script.inputs[0] == FRAME
        assert not script.outputs
    assert script.inputs[-1] == CANCELLED
    return script.inputs[1:-1]


def book(request: ActionContext, order: Order) -> str:
    return f"truck-{request.key}"


def bind(
    ship: Callable[[Context, Order], str] = lambda ctx, order: ctx.commit(BOOK, order).await_result(),
    *,
    action: Action[Order, str] = BOOK,
    apply: Callable[[ActionContext, Order], str] = book,
    lookup: Callable[[ActionContext, Order], str] | None = book,
    rules: Callable[[Order], Iterable[Take]] | None = lambda order: [TRUCKS.take("all", order.boxes)],
) -> Worker:
    worker = Worker()

    def body(ctx: Context, order: Order) -> str:
        return ship(ctx, order)

    body.__name__ = "ship"
    worker.workflow(body)
    worker.action(action, apply=apply, lookup=lookup, rules=rules)
    return worker


def answered(**fields: Any) -> pb.Output:
    return pb.Output(resume=pb.Resume(token=1, **fields))


def complete(result: str) -> pb.Input:
    return pb.Input(complete=pb.Complete(token=1, result=result))


def test_a_commit_runs_the_policy_and_then_waits_for_the_receipt():
    worker = bind()
    declare, policy, *rest = drive(worker, RUN, POLICY, HANDLE, answered(results=['"truck-1"']), IDLE)
    assert declare == pb.Input(declare=pb.Declare(token=1, action="book", target=ORDER))
    assert policy.policy_result.token == 2
    (rule,) = Rules.FromString(policy.policy_result.rules).rules
    assert (rule.take.pool, rule.take.key, rule.take.units.constant) == ("trucks", "all", 3)
    assert rest == [WAIT, complete('"truck-1"')]


def test_the_policy_gets_a_target_of_its_own():
    seen: list[Order] = []

    def rules(order: Order) -> Iterable[Take]:
        seen.append(order)
        yield TRUCKS.take("all", order.boxes)

    def ship(ctx: Context, order: Order) -> str:
        seen.append(order)
        ctx.commit(BOOK, order)
        return "sent"

    drive(bind(ship, rules=rules), RUN, POLICY, HANDLE, IDLE)
    assert seen[0] == seen[1] and seen[0] is not seen[1]


def test_a_refusal_can_be_caught():
    def ship(ctx: Context, order: Order) -> str:
        try:
            return ctx.commit(BOOK, order).await_result()
        except EffectRefused as refused:
            return f"declined: {refused}"

    assert drive(bind(ship), RUN, HANDLE, answered(refusal="full"), IDLE)[-1] == complete('"declined: full"')


def test_an_unknown_outcome_pauses_the_call_after_its_cleanup():
    log: list[str] = []

    def ship(ctx: Context, order: Order) -> str:
        try:
            return ctx.commit(BOOK, order).await_result()
        finally:
            log.append("cleanup")

    paused = pb.Input(pause=pb.Pause(token=1))
    assert drive(bind(ship), RUN, HANDLE, answered(unknown="timeout"), IDLE)[-1] == paused
    assert log == ["cleanup"]


def test_an_unknown_outcome_can_give_an_interim_result():
    def ship(ctx: Context, order: Order) -> str:
        try:
            return ctx.commit(BOOK, order).await_result()
        except EffectUnknown:
            return "checking"

    assert drive(bind(ship), RUN, HANDLE, answered(unknown="timeout"), IDLE)[-1] == complete('"checking"')


def test_an_unknown_outcome_that_the_core_did_not_report_is_an_error():
    def ship(ctx: Context, order: Order) -> str:
        raise EffectUnknown("made up")

    with pytest.raises(EffectUnknown, match="made up"):
        drive(bind(ship), RUN, REJECTED)


def test_a_missing_receipt_unwinds_the_call():
    log: list[str] = []

    def ship(ctx: Context, order: Order) -> str:
        try:
            return ctx.commit(BOOK, order).await_result()
        except Exception:
            log.append("caught")
            raise
        finally:
            log.append("cleanup")

    unwind = pb.Output(unwind=pb.Unwind(token=1))
    assert drive(bind(ship), RUN, HANDLE, unwind, IDLE)[-1] == pb.Input(unwound=pb.Unwound(token=1))
    assert log == ["cleanup"]


def test_the_caller_cannot_catch_an_error_in_a_policy():
    log: list[str] = []

    def rules(order: Order) -> Iterable[Take]:
        return [Pool("trucks", 5).take("all", 1)]

    def ship(ctx: Context, order: Order) -> str:
        try:
            ctx.commit(BOOK, order)
        except Exception:  # noqa: BLE001
            log.append("caught")
        return "sent"

    with pytest.raises(ValueError, match="limited_by does not list pool trucks"):
        drive(bind(ship, rules=rules), RUN, POLICY)
    assert log == []


def provide(worker: Worker, kind: int = pb.RunProvider.APPLY, timeout_ms: int = 10_000) -> pb.ProviderResult:
    """Run one provider job, and return its only input after the frame."""
    run = pb.RunProvider(
        token=5,
        kind=kind,
        name="book",
        timeout_ms=timeout_ms,
        target=ORDER,
        operation="op-1",
        owner="ship:A",
        key="A",
    )
    (result,) = drive(worker, pb.Output(provider=run), IDLE)
    return result.provider_result


@pytest.mark.parametrize("kind", [pb.RunProvider.APPLY, pb.RunProvider.LOOKUP], ids=["apply", "lookup"])
def test_the_core_chooses_the_handler(kind):
    calls: list[tuple[str, ActionContext, Order]] = []

    def handler(name: str) -> Callable[[ActionContext, Order], str]:
        def handle(request: ActionContext, order: Order) -> str:
            calls.append((name, request, order))
            return name

        return handle

    name = "apply" if kind == pb.RunProvider.APPLY else "lookup"
    result = provide(bind(apply=handler("apply"), lookup=handler("lookup")), kind)
    assert result == pb.ProviderResult(token=5, returned=f'"{name}"')
    assert calls == [(name, ActionContext("op-1", "ship:A", "A"), Order(id="A", boxes=3))]


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (EffectRefused("full"), {"refusal": "full"}),
        (EffectUnknown("not listed yet"), {"unknown": "not listed yet"}),
        (ConnectionError("secret"), {"failed": True}),
        (SystemExit(1), {"failed": True}),
    ],
    ids=["refused", "unknown", "other error", "exit"],
)
def test_how_a_handler_fails(error, expected):
    def apply(request: ActionContext, order: Order) -> str:
        raise error

    assert provide(bind(apply=apply)) == pb.ProviderResult(token=5, **expected)


def test_a_receipt_of_another_type_is_invalid():
    def apply(request: ActionContext, order: Order) -> Any:
        return 7

    assert provide(bind(apply=apply)) == pb.ProviderResult(token=5, invalid=True)


def test_a_handler_that_takes_too_long_times_out():
    release = threading.Event()

    def apply(request: ActionContext, order: Order) -> str:
        release.wait(10)
        return "late"

    try:
        assert provide(bind(apply=apply), timeout_ms=20) == pb.ProviderResult(token=5, timed_out=True)
    finally:
        release.set()


def test_an_action_without_handlers_ends_the_session():
    script: Any = Script(pb.Output(provider=pb.RunProvider(token=5, kind=pb.RunProvider.APPLY, name="book")))
    with pytest.raises(LookupError, match="no handlers for action book"):
        _Connection(Worker(), script, script).serve(IDLE)
    assert script.inputs == [FRAME, HOST_FAILED]


def test_handlers_follow_the_declaration():
    plain = replace(BOOK, lookup_every=None, limited_by=())
    bind(action=plain, lookup=None, rules=None)
    with pytest.raises(ValueError, match="bind lookup exactly"):
        bind(lookup=None)
    with pytest.raises(ValueError, match="bind lookup exactly"):
        bind(action=plain, rules=None)
    with pytest.raises(ValueError, match="bind rules exactly"):
        bind(rules=None)
    with pytest.raises(ValueError, match="already has handlers"):
        bind().action(BOOK, apply=book, lookup=book, rules=lambda order: [])


def test_a_handler_is_a_plain_function():
    async def later(request: ActionContext, order: Order) -> Any:
        return "truck"

    with pytest.raises(TypeError, match="plain function"):
        bind(apply=later)  # ty: ignore[invalid-argument-type]
