"""What the host does with decisions, time, frozen calls and grouped waits, against a scripted core."""

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from example.reminders import APPLICATION, reminders
from mz_sdk_python import Context, EffectRefused, Proposal, ReadContext, RequestRejected, Review, Worker
from mz_sdk_python.declarations import Action, Application, Decision, Pool, View, Workflow, build
from mz_workflows_host import host_pb2 as pb  # ty: ignore[import-not-found]
from pydantic import BaseModel
from test_actions import IDLE, REJECTED, drive

from mz_workflows_contracts import ContractError
from mz_workflows_contracts.application import decode_application
from mz_workflows_contracts.rules_pb2 import Rules


class Request(BaseModel):
    id: str
    hall: str


class Vote(BaseModel):
    id: str
    outcome: str


REQUESTS = View("app.requests", Request, "id")
VOTES = View("app.votes", Vote, "id")
SEATS = Pool("seats", 5)
QUOTE = Decision("quote", REQUESTS, int)
CLAIM = Decision("claim", REQUESTS, str, reads=(VOTES, QUOTE), limited_by=(SEATS,), wait=True)
SEND = Action("send", Request, str, key="id")

# As Materialize writes a row, which is not canonical.
ROW = '{"id": "A", "hall": "west"}'
RUN = pb.Output(run=pb.Run(token=1, fn="claim", args=ROW))
POLICY = pb.Output(policy=pb.RunPolicy(token=2, name="claim", payload=ROW, decision=True))
UNWIND = pb.Output(unwind=pb.Unwind(token=1))
UNWOUND = pb.Input(unwound=pb.Unwound(token=1))
NOON = datetime(2026, 12, 24, 12, tzinfo=UTC)
NOON_MS = 1_798_113_600_000


def answered(**fields: Any) -> pb.Output:
    return pb.Output(resume=pb.Resume(token=1, **fields))


def deciding(body: Callable[[ReadContext, Request], str | Proposal[str]]) -> Worker:
    worker = Worker()
    worker.decision(CLAIM, rules=lambda request: [SEATS.take(request.hall, 1)])(body)
    return worker


def running(body: Callable[[Context, Request], str]) -> Worker:
    worker = Worker()

    def claim(ctx: Context, request: Request) -> str:
        return body(ctx, request)

    worker.workflow(claim)
    worker.action(SEND, apply=lambda request, target: "sent")
    return worker


def test_a_decision_proposes_and_then_its_policy_runs():
    def claim(ctx: ReadContext, request: Request) -> Proposal[str]:
        return Proposal(f"won {request.hall}", otherwise="lost", deadline=NOON)

    decide, policy = drive(deciding(claim), RUN, POLICY, IDLE)
    assert decide == pb.Input(decide=pb.Decide(token=1, result='"won west"', otherwise='"lost"', deadline_ms=NOON_MS))
    assert policy.policy_result.token == 2
    (rule,) = Rules.FromString(policy.policy_result.rules).rules
    assert (rule.take.pool, rule.take.key, rule.take.units.constant) == ("seats", "west", 1)


def test_a_plain_result_is_a_proposal_with_nothing_else():
    worker = Worker()

    @worker.decision(QUOTE)
    def quote(ctx: ReadContext, request: Request) -> int:
        return 7

    run = pb.Output(run=pb.Run(token=1, fn="quote", args=ROW))
    assert drive(worker, run, IDLE) == [pb.Input(decide=pb.Decide(token=1, result="7"))]


def test_a_review():
    def claim(ctx: ReadContext, request: Request) -> Proposal[str]:
        release = {"rejected": "no", "expired": "late"}
        return Proposal("won", review=Review(VOTES, "approved", release, timedelta(hours=1)))

    (decide,) = drive(deciding(claim), RUN, IDLE)
    pending = pb.Review(
        source="app.votes",
        accept="approved",
        release={"rejected": '"no"', "expired": '"late"'},
        timeout_ms=3_600_000,
    )
    assert decide == pb.Input(decide=pb.Decide(token=1, result='"won"', pending=pending))


def test_none_is_a_result_and_not_a_missing_one():
    worker = Worker()
    nothing: Decision[Request, None] = Decision("claim", REQUESTS, type(None))

    @worker.decision(nothing)
    def claim(ctx: ReadContext, request: Request) -> Proposal[None]:
        return Proposal(None, otherwise=None)

    (decide,) = drive(worker, RUN, IDLE)
    assert decide == pb.Input(decide=pb.Decide(token=1, result="null", otherwise="null"))


def test_a_decision_reads_another_and_a_blocked_read_unwinds_it():
    def claim(ctx: ReadContext, request: Request) -> str:
        price = ctx.read(QUOTE, request.id)
        ctx.read(VOTES, request.id)
        return str(price)

    quote, vote, end = drive(deciding(claim), RUN, answered(value="7"), UNWIND, IDLE)
    assert quote == pb.Input(read=pb.Read(token=1, source="@quote", key="A"))
    assert vote == pb.Input(read=pb.Read(token=1, source="app.votes", key="A"))
    assert end == UNWOUND


def test_a_rejected_proposal_ends_the_session():
    with pytest.raises(RequestRejected):
        drive(deciding(lambda ctx, request: "won"), RUN, REJECTED)


def test_a_decision_cannot_act_or_use_the_clock():
    assert not {"call", "freeze", "commit", "await_all", "read_at", "sleep_until"} & set(dir(ReadContext))


def test_bindings_follow_the_declaration():
    worker = deciding(lambda ctx, request: "won")
    with pytest.raises(ValueError, match="already has a callback"):
        worker.decision(CLAIM, rules=lambda request: [])(lambda ctx, request: "won")
    with pytest.raises(ValueError, match="bind rules exactly"):
        Worker().decision(CLAIM)(lambda ctx, request: "won")
    with pytest.raises(ValueError, match="bind rules exactly"):
        Worker().decision(QUOTE, rules=lambda request: [])(lambda ctx, request: 7)


def test_the_declaration_of_a_decision():
    watch = Workflow("watch", REQUESTS, str, reads=(CLAIM,))
    app = decode_application(build(Application("test-1", (watch,))).data)
    claim, quote, reader = app.functions
    assert (claim.decision.over, claim.decision.rules.wait) == ("app.requests", True)
    assert claim.decision.rules.HasField("reserve_after_ms")
    assert (list(claim.views), list(claim.outputs)) == (["app.votes"], ["quote"])
    assert not quote.decision.HasField("rules")
    assert list(reader.outputs) == ["claim"]
    assert [pool.name for pool in app.pools] == ["seats"]
    with pytest.raises(ContractError, match="decision quote: wait needs limited_by"):
        build(Application("test-1", (replace(QUOTE, wait=True),)))


def test_the_reminders_example_builds_and_binds():
    names = [function.name for function in decode_application(build(APPLICATION).data).functions]
    worker = reminders()
    assert names == sorted([*worker.functions, *worker.decisions]) == ["approve", "remind"]


def test_the_clock_is_the_time_of_the_run():
    inputs = drive(running(lambda ctx, request: ctx.read_at().isoformat()), RUN, answered(read_at_ms=NOON_MS), IDLE)
    assert inputs == [
        pb.Input(clock=pb.Clock(token=1)),
        pb.Input(complete=pb.Complete(token=1, result='"2026-12-24T12:00:00+00:00"')),
    ]


@pytest.mark.parametrize("due", [True, False])
def test_sleep(due: bool):
    # A fraction of a millisecond rounds up, and another offset names the same time.
    when = (NOON + timedelta(microseconds=1)).astimezone(timezone(timedelta(hours=2)))

    def body(ctx: Context, request: Request) -> str:
        ctx.sleep_until(when)
        return "awake"

    sleep, end = drive(running(body), RUN, answered() if due else UNWIND, IDLE)
    assert sleep == pb.Input(sleep=pb.Sleep(token=1, deadline_ms=NOON_MS + 1))
    assert end == (pb.Input(complete=pb.Complete(token=1, result='"awake"')) if due else UNWOUND)


def test_a_time_needs_a_timezone():
    def body(ctx: Context, request: Request) -> str:
        ctx.sleep_until(datetime(2026, 12, 24))
        return "awake"

    with pytest.raises(ValueError, match="timezone"):
        drive(running(body), RUN)


def test_freeze_marks_the_call():
    worker = Worker()

    @worker.compute
    def price(ctx: Context, hall: str) -> int:
        return 4

    @worker.workflow
    def claim(ctx: Context, request: Request) -> int:
        return ctx.freeze(price, request.hall)

    # The first answer does not count before it is sealed, so the caller unwinds after the compute.
    compute = pb.Output(run=pb.Run(token=2, fn="price", args='["west"]'))
    call, complete, end = drive(worker, RUN, compute, UNWIND, IDLE)
    assert call == pb.Input(call=pb.Call(token=1, fn="price", args='["west"]', freeze=True))
    assert complete == pb.Input(complete=pb.Complete(token=2, result="4"))
    assert end == UNWOUND
    assert drive(worker, RUN, answered(value="4"), IDLE)[-1].complete.result == "4"


def both(ctx: Context, request: Request) -> str:
    first = ctx.commit(SEND, request)
    second = ctx.commit(SEND, request.model_copy(update={"id": "B"}))
    try:
        return ",".join(ctx.await_all([second, first]))
    except EffectRefused as refused:
        return f"refused: {refused}"


@pytest.mark.parametrize(
    ("answer", "result"),
    [({"results": ['"two"', '"one"']}, '"two,one"'), ({"refusal": "full"}, '"refused: full"')],
    ids=["receipts", "refusal"],
)
def test_await_all_is_one_wait_in_order(answer: dict[str, Any], result: str):
    handles = (answered(handle=7), answered(handle=8))
    *_, wait, complete = drive(running(both), RUN, *handles, answered(**answer), IDLE)
    assert wait == pb.Input(wait=pb.Wait(token=1, handles=[8, 7]))
    assert complete.complete.result == result


def test_an_effect_belongs_to_its_run():
    kept: list[Any] = []

    def body(ctx: Context, request: Request) -> str:
        if not kept:
            kept.append(ctx.commit(SEND, request))
            return "kept"
        return ctx.await_all(kept)[0]

    worker = running(body)
    drive(worker, RUN, answered(handle=7), IDLE)
    with pytest.raises(LookupError, match="belongs to the run"):
        drive(worker, RUN)
