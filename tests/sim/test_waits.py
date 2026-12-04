"""What a case waits on: people, deadlines, refreshed observable answers and failed observables.

The module's Simulation compresses time 1800-fold, so the refunds approval's
four-hour timeout takes eight seconds.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import BaseModel

from examples.workflows.refunds import app
from mz_workflows import ApprovalClosedError, Ctx, ObservableError, PermanentError, Workflow, observable, view
from mz_workflows.client import ApprovalRequest, CaseResult
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


napper = Workflow("napper")


@napper.run
async def nap(ctx: Ctx, inp: dict) -> str:
    await ctx.sleep(timedelta(hours=1), name="nap")
    return ctx.end("rested")


class AlarmTime(BaseModel):
    at_ms: int


alarm_times = view("alarm.times", key="id", row=AlarmTime)
alarm = Workflow("alarm")


@alarm.run
async def ring(ctx: Ctx, inp: dict) -> str:
    when = datetime.fromtimestamp(ctx.rows(alarm_times)[ctx.key].at_ms / 1000, tz=UTC)
    await ctx.sleep_until(when, name="ring")
    return ctx.end("rang")


@observable("carrier.status")
def status(tracking_no: str) -> str:
    raise NotImplementedError


watch = Workflow("watch")


@watch.run
async def poll(ctx: Ctx, inp: dict) -> str:
    answer = await ctx.observe(status, inp["tracking_no"], expire_after=timedelta(hours=2))
    ctx.log("tracked", status=answer)
    return answer  # The case stays live, so the answer is refreshed.


class Verdict(BaseModel):
    ok: bool


@observable("llm.judge")
async def judge(question: str) -> Verdict:
    raise NotImplementedError


asker = Workflow("asker")


@asker.run
async def ask(ctx: Ctx, inp: dict) -> str:
    try:
        await ctx.observe(judge, "Is it fine?")
    except ObservableError as e:
        return ctx.end(f"observable failed: {e}")
    return ctx.end("answered")


# Waits for whichever comes first, an approval or an hour, then for a "finish"
# event, so the case stays live after the first wait resolved.
chooser = Workflow("chooser")


@chooser.run
async def choose(ctx: Ctx, inp: dict) -> dict:
    winner, decision = await ctx.first(
        ctx.approval("go", show={"case": ctx.key}), ctx.sleep(timedelta(hours=1), name="wait"), name="go_or_wait"
    )
    await ctx.signal("finish")
    return ctx.end({"winner": winner, "outcome": None if decision is None else decision.outcome})


# Asks to pay the newest "amount" it was sent, for the hours its input gives (a week by default), and stays
# live with the answer. A "close" event ends the case.
payer = Workflow("payer")


@payer.run
async def pay_body(ctx: Ctx, inp: dict | None) -> str:
    if ctx.events("close"):
        return ctx.end("closed")
    amounts = ctx.events("amount")
    amount = amounts[-1] if amounts else 100
    hours = 24 * 7 if inp is None else inp["hours"]
    decision = await ctx.approval("pay", show={"amount": amount}, timeout=timedelta(hours=hours))
    return f"{decision.outcome} {amount}"


STATUS = {"T1": "in_transit"}


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        app.wf,
        app.fraud_review,
        napper,
        alarm,
        watch,
        asker,
        chooser,
        payer,
        actions=[app.refund, app.reship, app.send_email],
        observables=[app.track, app.classify, app.decide, app.risk_vote, app.write_reply, status, judge],
        views=[app.orders, app.payments, app.policy, app.signals, alarm_times],
        time_scale=1800,
    ) as sim:
        sim.table(app.policy).insert(
            {"policy_id": "default", "auto_limit_cents": 20000, "fraud_review_over_cents": 100000}
        )
        sim.observable(app.classify).returns(app.Intent(kind="damaged", claims=["broken"]))
        sim.observable(app.write_reply).returns("Thanks for writing in.")
        sim.observable(judge).raises(PermanentError("the model backend timed out"))
        sim.observable(status).returns(lambda tracking_no: STATUS[tracking_no])
        yield sim


def order(sim: Simulation, order_id: str, total: int = 40000) -> None:
    sim.table(app.orders).insert({"order_id": order_id, "total_cents": total, "tracking_no": None})
    sim.table(app.payments).insert({"order_id": order_id, "refunded_cents": 0, "open_chargeback": False})


def ticket(sim: Simulation, case_id: str, order_id: str) -> None:
    sim.cases(app.wf).insert(
        {
            "case_id": case_id,
            "order_id": order_id,
            "customer_id": "cust-1",
            "channel": "email",
            "body": "it arrived broken",
        }
    )


def refunded(sim: Simulation, order_id: str) -> list[int]:
    return [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == order_id]


def remedy(sim: Simulation, case_id: str) -> str | None:
    res = sim.result(app.wf, case_id)
    return None if res is None else res.output["kind"]


def asked_by(sim: Simulation, case_id: str) -> list:
    """The case's open refund approvals, which its `choose` step asks: a step
    runs as a child case whose ID starts with `<case>/`."""
    return [a for a in sim.approvals("refunds") if a.case_id.startswith(f"{case_id}/")]


def ask_for_approval(sim: Simulation, case_id: str, order_id: str) -> None:
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
    order(sim, order_id)
    ticket(sim, case_id, order_id)
    sim.settle()
    assert len(asked_by(sim, case_id)) == 1


def test_an_unanswered_approval_times_out(sim: Simulation) -> None:
    ask_for_approval(sim, "timeout", "o-timeout")
    sim.advance(timedelta(hours=4))
    assert remedy(sim, "timeout") == "reply_only" and refunded(sim, "o-timeout") == []


def test_a_rerun_keeps_the_approval_deadline(sim: Simulation) -> None:
    """The deadline is fixed when the `choose` step first asks. A re-run that asks
    again, because something else it read changed, does not move it."""
    ask_for_approval(sim, "rerun", "o-rerun")
    sim.advance(timedelta(hours=2))
    sim.table(app.policy).update("default", fraud_review_over_cents=200000)  # Read by the asking step.
    sim.advance(timedelta(hours=2))
    assert remedy(sim, "rerun") == "reply_only"


@pytest.mark.parametrize(
    "answer, kind, refunds",
    [
        pytest.param({"outcome": "rejected", "note": "not eligible"}, "reply_only", [], id="rejected"),
        pytest.param(
            {"outcome": "edited", "edited": app.Remedy(kind="refund", amount_cents=25000, rationale="partial")},
            "refund",
            [25000],
            id="edited",
        ),
    ],
)
def test_a_reviewer_can_reject_or_edit(sim: Simulation, answer: dict, kind: str, refunds: list[int]) -> None:
    case = answer["outcome"]
    ask_for_approval(sim, case, f"o-{case}")
    (request,) = asked_by(sim, case)
    sim.respond(request, **answer)
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, f"o-{case}") == refunds
    assert remedy(sim, case) == kind


def test_a_second_ticket_cannot_refund_an_order_twice(sim: Simulation) -> None:
    """A committed refund is per case, and a case that ended releases its claim on the order, so a later
    ticket declares a refund of its own. The payment provider refuses a refund beyond the charge, and the
    later ticket escalates."""

    paid: set[str] = set()

    def provider(args: app.Refund, key: str) -> None:
        if args.order_id == "o-shared" and paid - {key}:
            raise PermanentError("nothing left to refund")
        paid.add(key)

    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    sim.action(app.refund).runs(provider)
    order(sim, "o-shared")
    ticket(sim, "shared-1", "o-shared")
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, "o-shared") == [4000] and remedy(sim, "shared-1") == "refund"
    ticket(sim, "shared-2", "o-shared")
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, "o-shared") == [4000] and remedy(sim, "shared-2") == "escalate"


def test_sleep(sim: Simulation) -> None:
    sim.start(napper, "n-1")
    sim.settle()
    assert sim.result(napper, "n-1") is None
    sim.advance(timedelta(hours=1))
    assert sim.result(napper, "n-1") == CaseResult("done", "rested")


def test_handle_result_waits(sim: Simulation) -> None:
    """`result(timeout)` waits for the case to end, through a Simulation
    (which settles while it waits) and through a Client."""
    assert sim.start(napper, "h-1").result(timedelta(seconds=30)) == CaseResult("done", "rested")
    assert sim.client.start(napper, "h-2").result(timedelta(seconds=30)) == CaseResult("done", "rested")
    assert sim.client.case(napper, "h-1").result(timedelta(seconds=5)) == CaseResult("done", "rested")


def test_handle_result_times_out(sim: Simulation) -> None:
    for handle in (sim.start(napper, "h-3"), sim.client.start(napper, "h-4")):
        began = time.monotonic()
        with pytest.raises(TimeoutError):
            handle.result(timedelta(milliseconds=300))
        assert time.monotonic() - began < 5


def test_handle_send_and_stop(sim: Simulation) -> None:
    handle = sim.start(napper, "h-5")
    assert (handle.workflow, handle.case_id) == ("napper", "h-5")
    handle.send("poke", {"n": 1})
    handle.stop()
    sim.advance(timedelta(hours=1))
    assert sim.result(napper, "h-5") is None
    assert sim._query("SELECT name, payload FROM facts WHERE case_id = 'h-5' AND kind = 'event'") == [
        ("poke", {"n": 1})
    ]


def asked(sim: Simulation, case_id: str) -> list:
    """The case's open approvals. One asked in a scope has the case ID `<case>/<scope>`."""
    return [a for a in sim.approvals() if a.case_id.partition("/")[0] == case_id]


def test_first_is_sealed(sim: Simulation) -> None:
    """`ctx.first` returns the index and value of the wait that resolved first, sealed as scope
    `first:<name>`: once the timer won, a late approval leaves the queue and does not change the result."""
    sim.start(chooser, "first-1")
    sim.settle()
    (request,) = asked(sim, "first-1")
    sim.advance(timedelta(hours=1))
    assert sim.output(chooser, "first-1", scope="first:go_or_wait") == {"index": 1, "value": None}
    assert asked(sim, "first-1") == []
    with pytest.raises(ApprovalClosedError):
        sim.respond(request, "approved")
    sim.settle()
    sim.send(chooser, "first-1", "finish")
    assert sim.case(chooser, "first-1").result(timedelta(seconds=30)).output == {"winner": 1, "outcome": None}

    sim.start(chooser, "first-2")
    sim.settle()
    (request,) = asked(sim, "first-2")
    sim.respond(request, "approved")
    sim.settle()
    sim.send(chooser, "first-2", "finish")
    assert sim.case(chooser, "first-2").result(timedelta(seconds=30)).output == {"winner": 0, "outcome": "approved"}


def test_time_scale_parameter() -> None:
    """A one-hour sleep at time_scale=1800 takes about two seconds. Logical time
    trails the wall clock by about half a second, and settling adds a few, more
    under suite load. The bound only has to tell the scale apart from real time."""
    with Simulation(napper, time_scale=1800) as sim:
        began = time.monotonic()
        assert sim.start(napper, "fast").result(timedelta(seconds=60)) == CaseResult("done", "rested")
        assert 1 < time.monotonic() - began < 60


def test_sleep_until_moves_with_its_data(sim: Simulation) -> None:
    """A re-run that computes a different time moves the deadline, unlike `sleep`."""
    far = 4_102_444_800_000  # 2100-01-01
    sim.table(alarm_times).insert({"id": "r-1", "at_ms": far})
    sim.start(alarm, "r-1")
    sim.settle()
    timer = "SELECT fire_at::text::bigint FROM seal_state WHERE case_id = 'r-1' AND scope LIKE 'timer:%%'"
    assert sim._query(timer) == [(far,)]

    soon = int(time.time() * 1000) + 1000
    sim.table(alarm_times).update("r-1", at_ms=soon)
    sim.settle()
    assert sim._query(timer) == [(soon,)]
    sim.advance(timedelta(seconds=2) * sim.time_scale)
    assert sim.result(alarm, "r-1") == CaseResult("done", "rang")


def test_expire_after_refreshes_and_reruns_only_on_a_new_answer(sim: Simulation) -> None:
    sim.start(watch, "w-1", {"tracking_no": "T1"})
    sim.settle()
    sim.advance(timedelta(hours=2))
    assert len(sim.observable(status).calls()) >= 2  # Refetched once the answer expired.
    STATUS["T1"] = "delivered"
    sim.advance(timedelta(hours=2))
    assert sim._query("SELECT output FROM latest WHERE workflow = 'watch' AND case_id = 'w-1'") == [("delivered",)]
    logged = [
        r[0]
        for r in sim.conn.execute(
            "SELECT fields ->> 'status' FROM logs WHERE case_id = 'w-1' AND msg = 'tracked' ORDER BY at"
        ).fetchall()
    ]
    assert logged == ["in_transit", "delivered"]  # The same answer re-ran nothing.


def test_an_observable_failure_reaches_the_body(sim: Simulation) -> None:
    sim.start(asker, "a-1")
    sim.settle()
    res = sim.result(asker, "a-1")
    assert res is not None
    out = res.output
    assert out.startswith("observable failed:") and "timed out" in out


def pay_request(sim: Simulation, case_id: str) -> ApprovalRequest:
    (request,) = asked(sim, case_id)
    return request


def test_a_second_answer_to_a_request_still_asked_is_taken(sim: Simulation) -> None:
    sim.start(payer, "pay-1")
    sim.settle()
    request = pay_request(sim, "pay-1")
    sim.respond(request, "approved")
    sim.settle()
    assert sim.outcome(payer, "pay-1") == "approved 100"
    assert asked(sim, "pay-1") == []  # Answered: out of the queue, and still asked.
    sim.client.respond(request, "rejected", approver="ann")
    sim.settle()
    assert sim.outcome(payer, "pay-1") == "rejected 100"


def test_an_answer_to_a_replaced_request_is_refused(sim: Simulation) -> None:
    sim.start(payer, "pay-2")
    sim.settle()
    old = pay_request(sim, "pay-2")
    sim.send(payer, "pay-2", "amount", 200)
    sim.settle()
    assert pay_request(sim, "pay-2").show == {"amount": 200}
    with pytest.raises(ApprovalClosedError):
        sim.respond(old, "approved")
    with pytest.raises(ApprovalClosedError):
        sim.client.respond(old, "approved", approver="ann")
    sim.settle()
    assert asked(sim, "pay-2") != []


def test_an_answer_to_a_timed_out_request_is_refused(sim: Simulation) -> None:
    sim.start(payer, "pay-3", {"hours": 1})
    sim.settle()
    request = pay_request(sim, "pay-3")
    sim.advance(timedelta(hours=1))
    assert sim.outcome(payer, "pay-3") == "timed_out 100"
    with pytest.raises(ApprovalClosedError):
        sim.respond(request, "approved")


def test_an_answer_to_an_ended_case_is_refused(sim: Simulation) -> None:
    sim.start(payer, "pay-4")
    sim.settle()
    request = pay_request(sim, "pay-4")
    sim.send(payer, "pay-4", "close")
    sim.settle()
    assert sim.result(payer, "pay-4") == CaseResult("done", "closed")
    with pytest.raises(ApprovalClosedError):
        sim.respond(request, "approved")
