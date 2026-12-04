"""The same scenarios on both engines: Materialize (`Simulation`) and ddir (`DdirSimulation`).

The scenarios use only what both simulations offer: world tables, starts, scripts, settling, results,
approvals and responses. They cover what the ddir engine program decides: cases from a relation and from
code, steps, a child case, approvals with a deadline, observations and their failures, sleeps, effects with
a settle window, shared effects, cancellation, and admission of one effect per key.

The ddir runs need `$MZ_WORKFLOWS_DDIR_SERVER` (scripts/build_ddir.sh), the Materialize runs a reachable
Materialize; each skips without its engine.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from examples.workflows.refunds import app
from mz_workflows import Ctx, ObservableError, PermanentError, Workflow, action, observable, view
from mz_workflows.client import CaseResult
from mz_workflows.ddir.server import server_binary

napper = Workflow("napper")


@napper.run
async def nap(ctx: Ctx, inp: dict) -> str:
    await ctx.sleep(timedelta(hours=1), name="nap")
    return ctx.end("rested")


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


STATUS = {"T1": "in_transit"}


@observable("carrier.status")
def status(tracking_no: str) -> str:
    raise NotImplementedError


watch = Workflow("watch")


@watch.run
async def poll(ctx: Ctx, inp: dict) -> str:
    return await ctx.observe(status, inp["tracking_no"], expire_after=timedelta(hours=2))


class Errand(BaseModel):
    id: str


@action("errand.post", key=("id",), settle=timedelta(hours=1))
def post(args: Errand, idempotency_key: str) -> None: ...


errand = Workflow("errand")


@errand.run
def run_errand(ctx: Ctx, inp: dict) -> str:
    ctx.commit(post, Errand(id=ctx.key))
    return "posted"


class Booking(BaseModel):
    id: str
    who: str


@action("slot.book", key=("id",), settle=timedelta(minutes=10))
def book(args: Booking, idempotency_key: str) -> None: ...


class Want(BaseModel):
    slot: str
    who: str


wants = view("slots.wants", key="id", row=Want)
booker = Workflow("booker")


@booker.run
async def book_slot(ctx: Ctx, inp: dict) -> str:
    """Every case books one shared slot under its own name: one key, a version per case."""
    w = ctx.rows(wants)[ctx.key]
    await ctx.commit(book, Booking(id=w.slot, who=w.who))
    return w.who


WORKFLOWS = [app.wf, app.fraud_review, napper, asker, errand, booker, watch]
ACTIONS = [app.refund, app.reship, app.send_email, post, book]
TOOLS = [app.track, app.classify, app.decide, app.risk_vote, app.write_reply, judge, status]
VIEWS = [app.orders, app.payments, app.policy, app.signals, wants]


@pytest.fixture(scope="module", params=["materialize", "ddir"])
def sim(request: pytest.FixtureRequest) -> Iterator[Any]:
    if request.param == "ddir":
        if server_binary() is None:
            pytest.skip("set $MZ_WORKFLOWS_DDIR_SERVER to a ddir_server binary")
        from mz_workflows.ddir.testing import DdirSimulation

        make = DdirSimulation
    else:
        request.getfixturevalue("mz")
        from mz_workflows.testing import Simulation

        make = Simulation
    with make(*WORKFLOWS, actions=ACTIONS, observables=TOOLS, views=VIEWS, time_scale=1800) as s:
        s.table(app.policy).insert(
            {"policy_id": "default", "auto_limit_cents": 20000, "fraud_review_over_cents": 100000}
        )
        s.observable(app.classify).returns(app.Intent(kind="damaged", claims=["broken"]))
        s.observable(app.write_reply).returns("Thanks for writing in.")
        s.observable(judge).raises(PermanentError("the model backend timed out"))
        s.observable(app.risk_vote).returns(app.RiskVote(risk="low", reason="long-standing customer"))
        s.observable(status).returns(lambda tracking_no: STATUS[tracking_no])
        yield s


def order(sim: Any, order_id: str, total: int = 40000) -> None:
    sim.table(app.orders).insert({"order_id": order_id, "total_cents": total, "tracking_no": None})
    sim.table(app.payments).insert({"order_id": order_id, "refunded_cents": 0, "open_chargeback": False})


def ticket(sim: Any, case_id: str, order_id: str, customer: str = "cust-1") -> None:
    sim.cases(app.wf).insert(
        {
            "case_id": case_id,
            "order_id": order_id,
            "customer_id": customer,
            "channel": "email",
            "body": "it arrived broken",
        }
    )


def refunded(sim: Any, order_id: str) -> list[int]:
    return [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == order_id]


def remedy(sim: Any, case_id: str) -> str | None:
    res = sim.result(app.wf, case_id)
    return None if res is None else res.output["kind"]


def asked_by(sim: Any, case_id: str) -> list:
    """The case's open refund approvals, which its `choose` step asks."""
    return [a for a in sim.approvals("refunds") if a.case_id.startswith(f"{case_id}/")]


def ask_for_approval(sim: Any, case_id: str, order_id: str, amount: int = 30000) -> None:
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=amount, rationale="damaged"))
    order(sim, order_id, total=max(40000, amount))
    ticket(sim, case_id, order_id)
    sim.settle()
    assert len(asked_by(sim, case_id)) == 1


def test_a_small_refund_runs_to_the_end(sim: Any) -> None:
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    order(sim, "o-small")
    ticket(sim, "small", "o-small")
    sim.advance(timedelta(minutes=1))
    assert remedy(sim, "small") == "refund" and refunded(sim, "o-small") == [4000]
    assert "small" in [e.case_id for e in sim.action(app.send_email).applied()]


def test_an_approved_refund_is_applied(sim: Any) -> None:
    ask_for_approval(sim, "approved", "o-approved")
    (request,) = asked_by(sim, "approved")
    assert request.show["amount_cents"] == 30000 and request.queue == "refunds"
    sim.respond(request, "approved")
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, "o-approved") == [30000] and remedy(sim, "approved") == "refund"
    assert asked_by(sim, "approved") == []


def test_an_unanswered_approval_times_out(sim: Any) -> None:
    ask_for_approval(sim, "timeout", "o-timeout")
    sim.advance(timedelta(hours=4))
    assert remedy(sim, "timeout") == "reply_only" and refunded(sim, "o-timeout") == []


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
def test_a_reviewer_can_reject_or_edit(sim: Any, answer: dict, kind: str, refunds: list[int]) -> None:
    case = answer["outcome"]
    ask_for_approval(sim, case, f"o-{case}")
    (request,) = asked_by(sim, case)
    sim.respond(request, **answer)
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, f"o-{case}") == refunds
    assert remedy(sim, case) == kind


def test_a_chargeback_while_waiting_withdraws_the_request(sim: Any) -> None:
    """The `choose` step re-runs when a payment it read changes, and its request leaves the queue."""
    ask_for_approval(sim, "chargeback", "o-chargeback")
    sim.table(app.payments).update("o-chargeback", open_chargeback=True)
    sim.advance(timedelta(minutes=1))
    assert asked_by(sim, "chargeback") == []
    assert remedy(sim, "chargeback") == "reply_only" and refunded(sim, "o-chargeback") == []


def test_a_large_refund_waits_for_a_fraud_review_child(sim: Any) -> None:
    sim.table(app.signals).insert({"customer_id": "cust-big", "chargebacks_90d": 0, "account_age_days": 900})
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=150000, rationale="damaged"))
    order(sim, "o-big", total=200000)
    ticket(sim, "big", "o-big", customer="cust-big")
    sim.settle()
    assert sim.result(app.fraud_review, "cust-big") == CaseResult(
        "done", {"risk": "low", "reason": "; ".join(["long-standing customer"] * 3)}
    )
    (request,) = asked_by(sim, "big")
    sim.respond(request, "approved")
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, "o-big") == [150000]


def test_a_second_ticket_cannot_refund_an_order_twice(sim: Any) -> None:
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


def test_a_step_waiting_on_a_row_reruns_when_it_appears(sim: Any) -> None:
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    ticket(sim, "late-order", "o-late")
    sim.settle()
    assert sim.result(app.wf, "late-order") is None
    order(sim, "o-late")
    sim.advance(timedelta(minutes=1))
    assert sim.result(app.wf, "late-order").status == "done" and refunded(sim, "o-late") == [4000]


def test_sleep(sim: Any) -> None:
    sim.start(napper, "n-1")
    sim.settle()
    assert sim.result(napper, "n-1") is None
    sim.advance(timedelta(hours=1))
    assert sim.result(napper, "n-1") == CaseResult("done", "rested")


def test_handle_result_waits(sim: Any) -> None:
    assert sim.start(napper, "h-1").result(timedelta(seconds=30)) == CaseResult("done", "rested")


def test_an_observable_failure_reaches_the_body(sim: Any) -> None:
    sim.start(asker, "a-1")
    sim.settle()
    out = sim.result(asker, "a-1").output
    assert out.startswith("observable failed:") and "timed out" in out


def test_stop_withdraws_an_effect_before_admission(sim: Any) -> None:
    sim.start(errand, "e-1")
    sim.settle()
    sim.stop(errand, "e-1")
    sim.advance(timedelta(hours=1))
    assert [a for a in sim.action(post).calls() if a.id == "e-1"] == []


def test_an_effect_waits_for_its_settle_window(sim: Any) -> None:
    sim.start(errand, "e-2")
    sim.settle()
    assert [a for a in sim.action(post).calls() if a.id == "e-2"] == []
    sim.advance(timedelta(hours=1))
    assert [a.id for a in sim.action(post).applied() if a.id == "e-2"] == ["e-2"]
    assert sim.outcome(errand, "e-2") == "posted" and sim.result(errand, "e-2") is None


def test_versions_of_one_key_conflict_and_none_is_admitted(sim: Any) -> None:
    """Three cases book one slot with different args: three versions of one key, all inside their settle
    window. None is admitted while they conflict, and the cases wait for their outcomes."""
    for i in range(3):
        sim.table(wants).insert({"id": f"b-{i}", "slot": "slot-1", "who": f"w{i}"})
        sim.start(booker, f"b-{i}")
    sim.advance(timedelta(minutes=20))
    assert sim.action(book).calls() == []
    assert all(sim.result(booker, f"b-{i}") is None for i in range(3))


def test_two_big_refunds_from_one_customer_share_one_fraud_review(sim: Any) -> None:
    """The fraud review is a child keyed by customer: two tickets declare one case, whose three votes are
    asked once, and its result clears both tickets for a person."""
    sim.table(app.signals).insert({"customer_id": "cust-7", "chargebacks_90d": 0, "account_age_days": 2400})
    sim.observable(app.decide).returns(lambda prompt: app.Remedy(kind="refund", amount_cents=120000, rationale="dead"))
    votes = len(sim.observable(app.risk_vote).calls())
    for case, order_id in (("pair-1", "o-pair-1"), ("pair-2", "o-pair-2")):
        order(sim, order_id, total=200000)
        ticket(sim, case, order_id, customer="cust-7")
    sim.settle()
    assert len(sim.observable(app.risk_vote).calls()) - votes == 3
    requests = asked_by(sim, "pair-1") + asked_by(sim, "pair-2")
    assert len(requests) == 2
    for r in requests:
        sim.respond(r, "approved", approver="ann", shown=r.show)
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, "o-pair-1") == [120000] and refunded(sim, "o-pair-2") == [120000]


def test_a_lost_parcel_is_reshipped(sim: Any) -> None:
    sim.observable(app.track).returns(app.Tracking(status="lost"))
    sim.observable(app.decide).returns(app.Remedy(kind="reship", rationale="lost in transit"))
    sim.table(app.orders).insert({"order_id": "o-lost", "total_cents": 5000, "tracking_no": "TRK-5"})
    sim.table(app.payments).insert({"order_id": "o-lost", "refunded_cents": 0, "open_chargeback": False})
    ticket(sim, "lost", "o-lost")
    sim.advance(timedelta(minutes=1))
    assert remedy(sim, "lost") == "reship"
    assert [r.order_id for r in sim.action(app.reship).applied()] == ["o-lost"]


def test_expire_after_asks_again_once_the_answer_expires(sim: Any) -> None:
    sim.start(watch, "w-1", {"tracking_no": "T1"})
    sim.settle()
    asked = len(sim.observable(status).calls())
    sim.advance(timedelta(hours=2))
    assert len(sim.observable(status).calls()) > asked
