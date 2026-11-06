"""What a case waits on: people, deadlines, refreshed tool answers and models.

The module's Simulation compresses time 1800-fold, so the refunds approval's
four-hour timeout takes eight seconds.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from examples.refunds import app
from mz_agents.client import CaseResult
from mz_agents.sdk import Ctx, ModelError, Workflow, tool
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


napper = Workflow("napper")


@napper.step
async def nap(ctx: Ctx, inp: dict) -> str:
    await ctx.sleep(timedelta(hours=1), name="nap")
    ctx.finish()
    return "rested"


@tool("carrier.status")
def status(tracking_no: str) -> str: ...


watch = Workflow("watch")


@watch.step
async def poll(ctx: Ctx, inp: dict) -> str:
    answer = await ctx.tool(status, inp["tracking_no"], fresh_for=timedelta(hours=2))
    ctx.log("tracked", status=answer)
    return answer


class Verdict(BaseModel):
    ok: bool


asker = Workflow("asker")


@asker.step
async def ask(ctx: Ctx, inp: dict) -> str:
    try:
        await ctx.model("Is it fine?", output=Verdict)
    except ModelError as e:
        ctx.finish()
        return f"model failed: {e}"
    return "answered"


STATUS = {"T1": "in_transit"}


def unavailable(request: object) -> Verdict:
    raise TimeoutError("the model backend timed out")


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(app.wf, app.fraud_review, napper, watch, asker,
                    actions=[app.refund, app.reship, app.send_email], tools=[app.track, status],
                    time_scale=1 / 1800) as sim:
        sim.table(app.policy).insert({"auto_limit_cents": 20000, "fraud_review_over_cents": 100000})
        sim.model.on(app.Intent, app.Intent(kind="damaged", claims=["broken"]))
        sim.model.on(str, "Thanks for writing in.")
        sim.model.on(Verdict, unavailable)
        sim.tool(status).returns(lambda tracking_no: STATUS[tracking_no])
        yield sim


def order(sim: Simulation, order_id: str, total: int = 40000) -> None:
    sim.table(app.orders).insert({"order_id": order_id, "total_cents": total, "tracking_no": None})
    sim.table(app.payments).insert({"order_id": order_id, "refunded_cents": 0, "open_chargeback": False})


def ticket(sim: Simulation, case_id: str, order_id: str) -> None:
    sim.cases(app.wf).insert({"case_id": case_id, "order_id": order_id, "customer_id": "cust-1",
                              "channel": "email", "body": "it arrived broken"})


def refunded(sim: Simulation, order_id: str) -> list[int]:
    return [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == order_id]


def remedy(sim: Simulation, case_id: str) -> str | None:
    res = sim.result(app.wf, case_id)
    return None if res is None else res.output["kind"]


def ask_for_approval(sim: Simulation, case_id: str, order_id: str) -> None:
    sim.model.on(app.Remedy, app.Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
    order(sim, order_id)
    ticket(sim, case_id, order_id)
    sim.settle()
    assert [a.case_id for a in sim.approvals("refunds")].count(case_id) == 1


def test_an_unanswered_approval_times_out(sim: Simulation) -> None:
    ask_for_approval(sim, "timeout", "o-timeout")
    sim.advance(timedelta(hours=4))
    assert remedy(sim, "timeout") == "reply_only" and refunded(sim, "o-timeout") == []


def test_a_rerun_keeps_the_approval_deadline(sim: Simulation) -> None:
    """The deadline is fixed when the step first asks. A re-run that asks again,
    because something else it read changed, does not move it."""
    ask_for_approval(sim, "rerun", "o-rerun")
    sim.advance(timedelta(hours=2))
    sim.table(app.policy).update(None, fraud_review_over_cents=200000)  # Read by the asking step.
    sim.advance(timedelta(hours=2))
    assert remedy(sim, "rerun") == "reply_only"


GUARD_SEES_OWN_REFUND = (
    "examples/refunds: after the refund is confirmed, resolve re-runs and reads refunded_cents with its own "
    "refund included, so guard() escalates a refund that already went out")


@pytest.mark.parametrize("answer, kind, refunds", [
    pytest.param({"outcome": "rejected", "note": "not eligible"}, "reply_only", [], id="rejected"),
    pytest.param({"outcome": "edited", "edited": app.Remedy(kind="refund", amount_cents=25000, rationale="partial")},
                 "refund", [25000], id="edited", marks=pytest.mark.xfail(strict=True, reason=GUARD_SEES_OWN_REFUND)),
])
def test_a_reviewer_can_reject_or_edit(sim: Simulation, answer: dict, kind: str, refunds: list[int]) -> None:
    case = answer["outcome"]
    ask_for_approval(sim, case, f"o-{case}")
    (request,) = [a for a in sim.approvals("refunds") if a.case_id == case]
    sim.respond(request, **answer)
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, f"o-{case}") == refunds
    assert remedy(sim, case) == kind


def test_two_tickets_for_one_order_share_one_refund(sim: Simulation) -> None:
    sim.model.on(app.Remedy, app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    order(sim, "o-shared")
    ticket(sim, "shared-1", "o-shared")
    ticket(sim, "shared-2", "o-shared")
    sim.advance(timedelta(minutes=1))
    assert refunded(sim, "o-shared") == [4000]  # key=(order_id,): one effect, two emitters.
    emails = [a.case_id for a in sim.action(app.send_email).applied()]
    assert {"shared-1", "shared-2"} <= set(emails)  # key=(case_id, purpose): one per case.


def test_sleep(sim: Simulation) -> None:
    sim.start(napper, "n-1")
    sim.settle()
    assert sim.result(napper, "n-1") is None
    sim.advance(timedelta(hours=1))
    assert sim.result(napper, "n-1") == CaseResult("done", "rested")


def test_fresh_for_refreshes_and_reruns_only_on_a_new_answer(sim: Simulation) -> None:
    sim.start(watch, "w-1", {"tracking_no": "T1"})
    sim.settle()
    sim.advance(timedelta(hours=2))
    assert len(sim.tool(status).calls()) >= 2  # Refetched once the answer expired.
    STATUS["T1"] = "delivered"
    sim.advance(timedelta(hours=2))
    assert sim.output(watch, "w-1", "poll") == "delivered"
    logged = [r[0] for r in sim.conn.execute(
        "SELECT fields ->> 'status' FROM logs WHERE case_id = 'w-1' AND msg = 'tracked' ORDER BY at").fetchall()]
    assert logged == ["in_transit", "delivered"]  # The same answer re-ran nothing.


def test_a_model_failure_reaches_the_step(sim: Simulation) -> None:
    sim.start(asker, "a-1")
    sim.settle()
    out = sim.result(asker, "a-1").output
    assert out.startswith("model failed:") and "timed out" in out
