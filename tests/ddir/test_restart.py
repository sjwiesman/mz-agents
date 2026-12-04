"""Restarts on both engines. The Materialize runtime restarts against its durable tables; the ddir runtime
restarts against a new server, from its write-ahead log. Nothing answered is asked again, nothing sent is
sent again, and an attempt cut off mid-flight is resumed or handed to an operator by its idempotency."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from examples.workflows.refunds import app
from mz_workflows import Ctx, EffectError, Idempotent, Retry, Workflow, action
from mz_workflows.ddir.server import server_binary

WAIT = timedelta(seconds=60)


class Job(BaseModel):
    id: str


@action("restart.pay", key=("id",), idempotency=Idempotent(ttl=timedelta(days=30)), retry=Retry(max_attempts=3))
def pay(args: Job, idempotency_key: str) -> None: ...


@action("restart.mail", key=("id",))
def mail(args: Job, idempotency_key: str) -> None: ...


jobs = Workflow("restart_jobs")


@jobs.run
async def run_job(ctx: Ctx, inp: dict) -> str:
    try:
        await ctx.commit(pay if inp["idempotent"] else mail, Job(id=ctx.key), on_unknown="raise")
    except EffectError as e:
        return ctx.end(e.state)
    return ctx.end("confirmed")


class Stall:
    """An action body whose first call never returns, so a restart cuts it off mid-flight."""

    def __init__(self) -> None:
        self.started: list[str] = []

    async def __call__(self, args: Job, idempotency_key: str) -> None:
        self.started.append(idempotency_key)
        if len(self.started) == 1:
            await asyncio.sleep(3600)


@pytest.fixture(scope="module", params=["materialize", "ddir"])
def sim(request: pytest.FixtureRequest) -> Iterator[Any]:
    if request.param == "ddir":
        if server_binary() is None:
            pytest.skip("set $MZ_WORKFLOWS_DDIR_SERVER to a ddir_server binary")
        from mz_workflows.ddir.testing import DdirSimulation as make
    else:
        request.getfixturevalue("mz")
        from mz_workflows.testing import Simulation as make
    with make(
        app.wf,
        app.fraud_review,
        jobs,
        actions=[app.refund, app.reship, app.send_email, pay, mail],
        observables=[app.track, app.classify, app.decide, app.risk_vote, app.write_reply],
        views=[app.orders, app.payments, app.policy, app.signals],
        time_scale=1800,
    ) as s:
        s.table(app.policy).insert(
            {"policy_id": "default", "auto_limit_cents": 20000, "fraud_review_over_cents": 100000}
        )
        s.observable(app.classify).returns(app.Intent(kind="damaged", claims=["broken"]))
        s.observable(app.write_reply).returns("Thanks for writing in.")
        yield s


def test_a_restart_loses_nothing_and_repeats_nothing(sim: Any) -> None:
    sim.observable(app.decide).returns(app.Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
    sim.table(app.orders).insert({"order_id": "o-restart", "total_cents": 40000, "tracking_no": None})
    sim.table(app.payments).insert({"order_id": "o-restart", "refunded_cents": 0, "open_chargeback": False})
    sim.cases(app.wf).insert(
        {"case_id": "restart", "order_id": "o-restart", "customer_id": "c", "channel": "email", "body": "broken"}
    )
    sim.settle()
    decided = len(sim.observable(app.decide).calls())
    (request,) = [a for a in sim.approvals("refunds") if a.case_id.startswith("restart/")]

    sim.restart()
    sim.respond(request, "approved")
    sim.advance(timedelta(seconds=30))
    res = sim.result(app.wf, "restart")
    assert res.status == "done" and res.output["kind"] == "refund"
    assert len(sim.observable(app.decide).calls()) == decided  # Answered calls stay answered.
    assert [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == "o-restart"] == [30000]
    sim.restart()
    sim.settle()
    assert sim.result(app.wf, "restart") == res  # A finished case stays finished.
    assert [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == "o-restart"] == [30000]


@pytest.mark.parametrize("idempotent, final, sends", [(True, "confirmed", 2), (False, "unknown", 1)])
def test_an_attempt_cut_off_by_a_restart(sim: Any, idempotent: bool, final: str, sends: int) -> None:
    """An attempt that may have run is sent again with the same key if the action is idempotent, and goes to
    `unknown` otherwise."""
    case = f"cut-{idempotent}"
    stall = Stall()
    sim.action(pay if idempotent else mail).runs(stall)
    sim.start(jobs, case, {"idempotent": idempotent})
    deadline = time.monotonic() + 30
    while not stall.started:
        assert time.monotonic() < deadline, "the action was never called"
        time.sleep(0.02)
    sim.restart()
    assert sim.case(jobs, case).result(WAIT).output == final
    assert len(stall.started) == sends and len(set(stall.started)) == 1
