"""Cases across restarts, cancellations, failures and handlers.

The module's Simulation runs maintenance every 0.3 s, so every scenario here
also checks that maintenance never changes an outcome.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from examples.refunds import app
from mz_agents.sdk import (
    Ctx,
    EffectError,
    Idempotent,
    Revisit,
    Workflow,
    action,
)
from mz_agents.runtime.sealer import Sealer
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


class Order(BaseModel):
    sku: str


class Shipment(BaseModel):
    order_id: str
    sku: str


class Recall(BaseModel):
    order_id: str


shipping = Workflow("shipping")
shipping.cases("ship.orders", key="order_id", columns=("sku",))
decisions = shipping.view("ship.decisions", key="order_id", columns=("ship",))


@action("wh.ship", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def ship(args: Shipment, idempotency_key: str) -> None: ...


@action("wh.recall", key=("order_id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
def recall(args: Recall, idempotency_key: str) -> None: ...


@shipping.step
async def decide(ctx: Ctx, order: Order) -> dict:
    d = ctx.read(decisions, ctx.key)
    if d is None or not d.ship:
        return {"shipped": False}
    try:
        await ctx.act(ship, Shipment(order_id=ctx.key, sku=order.sku))
    except EffectError:
        return {"shipped": False, "failed": True}
    return {"shipped": True}


@shipping.revisit(decide)
async def undo(ctx: Ctx, change: Revisit) -> None:
    for e in change.effects:
        if e.action == ship.name:
            ctx.act(recall, Recall(order_id=e.args.order_id))


class Errand(BaseModel):
    id: str


errand = Workflow("errand")


@action("errand.post", key=("id",), settle=timedelta(hours=1))
def post(args: Errand, idempotency_key: str) -> None: ...


@errand.step
def run(ctx: Ctx, inp: dict) -> str:
    ctx.act(post, Errand(id=ctx.key))
    return "posted"


# A step that finishes on the flag it read. `during_run` hooks run inside the step's
# invocation, after its read and before the runtime records it.
flagged = Workflow("flagged")
flags = flagged.view("f.flags", key="id", columns=("n",))
during_run: list[Callable[[], None]] = []


@flagged.step
def finish_on_flag(ctx: Ctx, inp: dict) -> dict:
    n = ctx.read(flags, ctx.key).n
    while during_run:
        during_run.pop()()
    ctx.finish()
    return {"flag": n}


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(app.wf, app.fraud_review, shipping, errand, flagged,
                    actions=[app.refund, app.reship, app.send_email, ship, recall, post], tools=[app.track],
                    maintenance_every=timedelta(seconds=0.3)) as sim:
        sim.table(app.policy).insert({"auto_limit_cents": 20000, "fraud_review_over_cents": 100000})
        sim.model.on(app.Intent, app.Intent(kind="damaged", claims=["broken"]))
        sim.model.on(str, "Thanks for writing in.")
        yield sim


def order(sim: Simulation, order_id: str, total: int = 40000) -> None:
    sim.table(app.orders).insert({"order_id": order_id, "total_cents": total, "tracking_no": None})
    sim.table(app.payments).insert({"order_id": order_id, "refunded_cents": 0, "open_chargeback": False})


def ticket(sim: Simulation, case_id: str, order_id: str) -> None:
    sim.cases(app.wf).insert({"case_id": case_id, "order_id": order_id, "customer_id": "cust-1",
                              "channel": "email", "body": "it arrived broken"})


def shipped(sim: Simulation, a: object, order_id: str) -> list[str]:
    return [k for args, k, ok in sim.action(a).log if args.order_id == order_id and ok]


def test_revisit_compensates_an_effect_the_step_no_longer_wants(sim: Simulation) -> None:
    sim.table(decisions).insert({"order_id": "s-1", "ship": True})
    sim.cases(shipping).insert({"order_id": "s-1", "sku": "blender"})
    sim.settle()
    assert len(shipped(sim, ship, "s-1")) == 1

    sim.table(decisions).update("s-1", ship=False)
    sim.settle()
    assert len(shipped(sim, recall, "s-1")) == 1 and len(shipped(sim, ship, "s-1")) == 1
    assert sim.output(shipping, "s-1", "decide") == {"shipped": False}


def test_cancel_withdraws_an_effect_before_admission(sim: Simulation) -> None:
    sim.start(errand, "e-1")
    sim.settle()
    sim.client.cancel(errand, "e-1")
    sim.advance(timedelta(hours=1))
    assert sim.action(post).calls() == []


def test_a_failed_step_reruns_when_its_input_appears(sim: Simulation) -> None:
    sim.model.on(app.Remedy, app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    ticket(sim, "late-order", "o-late")  # triage needs the order row, which is not there yet.
    sim.settle()
    assert sim.result(app.wf, "late-order").status == "failed"

    order(sim, "o-late")
    sim.advance(timedelta(seconds=30))
    assert sim.result(app.wf, "late-order").status == "done"
    assert [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == "o-late"] == [4000]


def test_a_restart_loses_nothing_and_repeats_nothing(sim: Simulation) -> None:
    sim.model.on(app.Remedy, app.Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
    order(sim, "o-restart")
    ticket(sim, "restart", "o-restart")
    sim.settle()
    decided = len(sim.model.calls(app.Remedy))
    (request,) = [a for a in sim.approvals("refunds") if a.case_id == "restart"]

    sim.restart()
    sim.respond(request, "approved")
    sim.advance(timedelta(seconds=30))
    res = sim.result(app.wf, "restart")
    assert res.status == "done" and res.output["kind"] == "refund"
    assert len(sim.model.calls(app.Remedy)) == decided  # Answered calls stay answered.
    assert [r.amount_cents for r in sim.action(app.refund).applied() if r.order_id == "o-restart"] == [30000]


def test_a_restart_recovers_effects_left_mid_flight(sim: Simulation) -> None:
    """An attempt that may have run is retried with the same key if the action is
    idempotent, and goes to an operator otherwise. A reservation whose effect no
    longer holds is released."""
    def plant(effect_id: str, action: str, key: str, args: dict, *states: str) -> None:
        for state in states:
            sim.conn.execute("INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) "
                             "VALUES ('order_exception', %s, %s, %s, %s::jsonb, %s, now())",
                             [effect_id, action, key, json.dumps(args), state])

    def state(effect_id: str) -> str:
        return sim.conn.execute("SELECT state FROM effect_state WHERE effect_id = %s", [effect_id]).fetchone()[0]

    refund_id, email_id, gone_id = "a" * 32, "b" * 32, "c" * 32
    refund_args = {"order_id": "o-mid", "amount_cents": 700}
    plant(refund_id, app.refund.name, '["o-mid"]', refund_args, "admitted", "attempting")
    plant(email_id, app.send_email.name, '["mid","resolution"]',
          {"case_id": "mid", "purpose": "resolution", "customer_id": "c", "body": "hi"}, "admitted", "attempting")
    plant(gone_id, app.refund.name, '["o-gone"]', {"order_id": "o-gone", "amount_cents": 1}, "admitted")

    sim.restart()
    sim.settle()
    assert [(args.order_id, k) for args, k, _ in sim.action(app.refund).log if args.order_id == "o-mid"] == [
        ("o-mid", refund_id)]
    assert state(email_id) == "unknown" and not [a for a in sim.action(app.send_email).calls() if a.case_id == "mid"]
    assert state(gone_id) == "released"


def test_finish_over_stale_read_reruns(sim: Simulation) -> None:
    """A finishing run whose read changed before it was recorded does not end the
    case. The step re-runs on the new value, and that run's output is the result."""
    sim.table(flags).insert({"id": "s1", "n": 1})
    during_run.append(lambda: sim.table(flags).update("s1", n=2))
    sim.start(flagged, "s1")
    sim.settle()
    assert during_run == []
    assert sim.result(flagged, "s1").output == {"flag": 2}


def test_seal_recovered_after_restart(sim: Simulation, monkeypatch: pytest.MonkeyPatch) -> None:
    """A runtime that stops between reserving a seal and rechecking it leaves the
    reservation. The next runtime rechecks it on start and seals the case."""
    recheck = Sealer._sealable
    crashed: list[str] = []

    async def crash_once(self: Sealer, *args: object) -> bool:
        if not crashed:
            crashed.append("reserved")
            raise RuntimeError("stopped after reserving")
        return await recheck(self, *args)

    monkeypatch.setattr(Sealer, "_sealable", crash_once)
    sim.table(flags).insert({"id": "s2", "n": 7})
    sim.start(flagged, "s2")
    sim.settle()
    assert crashed and sim.result(flagged, "s2") is None
    reserved = "SELECT count(*) FROM seal_state WHERE state = 'reserved'"
    assert sim._query(reserved) == [(1,)]

    sim.restart()
    sim.settle()
    assert sim.result(flagged, "s2").output == {"flag": 7}
    assert sim._query(reserved) == [(0,)]


def test_maintenance_runs(sim: Simulation) -> None:
    """The scenarios above re-ran steps, so maintenance had superseded runs to delete."""
    deadline = time.monotonic() + 10
    while sim.conn.execute("SELECT count(*) FROM stale_runs").fetchone()[0] > 0:
        assert time.monotonic() < deadline, "maintenance did not delete the superseded runs"
        time.sleep(0.1)
