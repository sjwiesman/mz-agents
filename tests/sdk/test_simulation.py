"""mz_agents.testing.Simulation, with the walkthrough's tests ported onto the
refunds example."""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import psycopg
import pytest
from pydantic import BaseModel

from examples.refunds import app
from mz_agents.sdk import Ctx, View, Workflow, Writes, action
from mz_agents.client import CaseResult
from mz_agents.testing import DEFAULT_URL, Simulation

@pytest.fixture(autouse=True)
def materialize() -> None:
    try:
        psycopg.connect(DEFAULT_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip("Materialize not reachable")


@pytest.fixture
def sim():
    with Simulation(app.wf, app.fraud_review, actions=[app.refund, app.reship, app.send_email],
                    tools=[app.track]) as sim:
        sim.table(app.policy).insert({"auto_limit_cents": 20000, "fraud_review_over_cents": 100000})
        sim.table(app.orders).insert({"order_id": "o-1", "total_cents": 40000, "tracking_no": None})
        sim.table(app.payments).insert({"order_id": "o-1", "refunded_cents": 0, "open_chargeback": False})
        sim.model.on(app.Intent, app.Intent(kind="damaged", claims=["broken"]))
        sim.model.on(str, "Thanks for writing in.")
        sim.action(app.refund).succeeds()
        sim.action(app.send_email).succeeds()
        yield sim


def ticket(case_id: str, order_id: str = "o-1", customer_id: str = "cust-1") -> dict:
    return {"case_id": case_id, "order_id": order_id, "customer_id": customer_id, "channel": "email",
            "body": "it arrived broken"}


def test_chargeback_withdraws_a_pending_approval(sim: Simulation) -> None:
    sim.model.on(app.Remedy, app.Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
    sim.cases(app.wf).insert(ticket("case-1"))
    sim.settle()
    assert len(sim.approvals("refunds")) == 1

    sim.table(app.payments).update("o-1", open_chargeback=True)
    sim.settle()
    assert sim.approvals("refunds") == []
    assert sim.action(app.refund).applied() == []
    assert len(sim.model.calls(app.Remedy)) == 1  # the decision's prompt was unchanged: a ledger hit
    assert sim.result(app.wf, "case-1").status == "done"


def test_two_tickets_one_order_share_one_refund(sim: Simulation) -> None:
    sim.model.on(app.Remedy, app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    sim.cases(app.wf).insert(ticket("case-1"))
    sim.cases(app.wf).insert(ticket("case-2"))
    sim.settle()
    sim.advance(timedelta(seconds=30))  # past every settle window
    assert len(sim.action(app.refund).applied()) == 1  # key=(order_id,): one effect, two emitters
    assert len(sim.action(app.send_email).applied()) == 2  # key=(case_id, purpose): one per case
    assert [e["status"] for e in sim.effects(app.refund)] == ["confirmed"]


def test_fraud_review_is_shared_by_customer(sim: Simulation) -> None:
    sim.table(app.policy).update(None, fraud_review_over_cents=1000)
    sim.table(app.signals).insert({"customer_id": "cust-7", "chargebacks_90d": 0, "account_age_days": 900})
    sim.table(app.orders).insert({"order_id": "o-2", "total_cents": 9000, "tracking_no": None})
    sim.table(app.payments).insert({"order_id": "o-2", "refunded_cents": 0, "open_chargeback": False})
    sim.model.on(app.Remedy, app.Remedy(kind="refund", amount_cents=4000, rationale="damaged"))
    sim.model.on(app.RiskVote, app.RiskVote(risk="low", reason="long-standing customer"))

    sim.cases(app.wf).insert(ticket("case-1", "o-1", "cust-7"))
    sim.cases(app.wf).insert(ticket("case-2", "o-2", "cust-7"))
    sim.settle()
    sim.advance(timedelta(seconds=30))

    assert len(sim.model.calls(app.RiskVote)) == 3  # three salted votes, once, not six
    assert sim.result(app.fraud_review, "cust-7").status == "done"
    assert len(sim.action(app.refund).applied()) == 2


def test_advance_compresses_time() -> None:
    wf = Workflow("napper")

    @wf.step
    async def nap(ctx: Ctx, inp: dict) -> str:
        await ctx.sleep(timedelta(hours=1), name="nap")
        ctx.finish()
        return "rested"

    with Simulation(wf, time_scale=1 / 3600) as sim:  # one hour takes one second
        sim.start(wf, "n-1")
        sim.settle()
        assert sim.result(wf, "n-1") is None
        sim.advance(timedelta(hours=1))
        assert sim.result(wf, "n-1") == CaseResult("done", "rested")


class Debit(BaseModel):
    id: str
    amount: Decimal


LEDGER = View("s.ledger", "id", ("balance",))


@action("ledger.debit", key=("id",), writes=[Writes(view=LEDGER, key_arg="id", field="balance", value=lambda cur, a: cur - a.amount)])
def debit(args: Debit, idempotency_key: str) -> None: ...


def test_numerics_keep_every_digit_through_materialize() -> None:
    """Review issue 5: a numeric with more digits than a double reaches user code,
    the predicted write and the step output exactly, through the real runtime."""
    wf = Workflow("payer")
    wf.view(LEDGER.relation, key=LEDGER.key, columns=LEDGER.columns)
    seen: list = []

    @wf.step
    def pay(ctx: Ctx, inp: dict) -> dict:
        balance = ctx.read(LEDGER, "acct", fields=("balance",)).balance
        seen.append(balance)
        ctx.act(debit, {"id": "acct", "amount": Decimal("0.10")})
        ctx.finish()
        return {"balance": balance}

    with Simulation(wf, actions=[debit]) as sim:
        sim.action(debit).succeeds()
        sim.table(LEDGER).insert({"id": "acct", "balance": Decimal("12345678901234567.01")})
        sim.start(wf, "p-1")
        sim.settle()
        # Read first from the world, then possibly from the prediction (overlay).
        exact = {Decimal("12345678901234567.01"), Decimal("12345678901234566.91")}
        assert seen and set(seen) <= exact and all(isinstance(b, Decimal) for b in seen)
        case = sim.result(wf, "p-1")
        assert case.status == "done" and case.output["balance"] in exact
        predicted = sim.conn.execute("SELECT val::text FROM intents WHERE kind = 'write'").fetchall()
        assert predicted and {Decimal(v) for (v,) in predicted} == {Decimal("12345678901234566.91")}
