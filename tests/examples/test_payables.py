"""The OpenAI Agents SDK runs inside a body in memory: turns are recorded observations, approvals are ctx.approval."""

import asyncio
from typing import Any

import pytest

pytest.importorskip("agents")

from examples.workflows.payables import app
from mz_workflows.testing_local import run_step


def ask(request: dict[str, Any]) -> list[dict[str, Any]]:
    """Answers a model turn with the stand-in, as the endpoint's observable body would."""
    return asyncio.run(app.LLM(request))


def world(received: int, amount_cents: int = 100000) -> dict:
    return {
        app.invoices: {"INV-1": app.Invoice(vendor_id="V-1", po_id="PO-1", qty=40, amount_cents=amount_cents)},
        app.purchase_orders: {"PO-1": app.PurchaseOrder(qty=40, unit_price_cents=amount_cents // 40)},
        app.receipts: {"PO-1": app.Receipt(received_qty=received)},
        app.vendors: {"V-1": app.Vendor(name="Acme", bank_changed_days_ago=None, bank_verified=False)},
        app.policy: {"default": app.Policy(approval_over_cents=2000000)},
    }


def run(rows: dict, answers: dict[Any, Any]) -> Any:
    return run_step(app.wf, rows[app.invoices]["INV-1"], rows=rows, answers=answers, case_id="INV-1")


def test_turns_are_recorded_by_request() -> None:
    requests: list[dict] = []

    def recording(request: dict[str, Any]) -> list[dict[str, Any]]:
        requests.append(request)
        return ask(request)

    first = run(world(received=25), {app.LLM: recording, app.registry_status: "active"})
    assert first.output["decision"] == "hold"
    assert sorted(e.action for e in first.effects) == ["ap.hold", "email.vendor"]
    asked = list(requests)
    requests.clear()
    again = run(world(received=25), {app.LLM: recording, app.registry_status: "active"})
    assert requests == asked  # Nothing in a request differs between runs, so recorded answers are reused.
    assert again.output == first.output

    requests.clear()
    paid = run(world(received=40), {app.LLM: recording, app.registry_status: "active"})
    assert paid.status == "done"
    assert paid.output["decision"] == "pay" and [e.action for e in paid.effects] == ["ap.schedule_payment"]
    assert requests[0] == asked[0] and requests[1] != asked[1]  # The receipt changed the second turn.


def test_a_payment_over_the_limit_is_an_approval() -> None:
    rows = world(received=40, amount_cents=4000000)
    answers: dict[Any, Any] = {app.LLM: ask, app.registry_status: "active"}
    waiting = run(rows, answers)
    assert waiting.status == "pending" and waiting.effects == []
    (name,) = [r.name for r in waiting.requests]
    assert name.startswith("schedule_payment:")

    approved = run(rows, {**answers, name: "approved"})
    assert approved.output["decision"] == "pay" and [e.action for e in approved.effects] == ["ap.schedule_payment"]

    rejected = run(rows, {**answers, name: "rejected"})
    assert rejected.output["decision"] == "escalate" and rejected.effects == []
