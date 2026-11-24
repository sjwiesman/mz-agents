"""The LangChain bridge in memory, with no engine: a run of the agent replays recorded model turns, and the
effects it declares follow the data it read."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

pytest.importorskip("langchain")

from examples.langchain_invoices import app
from mz_agents.testing import run_step

INVOICE = app.Invoice(vendor_id="V-1", po_id="PO-2", qty=10, amount_cents=12500, clerk=None)


def rows(received: int) -> dict:
    return {
        app.invoices: {"INV-2": INVOICE},
        app.purchase_orders: {"PO-2": app.PurchaseOrder(qty=10, unit_price_cents=1250)},
        app.receipts: {"PO-2": app.Receipt(received_qty=received)},
    }


def recording(tool: Any, record: dict) -> Any:
    """An answer that runs the tool's body once per distinct args, as the engine records it."""

    def answer(*args: Any) -> Any:
        key = repr(args)
        if key not in record:
            record[key] = asyncio.run(tool._fn(*args))
        return record[key]

    return answer


def test_replay_asks_only_from_the_changed_turn() -> None:
    app.PROMPTS.clear()
    record: dict = {}
    answers = {app.LLM: recording(app.LLM, record), app.VENDOR: recording(app.VENDOR, {}), "interrupt:0": "approved"}

    first = run_step(app.wf, INVOICE, rows=rows(6), answers=answers, case_id="INV-2")
    assert first.status == "done" and first.output["decision"] == "hold"
    assert [e.action for e in first.effects] == ["payments.hold", "vendor.email"]
    assert len(app.PROMPTS) == 4

    again = run_step(app.wf, INVOICE, rows=rows(6), answers=answers, case_id="INV-2")
    assert again.output == first.output and len(app.PROMPTS) == 4  # Every turn replayed from the record.

    arrived = run_step(app.wf, INVOICE, rows=rows(10), answers=answers, case_id="INV-2")
    assert arrived.output["decision"] == "approve" and arrived.effects == []
    assert len(app.PROMPTS) == 5  # Only the turn after the changed receipts was asked.


def test_email_waits_for_a_person() -> None:
    answers = {app.LLM: recording(app.LLM, {}), app.VENDOR: recording(app.VENDOR, {})}
    run = run_step(app.wf, INVOICE, rows=rows(6), answers=answers, case_id="INV-2")
    assert run.status == "pending"
    assert [r.name for r in run.requests] == ["interrupt:0"]
    assert [e.action for e in run.effects] == ["payments.hold"]  # Held while the email waits.
