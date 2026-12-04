"""A LangChain agent runs inside a body in memory: turns are recorded observations, approvals are ctx.approval."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

pytest.importorskip("langchain")

from examples.workflows.langchain_invoices import app
from mz_agents.testing_local import run_step

INVOICE = app.Invoice(vendor_id="V-1", po_id="PO-2", qty=10, amount_cents=12500, clerk=None)


def rows(received: int) -> dict:
    return {
        app.invoices: {"INV-2": INVOICE},
        app.purchase_orders: {"PO-2": app.PurchaseOrder(qty=10, unit_price_cents=1250)},
        app.receipts: {"PO-2": app.Receipt(received_qty=received)},
    }


def recording(observable: Any, record: dict) -> Any:
    """An answer that runs the observable's body once per distinct args, as the engine records it."""

    def answer(*args: Any) -> Any:
        key = repr(args)
        if key not in record:
            record[key] = asyncio.run(observable(*args))
        return record[key]

    return answer


def run(received: int, answers: dict) -> Any:
    return run_step(app.wf, INVOICE, rows=rows(received), answers=answers, case_id="INV-2")


def email_request(answers: dict) -> str:
    """The name of the approval the email asks, from a run that waits for it."""
    (request,) = run(6, answers).requests
    assert request.name.startswith("email_vendor:")
    return request.name


def resampled(answer: Any) -> Any:
    """The same model turns with other call IDs, as a model sampled again would give them."""

    def turn(*args: Any) -> Any:
        return json.loads(json.dumps(answer(*args)).replace('"call-', '"resampled-'))

    return turn


def test_replay_asks_only_from_the_changed_turn() -> None:
    app.PROMPTS.clear()
    answers: dict = {app.LLM: recording(app.LLM, {}), app.vendor_directory: recording(app.vendor_directory, {})}
    answers[email_request(answers)] = "approved"

    first = run(6, answers)
    assert first.status == "done" and first.output["decision"] == "hold"
    assert [e.action for e in first.effects] == ["payments.hold", "vendor.email"]
    assert len(app.PROMPTS) == 4

    again = run(6, answers)
    assert again.output == first.output and len(app.PROMPTS) == 4  # Every turn replayed from the record.

    arrived = run(10, answers)
    assert arrived.output["decision"] == "approve" and arrived.effects == []
    assert len(app.PROMPTS) == 5  # Only the turn after the changed receipts was asked.


def test_email_waits_for_a_person() -> None:
    answers = {app.LLM: recording(app.LLM, {}), app.vendor_directory: recording(app.vendor_directory, {})}
    waiting = run(6, answers)
    assert waiting.status == "pending"
    assert [r.name for r in waiting.requests] == [email_request(answers)]
    assert [e.action for e in waiting.effects] == ["payments.hold"]  # Held while the email waits.

    rejected = run(6, {**answers, email_request(answers): "rejected"})
    assert rejected.output["decision"] == "hold" and [e.action for e in rejected.effects] == ["payments.hold"]


def test_a_resampled_call_with_equal_args_reuses_the_answer() -> None:
    """An approval is named by what it asks, not by the framework's call ID."""
    answers: dict = {app.LLM: recording(app.LLM, {}), app.vendor_directory: recording(app.vendor_directory, {})}
    name = email_request(answers)
    again = {**answers, app.LLM: resampled(recording(app.LLM, {}))}
    assert email_request(again) == name
    done = run(6, {**again, name: "approved"})
    assert done.status == "done" and [e.action for e in done.effects] == ["payments.hold", "vendor.email"]


def test_run_agent_supplies_a_fresh_checkpointer() -> None:
    from langchain.agents import create_agent
    from langgraph.checkpoint.memory import InMemorySaver

    from mz_agents.integrations.langchain import _per_run

    built = create_agent(app.ClerkModel(), tools=[])
    first, second = _per_run(built), _per_run(built)
    assert built.checkpointer is None
    assert isinstance(first.checkpointer, InMemorySaver) and first.checkpointer is not second.checkpointer

    shared = InMemorySaver()
    reused = create_agent(app.ClerkModel(), tools=[], checkpointer=shared)
    assert _per_run(reused).checkpointer is not shared  # A graph built once still starts each run empty.


def test_run_agent_refuses_a_persistent_checkpointer() -> None:
    from langchain.agents import create_agent
    from langgraph.checkpoint.base import BaseCheckpointSaver

    from mz_agents.integrations.langchain import _per_run
    from mz_agents.sdk import UsageError

    class Persistent(BaseCheckpointSaver):
        """Stands in for a Postgres or SQLite saver: any checkpointer that is not in memory."""

    agent = create_agent(app.ClerkModel(), tools=[], checkpointer=Persistent())
    with pytest.raises(UsageError, match="Persistent checkpointer"):
        _per_run(agent)
