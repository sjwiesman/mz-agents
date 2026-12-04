"""S11 of `comparisons/README.md` (dunning) run for mz-workflows. `ctx.sleep_until`
waits for real wall-clock time, so due dates in the past put an invoice partway
through its schedule."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest

from comparisons.mz_workflows import s1_refund as s1, s11_dunning as s11
from mz_workflows.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

SETTLE = timedelta(minutes=1)


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        s11.wf,
        actions=[s11.suspend, s11.reinstate, s1.send_mail],
        views=[s11.unpaid, s11.policy],
    ) as s:
        s.table(s11.policy).insert({"policy_id": "default", "reminder_days": [1, 3, 7], "suspend_after_days": 14})
        yield s


def invoice(sim: Simulation, invoice_id: str, due_days_ago: float) -> None:
    due = datetime.now(UTC) - timedelta(days=due_days_ago)
    sim.cases(s11.wf).insert({"invoice_id": invoice_id, "customer_id": "k", "amount_cents": 12000, "due_at": due})


def reminders(sim: Simulation, invoice_id: str) -> list[str]:
    return sorted(m.purpose for m in sim.action(s1.send_mail).applied() if m.ref == invoice_id)


def account(sim: Simulation, invoice_id: str) -> tuple[int, int]:
    """How many suspensions and reinstatements were applied for the invoice."""
    return (
        len([h for h in sim.action(s11.suspend).applied() if h.invoice_id == invoice_id]),
        len([h for h in sim.action(s11.reinstate).applied() if h.invoice_id == invoice_id]),
    )


def test_paid_between_reminders(sim: Simulation) -> None:
    invoice(sim, "d1", 4)  # Days 1 and 3 have passed, day 7 has not.
    sim.advance(SETTLE)
    assert reminders(sim, "d1") == ["reminder-1", "reminder-2"]
    sim.cases(s11.wf).delete("d1")  # The payment: the invoice leaves the unpaid view.
    sim.advance(SETTLE)
    assert reminders(sim, "d1") == ["reminder-1", "reminder-2"] and account(sim, "d1") == (0, 0)


def test_suspended_then_paid_is_reinstated(sim: Simulation) -> None:
    invoice(sim, "d2", 15)
    sim.advance(SETTLE)
    assert len(reminders(sim, "d2")) == 3 and account(sim, "d2") == (1, 0)
    sim.cases(s11.wf).delete("d2")
    sim.advance(SETTLE)
    assert len(reminders(sim, "d2")) == 3 and account(sim, "d2") == (1, 1)


def test_an_edited_schedule_moves_the_waiting_invoices(sim: Simulation) -> None:
    """Finance moves the second reminder from day 3 to day 2: an invoice two and a
    half days overdue, waiting for day 3, gets it now."""
    invoice(sim, "d3", 2.5)
    sim.advance(SETTLE)
    assert reminders(sim, "d3") == ["reminder-1"]
    sim.table(s11.policy).update("default", reminder_days=[1, 2, 7])
    sim.advance(SETTLE)
    assert reminders(sim, "d3") == ["reminder-1", "reminder-2"]
    sim.table(s11.policy).update("default", reminder_days=[1, 3, 7])


def test_a_suspension_deadline_moved_out_lifts_the_suspension(sim: Simulation) -> None:
    """Finance moves the suspension from day 14 to day 30 after an invoice 15 days overdue was suspended: the
    next run waits for day 30, a run that waits only for time is the case's decision, and the engine lifts
    the suspension."""
    invoice(sim, "d4", 15)
    sim.advance(SETTLE)
    assert account(sim, "d4") == (1, 0)
    sim.table(s11.policy).update("default", suspend_after_days=30)
    sim.advance(SETTLE)
    assert account(sim, "d4") == (1, 1) and len(reminders(sim, "d4")) == 3
    sim.table(s11.policy).update("default", suspend_after_days=14)
    sim.cases(s11.wf).delete("d4")
    sim.advance(SETTLE)
