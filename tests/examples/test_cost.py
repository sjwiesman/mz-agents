"""What a scenario costs the engine as it grows: rows written per unit of work."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from comparisons.common.services import ModelTurn
from comparisons.mz_agents import s1_refund as s1, s5_agent_loop as s5
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

MESSAGES = 50
WINDOW = 10  # Messages averaged at each end, so one extra run in either window cannot decide the test.


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(s5.chat, actions=[s1.send_mail], tools=[s5.track_shipment], views=[s1.orders]) as s:
        s.model.on(ModelTurn, ModelTurn(answer="You are welcome."))
        yield s


def intent_rows(sim: Simulation, case_id: str) -> int:
    ((n,),) = sim._query("SELECT count(*) FROM intents i JOIN runs r USING (run_id) "
                         "WHERE r.workflow = %s AND r.case_id = %s", [s5.chat.name, case_id])
    return n


def test_s5_rows_flat(sim: Simulation) -> None:
    """Each message of a conversation writes as many intent rows as any other: a
    turn reads one seal for the turns before it, not one per turn. The mean over
    the last messages stays within 10% of the mean over the first, after the
    first message, which also starts the case."""
    sim.start(s5.chat, "flat", s5.Conversation(customer_id="k-flat"))
    sim.settle()
    rows = [intent_rows(sim, "flat")]
    for i in range(MESSAGES):
        sim.send(s5.chat, "flat", "message", {"text": f"Thanks, {i}"})
        sim.settle()
        rows.append(intent_rows(sim, "flat"))
    per_message = [b - a for a, b in zip(rows, rows[1:])]
    first = sum(per_message[1:WINDOW + 1]) / WINDOW
    last = sum(per_message[-WINDOW:]) / WINDOW
    assert abs(last - first) <= 0.1 * first, per_message
    assert len(sim.model.calls(ModelTurn)) == MESSAGES  # Every turn answered once.
