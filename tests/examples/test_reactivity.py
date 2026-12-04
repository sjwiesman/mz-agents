"""The interleavings of `comparisons/REACTIVITY.md`, run for mz-workflows: S2 and S3.

Each test places one change to another team's row at one point of a case's
life and asserts what reached the payment provider, the mailer and the
reviewers' queue. The names carry the interleaving's label in that document.
`test_reactivity_windows.py` holds the tests that act inside a settle window,
and `test_reactivity_membership.py` those of S9 and S10. Each file runs one
Simulation.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest

from comparisons.common.services import Ticket
from comparisons.mz_workflows import s1_refund as s1, s2_chargeback as s2, s3_delivery_wait as s3
from mz_workflows.testing import Simulation
from tests.examples.test_comparisons import asked, deciding, mails, order, refunds, remedy, reversals

pytestmark = pytest.mark.usefixtures("mz")

SETTLE = timedelta(minutes=1)
WAIT = timedelta(seconds=90)
LIMIT = 20_000


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(
        s2.wf,
        s3.wf,
        actions=[s1.refund, s1.reverse_refund, s1.send_mail, s3.reship],
        observables=[s1.choose_remedy],
        views=[s1.orders, s1.payment_state, s1.policy, s3.shipments],
    ) as s:
        s.table(s1.policy).insert({"policy_id": "default", "auto_limit_cents": LIMIT})
        s.observable(s1.choose_remedy).returns(remedy)
        s.action(s3.reship).runs(lambda r, key: f"TRK-{r.order_id}")
        yield s


def chargeback(sim: Simulation, order_id: str, is_open: bool) -> None:
    sim.table(s1.payment_state).update(order_id, open_chargeback=is_open)


def start(sim: Simulation, n: str, dollars: int) -> None:
    order(sim, f"o-{n}", "k")
    body = f"Broken, please refund ${dollars}"
    sim.start(s2.wf, f"t-{n}", Ticket(ticket_id=f"t-{n}", order_id=f"o-{n}", customer_id="k", body=body))


def now(sim: Simulation, n: str) -> object:
    return deciding(sim, "s2_chargeback", f"t-{n}")


def test_i1_before_the_decision(sim: Simulation) -> None:
    order(sim, "o-i1", "k")
    chargeback(sim, "o-i1", True)
    asked_model = len(sim.observable(s1.choose_remedy).calls())
    sim.start(s2.wf, "t-i1", Ticket(ticket_id="t-i1", order_id="o-i1", customer_id="k", body="please refund $300"))
    sim.advance(SETTLE)
    assert now(sim, "i1") == "chargeback" and refunds(sim, "o-i1") == [] and asked(sim, "t-i1") == []
    assert len(sim.observable(s1.choose_remedy).calls()) == asked_model  # The model is never asked.
    assert mails(sim, "t-i1") == ["outcome:chargeback"]


def test_i2_approval_given_while_the_chargeback_is_open(sim: Simulation) -> None:
    """A reviewer who approves a request that left the queue: the answer is
    kept, and the refund is made only once the chargeback clears."""
    start(sim, "i2", 300)
    sim.settle()
    (request,) = asked(sim, "t-i2")
    chargeback(sim, "o-i2", True)
    sim.advance(SETTLE)
    assert asked(sim, "t-i2") == [] and refunds(sim, "o-i2") == []
    chargeback(sim, "o-i2", False)
    sim.settle()
    sim.respond(request, "approved")
    sim.advance(SETTLE)
    assert refunds(sim, "o-i2") == [30000]


def test_i4_during_the_provider_call(sim: Simulation) -> None:
    """The chargeback lands while the refund request is in flight: the refund
    is applied, then reversed once."""

    def refund_during_chargeback(r: s1.Refund, key: str) -> None:
        if r.order_id == "o-i4":
            chargeback(sim, "o-i4", True)

    sim.action(s1.refund).runs(refund_during_chargeback)
    try:
        start(sim, "i4", 40)
        sim.advance(SETTLE)
        sim.advance(SETTLE)
    finally:
        sim.action(s1.refund).succeeds()
    assert now(sim, "i4") == "chargeback"
    assert refunds(sim, "o-i4") == [4000] and reversals(sim, "o-i4") == [4000]


def test_i7_two_changes_back_to_back_during_the_approval(sim: Simulation) -> None:
    """Open then clear with no time between: the request the reviewer sees at
    the end is the original one, and one approval yields one refund."""
    start(sim, "i7", 300)
    sim.settle()
    (request,) = asked(sim, "t-i7")
    chargeback(sim, "o-i7", True)
    chargeback(sim, "o-i7", False)
    sim.advance(SETTLE)
    assert [a.fingerprint for a in asked(sim, "t-i7")] == [request.fingerprint]
    sim.respond(request, "approved")
    sim.advance(SETTLE)
    assert now(sim, "i7") == "refunded" and refunds(sim, "o-i7") == [30000] and reversals(sim, "o-i7") == []
    assert mails(sim, "t-i7") == ["outcome:refunded"]


def test_i7_open_clear_open_after_the_refund(sim: Simulation) -> None:
    """Three changes back to back after the refund: the last value wins, and the
    refund is reversed once."""
    start(sim, "i7b", 40)
    sim.advance(SETTLE)
    assert refunds(sim, "o-i7b") == [4000]
    for is_open in (True, False, True):
        chargeback(sim, "o-i7b", is_open)
    sim.advance(SETTLE)
    sim.advance(SETTLE)
    assert now(sim, "i7b") == "chargeback"
    assert refunds(sim, "o-i7b") == [4000] and reversals(sim, "o-i7b") == [4000]


def reship_case(n: str) -> s3.ReshipCase:
    return s3.ReshipCase(ticket_id=f"t-{n}", order_id=f"o-{n}", customer_id="k")


def test_w1_delivered_before_the_wait_starts(sim: Simulation) -> None:
    """The row is already `delivered` when the body first reads it."""
    sim.table(s3.shipments).insert({"tracking_no": "TRK-o-w1", "status": "delivered"})
    h = sim.start(s3.wf, "t-w1", reship_case("w1"))
    assert h.result(WAIT).output == "survey"
    sim.advance(SETTLE)
    assert mails(sim, "t-w1") == ["survey"]


def test_w6_two_changes_back_to_back(sim: Simulation) -> None:
    """in_transit, delivered and lost with no time between: the wait reads
    values, not events, so it sees `lost` and keeps waiting."""
    sim.start(s3.wf, "t-w6", reship_case("w6"))
    sim.settle()
    sim.table(s3.shipments).insert({"tracking_no": "TRK-o-w6", "status": "in_transit"})
    sim.settle()
    sim.table(s3.shipments).update("TRK-o-w6", status="delivered")
    sim.table(s3.shipments).update("TRK-o-w6", status="lost")
    sim.advance(SETTLE)
    assert mails(sim, "t-w6") == []
