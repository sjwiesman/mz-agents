"""The interleavings of `comparisons/REACTIVITY.md` that act inside a settle
window, run for mz-workflows on a Simulation slow enough to do so."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from datetime import timedelta

import pytest

from comparisons.mz_workflows import s1_refund as s1, s2_chargeback as s2, s3_delivery_wait as s3
from mz_workflows import Action
from mz_workflows.testing import Simulation
from tests.examples.test_comparisons import mails, refunds, remedy, reversals
from tests.examples.test_reactivity import chargeback, now, reship_case, start

pytestmark = pytest.mark.usefixtures("mz")

SETTLE = timedelta(minutes=1)
LIMIT = 20_000


@pytest.fixture(scope="module")
def slow() -> Iterator[Simulation]:
    """Slow enough to act inside a settle window: the refund's 30 seconds last
    ten, and the mail's 10 last three."""
    with Simulation(
        s2.wf,
        s3.wf,
        actions=[s1.refund, s1.reverse_refund, s1.send_mail, s3.reship],
        observables=[s1.choose_remedy],
        views=[s1.orders, s1.payment_state, s1.policy, s3.shipments],
        time_scale=3,
    ) as s:
        s.table(s1.policy).insert({"policy_id": "default", "auto_limit_cents": LIMIT})
        s.observable(s1.choose_remedy).returns(remedy)
        s.action(s3.reship).runs(lambda r, key: f"TRK-{r.order_id}")
        yield s


def status(sim: Simulation, action: Action, **args: object) -> list[str]:
    """The statuses of the effects of `action` whose args include `args`."""
    return [e["status"] for e in sim.effects(action) if args.items() <= e["args"].items()]


def wait_for(what: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 30
    while not what():
        assert time.monotonic() < deadline, "the state never arrived"
        time.sleep(0.02)


def test_i3_after_the_decision_inside_the_settle_window(slow: Simulation) -> None:
    """The refund is declared and not yet sent. The change withdraws it, and
    the provider is never called."""
    start(slow, "i3", 40)
    wait_for(lambda: status(slow, s1.refund, order_id="o-i3") == ["emitted"])
    chargeback(slow, "o-i3", True)
    slow.advance(SETTLE)
    assert now(slow, "i3") == "chargeback"
    assert status(slow, s1.refund, order_id="o-i3") == ["dropped"]
    assert refunds(slow, "o-i3") == [] and reversals(slow, "o-i3") == []
    assert mails(slow, "t-i3") == ["outcome:chargeback"]


def test_i6_reverts_inside_the_settle_window_of_the_reversal(slow: Simulation) -> None:
    """A chargeback opened after the refund and cleared before the reversal is
    sent: the refund stands and nothing is reversed."""
    start(slow, "i6", 40)
    slow.advance(SETTLE)
    assert refunds(slow, "o-i6") == [4000]
    chargeback(slow, "o-i6", True)
    wait_for(lambda: now(slow, "i6") == "chargeback")
    chargeback(slow, "o-i6", False)
    slow.advance(SETTLE)
    assert now(slow, "i6") == "refunded"
    assert refunds(slow, "o-i6") == [4000] and reversals(slow, "o-i6") == []
    assert mails(slow, "t-i6") == ["outcome:refunded"]


def test_w5_delivered_then_corrected_before_the_mail_is_sent(slow: Simulation) -> None:
    """`delivered` is corrected to `in_transit` inside the survey's settle
    window. The body returned `ctx.end` on `delivered`, so the outcome turns
    on whether the engine sealed the case before the correction. Sealed: the
    case has ended and the survey is sent. Not yet sealed: the run is
    invalid, the body re-runs and waits, and the survey is withdrawn. Both
    were observed."""
    slow.start(s3.wf, "t-w5", reship_case("w5"))
    slow.table(s3.shipments).insert({"tracking_no": "TRK-o-w5", "status": "in_transit"})
    wait_for(lambda: len(slow.action(s3.reship).applied()) > 0)
    slow.settle()
    slow.table(s3.shipments).update("TRK-o-w5", status="delivered")
    wait_for(lambda: status(slow, s1.send_mail, ref="t-w5") == ["emitted"])
    slow.table(s3.shipments).update("TRK-o-w5", status="in_transit")
    slow.advance(SETTLE)
    assert mails(slow, "t-w5") in (["survey"], [])
