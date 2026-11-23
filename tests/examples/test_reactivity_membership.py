"""The interleavings of `comparisons/REACTIVITY.md` for S9 (a fan-out whose
membership changes) and S10 (an entitlement that tracks a policy), run for
mz-agents."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest

from comparisons.mz_agents import s1_refund as s1, s9_recall_hold as s9, s10_gold_perk as s10
from mz_agents.testing import Simulation
from tests.examples.test_comparisons import deciding

pytestmark = pytest.mark.usefixtures("mz")

SETTLE = timedelta(minutes=1)


@pytest.fixture(scope="module")
def sim2() -> Iterator[Simulation]:
    with Simulation(
        s9.wf,
        s10.wf,
        actions=[s9.hold, s9.release, s10.grant, s10.revoke, s1.send_mail],
        views=[s9.recalled_orders, s10.customers],
    ) as s:
        yield s


def held(sim: Simulation, order_id: str) -> tuple[int, int]:
    """How many holds and releases were applied for the order."""
    return (
        len([h for h in sim.action(s9.hold).applied() if h.order_id == order_id]),
        len([h for h in sim.action(s9.release).applied() if h.order_id == order_id]),
    )


def recall(sim: Simulation, order_id: str, since: str = "2026-11-01") -> None:
    sim.cases(s9.wf).insert({"order_id": order_id, "customer_id": "k", "since": since})


def test_f_members_join_and_leave(sim2: Simulation) -> None:
    for o in ("f1", "f2", "f3"):
        recall(sim2, o)
    sim2.advance(SETTLE)
    assert [held(sim2, o) for o in ("f1", "f2", "f3")] == [(1, 0)] * 3
    sim2.cases(s9.wf).delete("f2")  # Leaves after its hold confirmed.
    recall(sim2, "f4")  # Joins late.
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert [held(sim2, o) for o in ("f1", "f2", "f3", "f4")] == [(1, 0), (1, 1), (1, 0), (1, 0)]


def test_f_leaves_before_the_hold_is_sent(sim2: Simulation) -> None:
    recall(sim2, "f5")
    sim2.cases(s9.wf).delete("f5")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert held(sim2, "f5") == (0, 0)


def test_f_leaves_and_rejoins(sim2: Simulation) -> None:
    """Recalled, lifted and recalled again: the order ends held."""
    recall(sim2, "f6")
    sim2.advance(SETTLE)
    sim2.cases(s9.wf).delete("f6")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert held(sim2, "f6") == (1, 1)
    recall(sim2, "f6", since="2026-11-09")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert held(sim2, "f6") == (2, 1)


def test_f_leaves_and_rejoins_back_to_back(sim2: Simulation) -> None:
    """The same recall row deleted and re-inserted with no time between."""
    recall(sim2, "f7")
    sim2.advance(SETTLE)
    sim2.cases(s9.wf).delete("f7")
    recall(sim2, "f7")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert held(sim2, "f7") == (1, 0)


def perk(sim: Simulation, customer_id: str) -> tuple[int, int]:
    return (
        len([p for p in sim.action(s10.grant).applied() if p.customer_id == customer_id]),
        len([p for p in sim.action(s10.revoke).applied() if p.customer_id == customer_id]),
    )


def tier(sim: Simulation, customer_id: str, value: str) -> None:
    sim.table(s10.customers).update(customer_id, tier=value)


def member(sim: Simulation, customer_id: str, value: str) -> None:
    sim.table(s10.customers).insert({"customer_id": customer_id, "tier": value})
    sim.start(s10.wf, customer_id, customer_id)


def test_e_grant_revoke_and_regrant(sim2: Simulation) -> None:
    member(sim2, "e1", "gold")
    sim2.advance(SETTLE)
    assert perk(sim2, "e1") == (1, 0)
    tier(sim2, "e1", "standard")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert perk(sim2, "e1") == (1, 1) and deciding(sim2, "s10_gold_perk", "e1") == "standard"
    tier(sim2, "e1", "gold")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert (perk(sim2, "e1"), deciding(sim2, "s10_gold_perk", "e1")) == ((2, 1), "gold")


def test_e_flap_back_to_back(sim2: Simulation) -> None:
    """gold, standard, gold with no time between: the perk is never revoked."""
    member(sim2, "e2", "gold")
    sim2.advance(SETTLE)
    tier(sim2, "e2", "standard")
    tier(sim2, "e2", "gold")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert perk(sim2, "e2") == (1, 0) and deciding(sim2, "s10_gold_perk", "e2") == "gold"


def test_e_downgrade_during_the_grant_call(sim2: Simulation) -> None:
    def downgrade(p: s10.Perk, key: str) -> None:
        if p.customer_id == "e3":
            tier(sim2, "e3", "standard")

    sim2.action(s10.grant).runs(downgrade)
    try:
        member(sim2, "e3", "gold")
        sim2.advance(SETTLE)
        sim2.advance(SETTLE)
    finally:
        sim2.action(s10.grant).succeeds()
    assert perk(sim2, "e3") == (1, 1) and deciding(sim2, "s10_gold_perk", "e3") == "standard"


def test_e_three_gold_periods(sim2: Simulation) -> None:
    member(sim2, "e4", "gold")
    for value in ("standard", "gold", "standard", "gold"):
        sim2.advance(SETTLE)
        sim2.advance(SETTLE)
        tier(sim2, "e4", value)
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert perk(sim2, "e4") == (3, 2) and deciding(sim2, "s10_gold_perk", "e4") == "gold"


def test_f_leaves_during_the_hold_call(sim2: Simulation) -> None:
    def lift(h: s9.Hold, key: str) -> None:
        if h.order_id == "f9":
            sim2.cases(s9.wf).delete("f9")

    sim2.action(s9.hold).runs(lift)
    try:
        recall(sim2, "f9")
        for _ in range(6):  # The release waits for the hold to confirm, then for its own settle window.
            sim2.advance(SETTLE)
            if held(sim2, "f9") == (1, 1):
                break
    finally:
        sim2.action(s9.hold).succeeds()
    assert held(sim2, "f9") == (1, 1)


def test_f_recalled_again_with_the_same_row(sim2: Simulation) -> None:
    """Lifted, released, and recalled again with a row equal to the first. The
    hold is the effect that was released, which never runs again under its ID:
    the order is recalled and not held."""
    recall(sim2, "f8")
    sim2.advance(SETTLE)
    sim2.cases(s9.wf).delete("f8")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert held(sim2, "f8") == (1, 1)
    recall(sim2, "f8")
    sim2.advance(SETTLE)
    sim2.advance(SETTLE)
    assert held(sim2, "f8") == (1, 1)
    assert deciding(sim2, "s9_recall_hold", "f8") is None
