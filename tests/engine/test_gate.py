"""The effect gate on the shipped engine: settle windows, conflicts, predicted writes, ancestry, and
admission through the runtime's Effects.handle."""

from __future__ import annotations

import json

from mz_agents.client import Client
from mz_agents.protocol.keys import outcome_key
from tests.engine.conftest import hexid
from tests.engine.harness import (
    ABSENT,
    WF,
    Engine,
    admissible,
    admit,
    chargeback_key,
    eligible_row,
    payment,
    refund,
    refunded_key,
    set_payment,
    ticket,
)


def decide(e: Engine, case: str, order: str, *effects: dict, run: str | None = None, version: int = 1,
           writes: tuple[dict, ...] | list[dict] = (), **kw) -> None:
    """A pending triage run of `case` that read the order's payment state and declared `effects`."""
    e.record_run(run or f"{case}-r{version}", case, version=version, effects=list(effects),
                 writes=list(writes), reads={chargeback_key(order): False, refunded_key(order): 0, **kw.pop("reads", {})},
                 **kw)


def refund_case(e: Engine, ns: str, name: str = "c") -> tuple[str, str, dict]:
    """A ticket and an order, and a settled refund effect for it."""
    case, order = f"{ns}-{name}", f"{ns}-{name}-o"
    ticket(e, case, order)
    payment(e, order)
    return case, order, refund(order, hexid(case))


def outbox_states(e: Engine, eid: str) -> list[str]:
    return [r[0] for r in e.query("SELECT state FROM outbox WHERE effect_id = %s ORDER BY at, state", [eid])]


def test_premise_change_inside_the_settle_window_drops_the_effect(engine: Engine, ns: str) -> None:
    a_case, a_order, a = refund_case(engine, ns, "a")
    b_case, b_order, b = refund_case(engine, ns, "b")
    a["ready_at"] = b["ready_at"] = engine.now() + 2000
    decide(engine, a_case, a_order, a)
    decide(engine, b_case, b_order, b)
    assert admissible(engine, a["effect_id"], b["effect_id"]) == set()

    set_payment(engine, a_order, "open_chargeback", True)
    engine.wait_for(lambda: admissible(engine, b["effect_id"]))
    assert admissible(engine, a["effect_id"], b["effect_id"]) == {b["effect_id"]}
    assert engine.due(a_case) == {(a_case, "triage"): f"read {chargeback_key(a_order)}"}


def test_conflicting_versions_wait_for_a_resolution(engine: Engine, ns: str) -> None:
    c1, order, same = refund_case(engine, ns, "c1")
    c2, c3 = f"{ns}-c2", f"{ns}-c3"
    ticket(engine, c2, order)
    ticket(engine, c3, order)
    decide(engine, c1, order, same)
    decide(engine, c2, order, same)  # Two emitters of one version share it.
    assert admissible(engine, same["effect_id"])

    other = refund(order, hexid(ns, "other"), amount=9000)
    decide(engine, c3, order, other)
    assert admissible(engine, same["effect_id"], other["effect_id"]) == set()

    with Client(engine.url, engine.schema) as client:
        client.resolve_conflict("payments.refund", other["key"], other["effect_id"], resolver="ops")
    assert admissible(engine, same["effect_id"], other["effect_id"]) == {other["effect_id"]}

    # c3 re-decides without the chosen version: the key admits nothing until an operator chooses again.
    decide(engine, c3, order, version=2)
    assert admissible(engine, same["effect_id"], other["effect_id"]) == set()


def test_predicted_write_covers_cdc_lag_then_the_world_wins(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    bystander = f"{ns}-b"
    ticket(engine, bystander, order)
    decide(engine, case, order, eff, reads={outcome_key(eff["effect_id"]): ABSENT},
           writes=[{"effect_id": eff["effect_id"], "key": refunded_key(order), "val": 4000}])
    decide(engine, bystander, order)

    assert len(admit(engine, eligible_row(engine, eff["effect_id"]))) == 1
    # The prediction stands in for the world. The emitter re-runs only for the outcome,
    # not for its own write, and the bystander re-decides on the new balance.
    assert engine.current(refunded_key(order)) == 4000
    assert engine.due(case) == {(case, "triage"): f"read {outcome_key(eff['effect_id'])}"}
    assert engine.due(bystander) == {(bystander, "triage"): f"read {refunded_key(order)}"}

    set_payment(engine, order, "refunded_cents", 4000)  # CDC catches up.
    assert engine.current(refunded_key(order)) == 4000
    set_payment(engine, order, "refunded_cents", 9000)  # From here on only the world counts.
    assert engine.current(refunded_key(order)) == 9000


def test_child_sees_the_parent_tentative_write(engine: Engine, ns: str) -> None:
    parent, order, eff = refund_case(engine, ns, "p")
    eff["ready_at"] = engine.now() + 600_000
    child, stranger = f"{ns}-child", f"{ns}-s"
    ticket(engine, stranger, order)
    child_eff = refund(f"{ns}-other", hexid(ns, "child"))
    spawn = [{"workflow": "fraud_review", "case_id": child, "input": {"order_id": order}}]
    decide(engine, parent, order, eff, writes=[{"effect_id": eff["effect_id"], "key": refunded_key(order), "val": 4000}],
           children=spawn)
    engine.record_run(f"{ns}-rc", child, workflow="fraud_review", step="assess", status="done",
                      reads={refunded_key(order): 4000}, effects=[child_eff])
    decide(engine, stranger, order)
    # The child holds on the parent's tentative balance and the stranger on the committed one. The
    # child's effect waits until the parent's effect is admitted.
    assert engine.due(parent, child, stranger) == {}
    assert not admissible(engine, child_eff["effect_id"])

    # The parent re-decides: the child waits for it rather than running.
    set_payment(engine, order, "open_chargeback", True)
    assert engine.due(parent, child) == {(parent, "triage"): f"read {chargeback_key(order)}"}

    # The parent keeps the child but drops its effect: the child re-decides on the committed balance.
    decide(engine, parent, order, version=2, reads={chargeback_key(order): True}, children=spawn)
    assert engine.due(parent, child) == {(child, "assess"): f"read {refunded_key(order)}"}


def test_invalidated_after_eligible_is_released_without_acting(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    decide(engine, case, order, eff)
    stale = eligible_row(engine, eff["effect_id"])
    set_payment(engine, order, "open_chargeback", True)
    assert admit(engine, stale) == []
    assert outbox_states(engine, eff["effect_id"]) == ["admitted", "released"]


def test_budget_admits_one_of_two_concurrent_effects(engine: Engine, ns: str) -> None:
    effs = []
    for name in ("a", "b"):
        case, order, _ = refund_case(engine, ns, name)
        effs.append({"effect_id": hexid(case, "sms"), "action": "sms.send", "key": json.dumps([case]),
                     "args": {"case_id": case}, "ready_at": 0})
        decide(engine, case, order, effs[-1])
    rows = [eligible_row(engine, e["effect_id"]) for e in effs]
    assert len(admit(engine, *rows)) == 1
    finals = sorted(outbox_states(engine, e["effect_id"])[-1] for e in effs)
    assert finals == ["confirmed", "released"]


def test_pauses_match_by_workflow_and_action(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    decide(engine, case, order, eff)
    eid = eff["effect_id"]
    try:
        with Client(engine.url, engine.schema) as client:
            client.pause(workflow="price_check")
            client.pause(workflow=WF, action="email.send")
            assert admissible(engine, eid)
            client.pause(workflow=WF, action="payments.refund")
            client.pause()
            assert not admissible(engine, eid)
            client.resume()  # Lifts only the global pause.
            assert not admissible(engine, eid)
            client.resume(workflow=WF, action="payments.refund")
            assert admissible(engine, eid)
            client.pause(action="payments.refund")  # Every workflow.
            assert not admissible(engine, eid)
    finally:
        engine.execute("DELETE FROM pauses")
