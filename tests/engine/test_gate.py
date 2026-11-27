"""The effect gate on the shipped engine: settle windows, conflicts, budgets, pauses, and admission
through the runtime's Effects.handle."""

from __future__ import annotations

import json
from typing import Any

from mz_agents.client import Client
from mz_agents.protocol.keys import undoable_key
from tests.engine.conftest import hexid
from tests.engine.harness import (
    ABSENT,
    WF,
    Engine,
    admissible,
    admit,
    chargeback_key,
    eligible_row,
    outbox,
    payment,
    recover,
    refund,
    refunded_key,
    set_payment,
    ticket,
)


def decide(e: Engine, case: str, order: str, *effects: dict, run: str | None = None, version: int = 1, **kw) -> None:
    """A pending triage run of `case` that read the order's payment state and declared `effects`."""
    e.record_run(
        run or f"{case}-r{version}",
        case,
        version=version,
        effects=list(effects),
        reads={chargeback_key(order): False, refunded_key(order): 0, **kw.pop("reads", {})},
        **kw,
    )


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
    assert engine.due(a_case) == {a_case: f"read {chargeback_key(a_order)}"}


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


def test_invalidated_after_eligible_is_released_without_acting(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    decide(engine, case, order, eff)
    stale = eligible_row(engine, eff["effect_id"])
    set_payment(engine, order, "open_chargeback", True)
    assert admit(engine, stale) == []
    assert outbox_states(engine, eff["effect_id"]) == ["admitted", "released"]


def test_budget_admits_one_of_two_concurrent_effects(engine: Engine, ns: str) -> None:
    effs: list[dict[str, Any]] = []
    for name in ("a", "b"):
        case, order, _ = refund_case(engine, ns, name)
        effs.append(
            {
                "effect_id": hexid(case, "sms"),
                "action": "sms.send",
                "key": json.dumps([case]),
                "args": {"case_id": case},
                "ready_at": 0,
            }
        )
        decide(engine, case, order, effs[-1])
    # Only the first in line is eligible. A stale subscription may still offer both: the per-partition lock and
    # the recheck admit one.
    first = min(e["effect_id"] for e in effs)  # Equal settle times: the smaller effect ID is first in line.
    ids = [e["effect_id"] for e in effs]
    assert engine.query("SELECT effect_id FROM eligible WHERE effect_id IN (%s, %s)", ids) == [(first,)]
    rows = [(e["effect_id"], e["action"], e["key"], json.dumps(e["args"]), "order_exception", None, None) for e in effs]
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
            assert engine.query("SELECT why FROM blocked_admissions WHERE effect_id = %s", [eid]) == [("paused",)]
            assert engine.query("SELECT why FROM held WHERE key = %s", [eff["key"]]) == [("paused",)]
    finally:
        engine.execute("DELETE FROM pauses")


def test_stale_version_releases_when_another_effect_holds_the_key(engine: Engine, ns: str) -> None:
    """A task holding a stale row for a version whose key another effect already
    holds reserves, finds the holder on recheck, and releases without acting."""
    case, order, first = refund_case(engine, ns)
    decide(engine, case, order, first)
    assert len(admit(engine, eligible_row(engine, first["effect_id"]))) == 1
    second = refund(order, hexid(case, "second"), amount=3000)
    decide(engine, case, order, second, version=2)
    stale = (second["effect_id"], second["action"], second["key"], json.dumps(second["args"]), WF, None)
    assert admit(engine, stale) == []
    assert outbox_states(engine, second["effect_id"]) == ["admitted", "released"]


def test_two_runtimes_reserving_one_effect_act_once(engine: Engine, ns: str) -> None:
    """Two runtimes reserve the same effect at once. At most one goes on to act."""
    for name in ("a", "b", "c", "d"):
        case, order, eff = refund_case(engine, ns, name)
        decide(engine, case, order, eff)
        row = eligible_row(engine, eff["effect_id"])
        assert len(admit(engine, row, row, owners=("one", "two"))) <= 1


def test_recovery_adopts_stuck_effects_in_parallel_each_once(engine: Engine, ns: str) -> None:
    """Effects a stopped runtime left reserved are recovered concurrently, on fewer connections than
    effects, and each is acted on once."""
    effects = []
    for i in range(8):
        case, order, eff = refund_case(engine, ns, f"s{i}")
        decide(engine, case, order, eff)
        engine.wait_for(lambda eff=eff: admissible(engine, eff["effect_id"]))
        outbox(engine, eff, "admitted")
        effects.append(eff)
    ours = {eff["effect_id"] for eff in effects}
    acted = [a["effect_id"] for a in recover(engine, concurrency=8) if a["effect_id"] in ours]
    assert sorted(acted) == sorted(ours)
    for eff in effects:
        assert outbox_states(engine, eff["effect_id"])[-1] == "confirmed"


def test_a_saga_waits_in_undo_for_an_effect_the_gate_then_sends(engine: Engine, ns: str) -> None:
    """A saga waits in `ctx.undo()` on an effect it declared that has no outbox row yet. The `undoable:`
    key reports the reservation as `unsent`, as it reports no row, so the reservation's recheck finds
    the run still valid: the effect is sent and confirmed, and nothing is released."""
    case, order, eff = refund_case(engine, ns)
    key = undoable_key(WF, case)
    unsent = {"open": [{"effect_id": eff["effect_id"], "state": "unsent", "scopes": []}], "undoable": []}
    decide(engine, case, order, eff, reads={key: unsent})
    engine.wait_for(lambda: engine.current(key) == unsent)
    engine.wait_for(lambda: admissible(engine, eff["effect_id"]))
    assert len(admit(engine, eligible_row(engine, eff["effect_id"]))) == 1
    assert outbox_states(engine, eff["effect_id"]) == ["admitted", "attempting", "confirmed"]
    # Confirmed, so it leaves `open`. The test manifest's refund declares no undo, so it is not listed as
    # undoable either: tests/sim/test_undo.py runs the undo that follows against a served undo action.
    engine.wait_for(lambda: engine.current(key) is ABSENT)


def test_undoable_reports_an_attempting_effect_in_flight(engine: Engine, ns: str) -> None:
    case, order, eff = refund_case(engine, ns)
    key = undoable_key(WF, case)
    decide(engine, case, order, eff)
    outbox(engine, eff, "admitted")
    engine.wait_for(lambda: engine.current(key) is not ABSENT)
    assert engine.current(key)["open"][0]["state"] == "unsent"  # A reservation changes nothing.
    outbox(engine, eff, "attempting")
    engine.wait_for(lambda: engine.current(key)["open"][0]["state"] == "in_flight")
    outbox(engine, eff, "unknown")
    engine.wait_for(lambda: engine.current(key)["open"][0]["state"] == "unknown")
