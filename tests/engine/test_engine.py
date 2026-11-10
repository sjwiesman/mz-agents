"""The generated engine (src/mz_agents/runtime/sql) deployed from manifests: keys, steps, timers,
approvals and deploys. Keys are built with mz_agents.protocol.keys, so these tests also check that the
SQL and the protocol agree on every key.
"""

from __future__ import annotations

import pytest

from mz_agents.client import Client
from mz_agents.protocol.keys import (
    after_key,
    child_result_key,
    input_key,
    outcome_key,
    output_key,
    race_key,
    result_key,
    row_key,
)
from mz_agents.runtime.deploy import deploy
from mz_agents.runtime.schema import EngineSchema
from tests.engine.conftest import hexid
from tests.engine.harness import (
    ABSENT,
    ORDERS,
    POLICY,
    TICKETS,
    WF,
    Engine,
    admissible,
    chargeback_key,
    manifest,
    outbox,
    payment,
    refund,
    set_payment,
    ticket,
)


def triage_done(e: Engine, case: str, run: str, body: str = "broken", output: object = None, version: int = 1) -> None:
    e.record_run(run, case, step="triage", version=version, status="done",
                 reads={row_key(TICKETS, case, "body"): body}, output=output)


def body(e: Engine, case: str, text: str) -> None:
    e.execute("UPDATE support.open_tickets SET body = %s WHERE case_id = %s", [text, case])


def test_world_keys_match_protocol_keys(engine: Engine, ns: str) -> None:
    case, order = f"{ns}/c|1", f"{ns}-o"
    ticket(engine, case, order)
    engine.execute("INSERT INTO support.orders VALUES (%s, 30000, NULL, '1 Main St')", [order])
    assert engine.current(row_key(TICKETS, case, "body")) == "broken"
    assert engine.current(row_key(ORDERS, order, "total_cents")) == 30000
    assert engine.current(row_key(ORDERS, order, "tracking_no")) is None  # SQL NULL is present JSON null.
    assert engine.current(row_key(POLICY, None, "auto_limit_cents")) == 20000
    # Only declared columns are in the world.
    assert engine.current(row_key(ORDERS, order, "shipping_address")) is ABSENT


@pytest.mark.parametrize("value", [{"sku": "A1"}, None])
def test_started_case_input_key(engine: Engine, ns: str, value: object) -> None:
    case = f"{ns}-p"
    with Client(engine.url, engine.schema) as client:
        client.start("price_check", case, value)
    assert engine.current(input_key("price_check", case)) == (ABSENT if value is None else value)
    assert engine.due(case) == {(case, "check"): "new case"}


def test_root_step_then_downstream(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    assert engine.due(case) == {(case, "triage"): "new case"}

    triage_done(engine, case, f"{ns}-t1", output={"intent": "damaged"})
    assert engine.current(output_key(WF, case, "triage")) == {"intent": "damaged"}
    assert engine.due(case) == {(case, "resolve"): "after triage"}


def test_step_returning_none_unblocks_downstream(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output=None)
    assert engine.current(output_key(WF, case, "triage")) is None  # present, JSON null
    assert engine.due(case) == {(case, "resolve"): "after triage"}


def test_step_graph_two_levels(engine: Engine, ns: str) -> None:
    """check -> {notify -> archive, audit}: a step is due only once its upstream step is done, and a
    re-decision two levels up blocks it."""
    case = f"{ns}-p"
    engine.execute("INSERT INTO started VALUES ('price_check', %s, '{}', now())", [case])

    def done(run: str, step: str, reads: dict, version: int = 1, status: str = "done") -> None:
        engine.record_run(f"{ns}-{run}", case, workflow="price_check", step=step, version=version, status=status,
                          reads=reads, output={})

    done("c1", "check", {input_key("price_check", case): {}})
    assert engine.due(case) == {(case, "notify"): "after check", (case, "audit"): "after check"}
    done("n1", "notify", {output_key("price_check", case, "check"): {}})
    assert engine.due(case) == {(case, "audit"): "after check", (case, "archive"): "after notify"}
    done("c2", "check", {input_key("price_check", case): {}}, version=2, status="pending")
    assert engine.due(case) == {}


def test_pending_upstream_keeps_last_output_and_blocks_downstream(engine: Engine, ns: str) -> None:
    case, order = f"{ns}-c", f"{ns}-o"
    ticket(engine, case, order)
    payment(engine, order)
    triage_done(engine, case, f"{ns}-t1", output={"intent": "damaged"})
    eff = refund(order, hexid(ns, "e"))
    engine.record_run(f"{ns}-r1", case, step="resolve", status="done",
                      reads={output_key(WF, case, "triage"): {"intent": "damaged"}}, effects=[eff], output={"kind": "refund"})
    assert admissible(engine, eff["effect_id"])

    # The ticket changes: triage is re-decided. resolve's effect is held, and
    # resolve is not due, until triage is done again.
    body(engine, case, "arrived broken, want refund")
    assert engine.due(case) == {(case, "triage"): f"read {row_key(TICKETS, case, 'body')}"}
    assert not admissible(engine, eff["effect_id"])

    # triage re-runs and suspends on a model call: its last done output stands.
    engine.record_run(f"{ns}-t2", case, step="triage", version=2, status="pending",
                      reads={row_key(TICKETS, case, "body"): "arrived broken, want refund", result_key("f" * 32): ABSENT})
    assert engine.current(output_key(WF, case, "triage")) == {"intent": "damaged"}
    assert engine.due(case) == {}
    assert not admissible(engine, eff["effect_id"])

    # triage finishes with the same output: resolve's decision stands, its effect is
    # released, and reply (downstream of the done resolve) is due.
    triage_done(engine, case, f"{ns}-t3", body="arrived broken, want refund", output={"intent": "damaged"}, version=3)
    assert engine.due(case) == {(case, "reply"): "after resolve"}
    assert admissible(engine, eff["effect_id"])

    # triage changes its mind: resolve must re-decide.
    triage_done(engine, case, f"{ns}-t4", body="arrived broken, want refund", output={"intent": "other"}, version=4)
    assert engine.due(case) == {(case, "resolve"): f"read {output_key(WF, case, 'triage')}"}
    assert not admissible(engine, eff["effect_id"])


def test_finish_ends_every_step(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={})
    engine.record_run(f"{ns}-r1", case, step="resolve", status="done", reads={output_key(WF, case, "triage"): {}}, output={})
    engine.record_run(f"{ns}-p1", case, step="reply", status="done", reads={output_key(WF, case, "resolve"): {}},
                      finished=True, sealed=True, output={"sent": True})
    body(engine, case, "never mind")
    assert engine.due(case) == {}
    assert engine.query("SELECT status, output FROM case_results WHERE case_id = %s", [case]) == [("done", {"sent": True})]


def test_finished_needs_a_seal(engine: Engine, ns: str) -> None:
    """A finishing run makes its case sealable. The case finishes only once the seal is written, and stays,
    with its result, after its source row goes away."""
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    engine.record_run(f"{ns}-t1", case, status="done", finished=True, output={"v": 1},
                      reads={row_key(TICKETS, case, "body"): "broken"})
    assert engine.query("SELECT * FROM finished WHERE case_id = %s", [case]) == []
    assert engine.query("SELECT case_id, run_id, output FROM sealing WHERE case_id = %s", [case]) == [
        (case, f"{ns}-t1", '{"v":1}')]
    assert engine.due(case) == {}  # Nothing else runs while the seal is pending.
    assert engine.current(child_result_key(WF, case)) is ABSENT

    engine.execute("INSERT INTO seals (workflow, case_id, scope, run_id, output, state, owner, at) "
                   "VALUES (%s, %s, '', %s, '{\"v\": 1}', 'reserved', 'o', now())", [WF, case, f"{ns}-t1"])
    assert engine.query("SELECT * FROM sealing WHERE case_id = %s", [case]) == []
    assert engine.query("SELECT * FROM finished WHERE case_id = %s", [case]) == []
    engine.execute("INSERT INTO seals (workflow, case_id, scope, run_id, output, state, owner, at) "
                   "VALUES (%s, %s, '', %s, '{\"v\": 1}', 'sealed', 'o', now())", [WF, case, f"{ns}-t1"])
    assert engine.query("SELECT case_id FROM finished WHERE case_id = %s", [case]) == [(case,)]
    assert engine.current(child_result_key(WF, case)) == {"status": "done", "output": {"v": 1}, "error": None,
                                                          "input": None}

    engine.execute("DELETE FROM support.open_tickets WHERE case_id = %s", [case])
    assert engine.query("SELECT case_id FROM cases WHERE case_id = %s", [case]) == [(case,)]
    assert engine.query("SELECT status, output FROM case_results WHERE case_id = %s", [case]) == [("done", {"v": 1})]


def test_a_finish_over_a_stale_read_is_not_sealable(engine: Engine, ns: str) -> None:
    """A finishing run recorded after the world moved past its read is due again, not sealable."""
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    body(engine, case, "changed while the step ran")
    engine.record_run(f"{ns}-t1", case, status="done", finished=True, output={},
                      reads={row_key(TICKETS, case, "body"): "broken"})
    assert engine.query("SELECT * FROM sealing WHERE case_id = %s", [case]) == []
    assert engine.due(case) == {(case, "triage"): f"read {row_key(TICKETS, case, 'body')}"}


def test_a_released_seal_does_not_finish(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={})
    engine.record_run(f"{ns}-r1", case, step="resolve", status="done", reads={output_key(WF, case, "triage"): {}},
                      finished=True, output={})
    for state in ("reserved", "released"):
        engine.execute("INSERT INTO seals (workflow, case_id, scope, run_id, state, owner, at) "
                       "VALUES (%s, %s, '', %s, %s, 'o', now())", [WF, case, f"{ns}-r1", state])
    assert engine.query("SELECT * FROM finished WHERE case_id = %s", [case]) == []
    assert engine.query("SELECT run_id FROM sealing WHERE case_id = %s", [case]) == [(f"{ns}-r1",)]
    # An upstream step being re-decided holds the seal.
    body(engine, case, "never mind")
    assert engine.query("SELECT * FROM sealing WHERE case_id = %s", [case]) == []
    assert engine.due(case) == {(case, "triage"): f"read {row_key(TICKETS, case, 'body')}"}


def test_late_commit_is_due_at_once(engine: Engine, ns: str) -> None:
    """A run recorded after the world moved past its read_at is due again without waiting for a change."""
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    body(engine, case, "changed while the step ran")
    triage_done(engine, case, f"{ns}-t1", body="broken", output={})
    assert engine.due(case) == {(case, "triage"): f"read {row_key(TICKETS, case, 'body')}"}


def test_child_result_comes_from_the_finishing_run(engine: Engine, ns: str) -> None:
    case, child = f"{ns}-c", f"{ns}-cust"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={})
    engine.record_run(f"{ns}-r1", case, step="resolve", status="pending",
                      reads={output_key(WF, case, "triage"): {}, child_result_key("fraud_review", child): ABSENT},
                      children=[{"workflow": "fraud_review", "case_id": child, "input": {"customer_id": child}}])
    assert engine.due(child) == {(child, "assess"): "new case"}
    assert engine.current(input_key("fraud_review", child)) == {"customer_id": child}

    engine.record_run(f"{ns}-a1", child, workflow="fraud_review", step="assess", status="done", finished=True,
                      sealed=True, input={"customer_id": child},
                      reads={input_key("fraud_review", child): {"customer_id": child}}, output={"risk": "low"})
    assert engine.current(child_result_key("fraud_review", child)) == {
        "status": "done", "output": {"risk": "low"}, "error": None, "input": {"customer_id": child}}
    assert engine.due(case) == {(case, "resolve"): f"read {child_result_key('fraud_review', child)}"}


def test_timer_key_includes_step(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={})
    key = after_key(WF, case, "triage", "follow_up")
    engine.record_run(f"{ns}-t2", case, step="triage", version=2, status="pending",
                      reads={row_key(TICKETS, case, "body"): "broken"}, timed={key: (engine.now() + 1200, None)})
    assert engine.wait_for(lambda: engine.due(case)) == {(case, "triage"): f"read {key}"}


def test_late_answer_cannot_reverse_a_timeout(engine: Engine, ns: str) -> None:
    case, fp = f"{ns}-c", hexid(ns)
    ticket(engine, case, f"{ns}-o")
    race = race_key(WF, case, "triage", "refund")
    deadline = engine.now() + 1500
    engine.record_run(f"{ns}-t1", case, reads={result_key(fp): ABSENT}, timed={race: (deadline, result_key(fp))})
    assert engine.wait_for(lambda: engine.due(case)) == {(case, "triage"): f"read {race}"}
    assert engine.current(race) == {"timed_out": True}

    # The re-run sees the timeout and decides without the answer.
    engine.record_run(f"{ns}-t2", case, version=2, status="done", output={},
                      timed={race: (deadline, result_key(fp), {"timed_out": True})})
    with Client(engine.url, engine.schema) as client:
        client.respond(fp, "approved", approver="ann")
    assert engine.current(result_key(fp))["result"]["outcome"] == "approved"
    assert engine.current(race) == {"timed_out": True}
    assert engine.due(case) == {(case, "resolve"): "after triage"}


def ask(e: Engine, case: str, run: str, fp: str, amount: int, version: int = 1, reads: dict | None = None) -> None:
    e.record_run(run, case, step="triage", version=version, reads={**(reads or {}), result_key(fp): ABSENT},
                 approvals=[{"fingerprint": fp, "name": "refund", "queue": "refunds", "show": {"amount_cents": amount},
                             "material": {"amount_cents": amount}}])


def queue(e: Engine, case: str) -> list[str]:
    return [r[0] for r in e.query("SELECT fingerprint FROM approvals WHERE case_id = %s", [case])]


def test_rolled_back_approval_leaves_queue_at_once(engine: Engine, ns: str) -> None:
    case, order, fp = f"{ns}-c", f"{ns}-o", hexid(ns)
    ticket(engine, case, order)
    payment(engine, order)
    ask(engine, case, f"{ns}-t1", fp, 30000, reads={chargeback_key(order): False})
    assert engine.query("SELECT step, queue FROM approvals WHERE case_id = %s", [case]) == [("triage", "refunds")]
    set_payment(engine, order, "open_chargeback", True)
    assert queue(engine, case) == []


def test_answer_to_a_replaced_request_has_no_effect(engine: Engine, ns: str) -> None:
    case, old, new = f"{ns}-c", hexid(ns, "old"), hexid(ns, "new")
    ticket(engine, case, f"{ns}-o")
    ask(engine, case, f"{ns}-t1", old, 30000)
    ask(engine, case, f"{ns}-t2", new, 25000, version=2)  # The material changed: a new request.
    with Client(engine.url, engine.schema) as client:
        client.respond(old, "approved", approver="ann")
        assert (queue(engine, case), engine.due(case)) == ([new], {})
        client.respond(new, "approved", approver="ann")
    assert (queue(engine, case), engine.due(case)) == ([], {(case, "triage"): f"read {result_key(new)}"})


def test_released_reservation_frees_the_key(engine: Engine, ns: str) -> None:
    case, order = f"{ns}-c", f"{ns}-o"
    ticket(engine, case, order)
    eff = refund(order, hexid(ns, "e"))
    engine.record_run(f"{ns}-t1", case, reads={outcome_key(eff["effect_id"]): ABSENT}, effects=[eff])
    assert admissible(engine, eff["effect_id"])

    outbox(engine, eff, "admitted")
    assert not admissible(engine, eff["effect_id"])
    assert admissible(engine, eff["effect_id"], view="admissible")  # The recheck passes despite its own reservation.

    outbox(engine, eff, "released")
    assert admissible(engine, eff["effect_id"])
    assert engine.current(outcome_key(eff["effect_id"])) is ABSENT

    for state in ("admitted", "attempting"):
        outbox(engine, eff, state)
    outbox(engine, eff, "confirmed", result={"refund_id": "re-1"})
    assert engine.current(outcome_key(eff["effect_id"])) == {"state": "confirmed", "result": {"refund_id": "re-1"},
                                                             "error": None}
    assert engine.due(case) == {(case, "triage"): f"read {outcome_key(eff['effect_id'])}"}


def test_same_millisecond_states_order_by_lifecycle(engine: Engine, ns: str) -> None:
    eff = refund(f"{ns}-o", hexid(ns, "e"))
    with engine.conn.transaction():
        for state in ("admitted", "attempting", "confirmed"):
            outbox(engine, eff, state, at="'2026-11-05 12:00:00+00'")
    assert engine.current(outcome_key(eff["effect_id"]))["state"] == "confirmed"


def test_redeploy_with_a_changed_manifest_keeps_state(engine: Engine, ns: str) -> None:
    """Leaves the shared engine on manifest(extra=True), a superset of manifest()."""
    case, order = f"{ns}-c", f"{ns}-o"
    ticket(engine, case, order)
    engine.execute("INSERT INTO support.orders VALUES (%s, 100, NULL, '1 Main St')", [order])
    triage_done(engine, case, f"{ns}-t1", output={"v": 1})

    deploy(engine.conn, EngineSchema.from_manifests([manifest(extra=True)]), engine.schema)
    assert engine.current(output_key(WF, case, "triage")) == {"v": 1}
    assert engine.due(case) == {(case, "resolve"): "after triage"}
    assert engine.current(row_key(ORDERS, order, "shipping_address")) == "1 Main St"
    engine.execute("INSERT INTO started VALUES ('audit_log', %s, '{}', now())", [case])
    assert engine.query("SELECT step, reason FROM due WHERE workflow = 'audit_log' AND case_id = %s", [case]) == [
        ("write", "new case")]


def test_no_predicted_write_views(engine: Engine) -> None:
    views = {r[0] for r in engine.query(
        "SELECT v.name FROM mz_views v JOIN mz_schemas s ON s.id = v.schema_id "
        "JOIN mz_databases d ON d.id = s.database_id WHERE s.name = %s AND d.name = current_database()",
        [engine.schema])}
    assert "rollback" in views
    assert not views & {"overlay", "unobserved", "own_admitted", "tentative", "visible", "depends"}
