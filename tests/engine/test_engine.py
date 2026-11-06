"""The generated engine (src/mz_agents/runtime/sql) deployed from manifests.

Covers the changes in docs/sql-deltas.md: steps (D3), protocol keys (D4),
generated arms (D5), admission reservations (D1) and the approvals queue (D2).
Keys are built with mz_agents.protocol.keys, so these tests also check that the
SQL and the protocol agree on every key.
"""

from __future__ import annotations

import json

import pytest
from tests.engine.conftest import hexid
from psycopg.types.json import Jsonb

from mz_agents.protocol import Manifest
from mz_agents.protocol.keys import (
    after_key,
    child_result_key,
    input_key,
    outcome_key,
    output_key,
    result_key,
    row_key,
)
from mz_agents.runtime.deploy import deploy, maintain
from mz_agents.runtime.schema import EngineSchema
from tests.engine.harness import ABSENT, MZ_URL, Engine, fresh_deployed
from tests.protocol.fixtures import OUT as FIXTURES

WF = "order_exception"
TICKETS, ORDERS, PAYMENTS, POLICY = "support.open_tickets", "support.orders", "payments.payment_state", "support.refund_policy"

SETUP = """
CREATE SCHEMA support;
CREATE SCHEMA payments;
CREATE TABLE support.open_tickets (case_id text, order_id text, customer_id text, channel text, body text);
CREATE TABLE support.orders (order_id text, total_cents int, tracking_no text, shipping_address text);
CREATE TABLE payments.payment_state (order_id text, refunded_cents int, open_chargeback bool);
CREATE TABLE support.refund_policy (auto_limit_cents int);
"""


def manifest() -> Manifest:
    doc = json.loads((FIXTURES / "00-manifest.json").read_text())["response"]
    doc["workflows"][0]["uses"]["children"] = ["fraud_review"]
    doc["workflows"] += [
        # Child-only: cases come from parents.
        {"name": "fraud_review", "steps": [{"name": "assess"}]},
        # Started from code, with a branching step tree.
        {"name": "price_check", "steps": [
            {"name": "check"}, {"name": "notify", "after": "check"}, {"name": "audit", "after": "check"}]},
    ]
    return Manifest.model_validate(doc)


@pytest.fixture(scope="module")
def engine() -> Engine:
    import psycopg

    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip(f"Materialize not reachable at {MZ_URL}")
    with fresh_deployed([manifest()], SETUP) as e:
        e.execute("INSERT INTO support.refund_policy VALUES (20000)")
        yield e


def ticket(e: Engine, case: str, order: str, body: str = "broken") -> None:
    e.execute("INSERT INTO support.open_tickets VALUES (%s, %s, 'cust-9', 'email', %s)", [case, order, body])


def payment(e: Engine, order: str, refunded: int = 0, chargeback: bool = False) -> None:
    e.execute("INSERT INTO payments.payment_state VALUES (%s, %s, %s)", [order, refunded, chargeback])


def eligible(e: Engine, eid: str) -> bool:
    return bool(e.query("SELECT 1 FROM eligible WHERE effect_id = %s", [eid]))


def refund(order: str, ready_at: int, eid: str) -> dict:
    return {"effect_id": eid, "action": "payments.refund", "key": json.dumps([order]),
            "args": {"order_id": order, "amount_cents": 4000}, "ready_at": ready_at}


def outbox(e: Engine, eff: dict, state: str) -> None:
    e.execute("INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) VALUES (%s, %s, %s, %s, %s, %s, now())",
              [WF, eff["effect_id"], eff["action"], eff["key"], Jsonb(eff["args"]), state])


def triage_done(e: Engine, case: str, run: str, body: str = "broken", output: object = None, version: int = 1) -> None:
    e.record_run(run, case, step="triage", version=version, status="done",
                 reads={row_key(TICKETS, case, "body"): body}, output=output)


# --- Generated arms (D4, D5) -------------------------------------------------


def test_world_keys_match_protocol_keys(engine: Engine, ns: str) -> None:
    case, order = f"{ns}/c|1", f"{ns}-o"
    ticket(engine, case, order)
    engine.execute("INSERT INTO support.orders VALUES (%s, 30000, 'TRK', '1 Main St')", [order])
    assert engine.current(row_key(TICKETS, case, "body")) == "broken"
    assert engine.current(row_key(ORDERS, order, "total_cents")) == 30000
    assert engine.current(row_key(POLICY, None, "auto_limit_cents")) == 20000
    # Only declared columns are in the world.
    assert engine.current(row_key(ORDERS, order, "shipping_address")) is ABSENT


def test_sql_null_is_present_json_null(engine: Engine, ns: str) -> None:
    engine.execute("INSERT INTO support.orders VALUES (%s, 100, NULL, NULL)", [f"{ns}-o"])
    assert engine.current(row_key(ORDERS, f"{ns}-o", "tracking_no")) is None


def test_started_case_input_key(engine: Engine, ns: str) -> None:
    case = f"{ns}-p"
    engine.execute("INSERT INTO started VALUES ('price_check', %s, %s, now())", [case, Jsonb({"sku": "A1"})])
    assert engine.current(input_key("price_check", case)) == {"sku": "A1"}
    assert engine.due_steps(case) == {(case, "check"): "new case"}


# --- Steps (D3) ----------------------------------------------------------------


def test_root_step_then_downstream(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    assert engine.due_steps(case) == {(case, "triage"): "new case"}

    triage_done(engine, case, f"{ns}-t1", output={"intent": "damaged"})
    assert engine.current(output_key(WF, case, "triage")) == {"intent": "damaged"}
    assert engine.due_steps(case) == {(case, "resolve"): "after triage"}


def test_step_returning_none_unblocks_downstream(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output=None)
    assert engine.current(output_key(WF, case, "triage")) is None  # present, JSON null
    assert engine.due_steps(case) == {(case, "resolve"): "after triage"}


def test_branching_steps(engine: Engine, ns: str) -> None:
    case = f"{ns}-p"
    engine.execute("INSERT INTO started VALUES ('price_check', %s, '{}', now())", [case])
    engine.record_run(f"{ns}-r", case, workflow="price_check", step="check", status="done",
                      reads={input_key("price_check", case): {}}, output={"price": 3})
    assert engine.due_steps(case) == {(case, "notify"): "after check", (case, "audit"): "after check"}


def test_pending_upstream_keeps_last_output_and_blocks_downstream(engine: Engine, ns: str) -> None:
    case, order = f"{ns}-c", f"{ns}-o"
    ticket(engine, case, order)
    payment(engine, order)
    triage_done(engine, case, f"{ns}-t1", output={"intent": "damaged"})
    eff = refund(order, engine.now() - 1000, hexid(ns, "e"))
    engine.record_run(f"{ns}-r1", case, step="resolve", status="done",
                      reads={output_key(WF, case, "triage"): {"intent": "damaged"}}, effects=[eff], output={"kind": "refund"})
    assert eligible(engine, eff["effect_id"])

    # The ticket changes: triage is re-decided. resolve's effect is held, and
    # resolve is not due, until triage is done again.
    engine.execute("UPDATE support.open_tickets SET body = 'arrived broken, want refund' WHERE case_id = %s", [case])
    assert engine.due_steps(case) == {(case, "triage"): f"read {row_key(TICKETS, case, 'body')}"}
    assert not eligible(engine, eff["effect_id"])
    assert engine.query("SELECT why FROM held WHERE key = %s", [eff["key"]]) == [("waiting on an upstream step",)]

    # triage re-runs and suspends on a model call: still held, and its last done
    # output is unchanged, so resolve is not invalidated.
    engine.record_run(f"{ns}-t2", case, step="triage", version=2, status="pending",
                      reads={row_key(TICKETS, case, "body"): "arrived broken, want refund", result_key("f" * 32): ABSENT})
    assert engine.current(output_key(WF, case, "triage")) == {"intent": "damaged"}
    assert not engine.rolled_back(f"{ns}-r1")
    assert not eligible(engine, eff["effect_id"])

    # triage finishes with the same output: resolve's decision stands and the effect is released.
    # reply (downstream of the done resolve) was held while triage was re-decided; now it is due.
    triage_done(engine, case, f"{ns}-t3", body="arrived broken, want refund", output={"intent": "damaged"}, version=3)
    assert engine.due_steps(case) == {(case, "reply"): "after resolve"}
    assert eligible(engine, eff["effect_id"])

    # triage changes its mind: resolve must re-decide.
    triage_done(engine, case, f"{ns}-t4", body="arrived broken, want refund", output={"intent": "other"}, version=4)
    assert engine.due_steps(case) == {(case, "resolve"): f"read {output_key(WF, case, 'triage')}"}
    assert not eligible(engine, eff["effect_id"])  # resolve itself is now rolled back


def test_finish_ends_every_step(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={})
    engine.record_run(f"{ns}-r1", case, step="resolve", status="done", reads={output_key(WF, case, "triage"): {}}, output={})
    engine.record_run(f"{ns}-p1", case, step="reply", status="done", reads={output_key(WF, case, "resolve"): {}},
                      finished=True, output={"sent": True})
    engine.execute("UPDATE support.open_tickets SET body = 'never mind' WHERE case_id = %s", [case])
    assert engine.due_steps(case) == {}
    assert not engine.rolled_back(f"{ns}-t1")
    assert engine.query("SELECT status, output FROM case_results WHERE case_id = %s", [case]) == [("done", {"sent": True})]


def test_child_result_comes_from_the_finishing_run(engine: Engine, ns: str) -> None:
    case, child = f"{ns}-c", f"{ns}-cust"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={})
    engine.record_run(f"{ns}-r1", case, step="resolve", status="pending",
                      reads={output_key(WF, case, "triage"): {}, child_result_key("fraud_review", child): ABSENT},
                      children=[{"workflow": "fraud_review", "case_id": child, "input": {"customer_id": child}}])
    assert engine.due_steps(child) == {(child, "assess"): "new case"}
    assert engine.current(input_key("fraud_review", child)) == {"customer_id": child}

    engine.record_run(f"{ns}-a1", child, workflow="fraud_review", step="assess", status="done", finished=True,
                      reads={input_key("fraud_review", child): {"customer_id": child}}, output={"risk": "low"})
    assert engine.current(child_result_key("fraud_review", child)) == {"risk": "low"}
    assert engine.due_steps(case) == {(case, "resolve"): f"read {child_result_key('fraud_review', child)}"}


def test_timer_key_includes_step(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={})
    key = after_key(WF, case, "triage", "follow_up")
    engine.record_run(f"{ns}-t2", case, step="triage", version=2, status="pending",
                      reads={row_key(TICKETS, case, "body"): "broken"}, timed={key: (engine.now() + 1200, None)})
    engine.wait_for(lambda: engine.due_steps(case))
    assert engine.due_steps(case) == {(case, "triage"): f"read {key}"}


# --- Approvals (D2) --------------------------------------------------------------


def test_rolled_back_approval_leaves_queue_at_once(engine: Engine, ns: str) -> None:
    case, order, fp = f"{ns}-c", f"{ns}-o", hexid(ns)
    ticket(engine, case, order)
    payment(engine, order)
    triage_done(engine, case, f"{ns}-t1", output={})
    engine.record_run(
        f"{ns}-r1", case, step="resolve",
        reads={output_key(WF, case, "triage"): {}, row_key(PAYMENTS, order, "open_chargeback"): False,
               result_key(fp): ABSENT},
        approvals=[{"fingerprint": fp, "name": "refund", "queue": "refunds", "show": {"amount_cents": 30000},
                    "material": {"amount_cents": 30000}}],
    )
    assert engine.query("SELECT step, queue FROM approvals WHERE case_id = %s", [case]) == [("resolve", "refunds")]
    engine.execute("UPDATE payments.payment_state SET open_chargeback = true WHERE order_id = %s", [order])
    assert engine.query("SELECT 1 FROM approvals WHERE case_id = %s", [case]) == []


def test_answer_binds_to_material_fingerprint(engine: Engine, ns: str) -> None:
    fp = hexid(ns)
    engine.execute("INSERT INTO approval_responses (fingerprint, outcome, approver, at) VALUES (%s, 'approved', 'ann', now())", [fp])
    assert engine.current(result_key(fp))["result"]["outcome"] == "approved"


# --- Admission (D1) ----------------------------------------------------------------


def test_released_reservation_frees_the_key(engine: Engine, ns: str) -> None:
    case, order = f"{ns}-c", f"{ns}-o"
    ticket(engine, case, order)
    payment(engine, order)
    triage_done(engine, case, f"{ns}-t1", output={})
    eff = refund(order, engine.now() - 1000, hexid(ns, "e"))
    engine.record_run(f"{ns}-r1", case, step="resolve", status="pending",
                      reads={output_key(WF, case, "triage"): {}, outcome_key(eff["effect_id"]): ABSENT}, effects=[eff])
    assert eligible(engine, eff["effect_id"])

    outbox(engine, eff, "admitted")  # Reserve.
    assert not eligible(engine, eff["effect_id"])
    assert engine.query("SELECT 1 FROM admissible WHERE effect_id = %s", [eff["effect_id"]]) == [(1,)]  # Recheck passes.

    outbox(engine, eff, "released")  # Suppose it had failed: release.
    assert eligible(engine, eff["effect_id"])
    assert engine.query("SELECT 1 FROM effect_status WHERE effect_id = %s", [eff["effect_id"]]) == []
    assert engine.current(outcome_key(eff["effect_id"])) is ABSENT

    outbox(engine, eff, "admitted")
    outbox(engine, eff, "attempting")
    outbox(engine, eff, "confirmed")
    assert engine.current(outcome_key(eff["effect_id"])) == "confirmed"
    assert engine.due_steps(case) == {(case, "resolve"): f"read {outcome_key(eff['effect_id'])}"}


def test_same_millisecond_states_order_by_lifecycle(engine: Engine, ns: str) -> None:
    eff = refund(f"{ns}-o", 0, hexid(ns, "e"))
    with engine.conn.transaction():
        for state in ("admitted", "attempting", "confirmed"):
            engine.execute("INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) "
                           "VALUES (%s, %s, %s, %s, %s, %s, '2026-11-05 12:00:00+00')",
                           [WF, eff["effect_id"], eff["action"], eff["key"], Jsonb(eff["args"]), state])
    assert engine.query("SELECT state FROM effect_state WHERE effect_id = %s", [eff["effect_id"]]) == [("confirmed",)]


# --- Deploy and maintenance -----------------------------------------------------


def test_redeploy_keeps_state_and_maintenance_runs(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    triage_done(engine, case, f"{ns}-t1", output={"v": 1})
    triage_done(engine, case, f"{ns}-t2", output={"v": 2}, version=2)

    schema = EngineSchema.from_manifests([manifest()])
    deploy(engine.conn, schema, engine.schema)
    assert engine.current(output_key(WF, case, "triage")) == {"v": 2}

    assert engine.query("SELECT run_id FROM stale_runs WHERE run_id LIKE %s", [f"{ns}-%"]) == [(f"{ns}-t1",)]
    maintain(engine.conn, schema, engine.schema)
    assert engine.query("SELECT run_id FROM runs WHERE run_id LIKE %s ORDER BY run_id", [f"{ns}-%"]) == [(f"{ns}-t2",)]
    assert engine.current(output_key(WF, case, "triage")) == {"v": 2}
