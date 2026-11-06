"""The Notion doc's scenarios, replayed against the unmodified reference SQL.

Each test plays the runtime by hand: it writes world rows, runs, intents, results
and outbox rows, and asserts what the views decide. Rows are namespaced by `ns`
so tests can share one database.
"""

from __future__ import annotations

import pytest
from tests.engine.conftest import hexid
from psycopg.types.json import Jsonb

from tests.engine.harness import ABSENT, Engine

WF = "order_exception"


def ticket(e: Engine, case: str, order: str, body: str = "My blender arrived broken") -> None:
    e.insert("tickets", case_id=case, order_id=order, channel="email", body=body)


def payment(e: Engine, order: str, refunded: int = 0, chargeback: bool = False) -> None:
    e.insert("payment_state", order_id=order, refunded_cents=refunded, open_chargeback=chargeback)


def set_chargeback(e: Engine, order: str, value: bool) -> None:
    e.execute("UPDATE payment_state SET open_chargeback = %s WHERE order_id = %s", [value, order])


def k_chargeback(order: str) -> str:
    return f"row:payment_state/{order}/open_chargeback"


def k_refunded(order: str) -> str:
    return f"row:payment_state/{order}/refunded_cents"


def refund_effect(order: str, amount: int, ready_at: int, eid: str | None = None) -> dict:
    return {
        "effect_id": eid or f"refund-{order}-{amount}",
        "action": "payments.refund",
        "key": f'["{order}"]',
        "args": {"order_id": order, "amount_cents": amount},
        "ready_at": ready_at,
    }


def eligible(e: Engine, *effect_ids: str) -> set[str]:
    return {r[0] for r in e.query("SELECT effect_id FROM eligible WHERE effect_id = ANY(%s::text[])", [list(effect_ids)])}


# --------------------------------------------------------------------------


def test_new_case_is_due(engine: Engine, ns: str) -> None:
    ticket(engine, f"{ns}-c", f"{ns}-o")
    assert engine.due(f"{ns}-c") == {f"{ns}-c": "new case"}


def test_waiting_on_a_model_and_waking(engine: Engine, ns: str) -> None:
    case, fp = f"{ns}-c", hexid(ns, "fp")
    ticket(engine, case, f"{ns}-o")
    engine.record_run(
        f"{ns}-r1", case,
        reads={f"row:tickets/{case}/body": "My blender arrived broken", f"result:{fp}": ABSENT},
        calls=[{"fingerprint": fp, "kind": "model", "request": {"case": case, "prompt": "decide"}}],
    )
    # The read of the absent result holds, so the case is suspended, and the call is open.
    assert engine.due(case) == {}
    assert engine.query("SELECT fingerprint FROM open_calls WHERE fingerprint = %s", [fp]) == [(fp,)]

    engine.execute("INSERT INTO results (fingerprint, result, at) VALUES (%s, %s, now())", [fp, Jsonb({"kind": "refund"})])
    assert engine.due(case) == {case: f"read result:{fp}"}
    assert engine.query("SELECT 1 FROM open_calls WHERE fingerprint = %s", [fp]) == []


def test_chargeback_invalidates_and_withdraws_approval(engine: Engine, ns: str) -> None:
    case, order, fp = f"{ns}-c", f"{ns}-o", hexid(ns, "ap")
    ticket(engine, case, order)
    payment(engine, order)
    approval = [{"fp": fp, "name": "refund", "queue": "refunds", "show": {"amount_cents": 30000}}]
    engine.record_run(
        f"{ns}-r1", case,
        reads={k_chargeback(order): False, f"result:{fp}": ABSENT},
        approvals=approval,
        calls=[{"fingerprint": fp, "kind": "request", "request": {"case": case, "name": "refund"}}],
    )
    assert engine.query("SELECT case_id FROM approvals WHERE case_id = %s", [case]) == [(case,)]

    set_chargeback(engine, order, True)
    assert engine.rolled_back(f"{ns}-r1")
    assert engine.due(case) == {case: f"read {k_chargeback(order)}"}
    # FINDING: the reference `approvals` view does not exclude rolled-back runs, so the
    # stale request stays in the queue until the re-run is recorded (sql-deltas D2).
    assert engine.query("SELECT 1 FROM approvals WHERE case_id = %s", [case]) == [(1,)]

    engine.record_run(f"{ns}-r2", case, version=2, status="done", reads={k_chargeback(order): True})
    assert engine.query("SELECT 1 FROM approvals WHERE case_id = %s", [case]) == []
    assert engine.due(case) == {}


def test_settle_window_and_invalidation_before_admission(engine: Engine, ns: str) -> None:
    order = f"{ns}-o"
    payment(engine, order)
    ticket(engine, f"{ns}-a", order)
    ticket(engine, f"{ns}-b", f"{ns}-o2")
    payment(engine, f"{ns}-o2")
    now = engine.now()

    # Case a: a refund settling for 4s; a chargeback lands inside the window.
    a = refund_effect(order, 4000, now + 4000)
    engine.record_run(f"{ns}-ra", f"{ns}-a", status="done", reads={k_chargeback(order): False}, effects=[a])
    # Case b: a refund settling for 1.5s; nothing changes.
    b = refund_effect(f"{ns}-o2", 4000, now + 1500)
    engine.record_run(f"{ns}-rb", f"{ns}-b", status="done", reads={k_chargeback(f"{ns}-o2"): False}, effects=[b])

    assert eligible(engine, a["effect_id"], b["effect_id"]) == set()
    held = dict(engine.query("SELECT key, why FROM held WHERE key = ANY(%s::text[])", [[a["key"], b["key"]]]))
    assert held == {a["key"]: "settling or paused", b["key"]: "settling or paused"}

    set_chargeback(engine, order, True)
    assert engine.query("SELECT 1 FROM versions WHERE effect_id = %s", [a["effect_id"]]) == []

    engine.wait_for(lambda: eligible(engine, b["effect_id"]))
    assert eligible(engine, a["effect_id"], b["effect_id"]) == {b["effect_id"]}


def test_shared_effect_and_conflicts(engine: Engine, ns: str) -> None:
    order = f"{ns}-o"
    payment(engine, order)
    past = engine.now() - 1000
    same = refund_effect(order, 4000, past, eid=f"{ns}-v1")
    for c in ("c1", "c2"):
        ticket(engine, f"{ns}-{c}", order)
        engine.record_run(f"{ns}-{c}-r", f"{ns}-{c}", status="done", reads={k_chargeback(order): False}, effects=[same])

    assert engine.query("SELECT versions, emitters FROM wanted WHERE key = %s", [same["key"]]) == [(1, 2)]
    assert eligible(engine, same["effect_id"]) == {same["effect_id"]}

    other = refund_effect(order, 9000, past, eid=f"{ns}-v2")
    ticket(engine, f"{ns}-c3", order)
    engine.record_run(f"{ns}-c3-r", f"{ns}-c3", status="done", reads={k_chargeback(order): False}, effects=[other])
    assert eligible(engine, same["effect_id"], other["effect_id"]) == set()
    assert {r[0] for r in engine.query("SELECT effect_id FROM conflicts WHERE key = %s", [same["key"]])} == {
        same["effect_id"], other["effect_id"]}

    engine.insert("conflict_resolutions", action="payments.refund", key=same["key"], effect_id=other["effect_id"],
                  resolver="ops")
    assert eligible(engine, same["effect_id"], other["effect_id"]) == {other["effect_id"]}


def test_timer_fires(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    key = f"after:{WF}/{case}/carrier"
    engine.record_run(f"{ns}-r1", case, timed={key: (engine.now() + 1500, None)})
    assert engine.due(case) == {}
    engine.wait_for(lambda: engine.due(case))
    assert engine.due(case) == {case: f"read {key}"}
    assert set(engine.current(key)) == {"fired_at"}


def _approval_waiting(e: Engine, ns: str, case: str, fp: str, deadline: int) -> str:
    ticket(e, case, f"{case}-o")
    race = f"race:{WF}/{case}/refund"
    e.record_run(
        f"{case}-r1", case,
        reads={f"result:{fp}": ABSENT},
        timed={race: (deadline, f"result:{fp}")},
        approvals=[{"fp": fp, "name": "refund", "queue": "refunds", "show": {}}],
        calls=[{"fingerprint": fp, "kind": "request", "request": {"case": case, "name": "refund"}}],
    )
    return race


def test_race_answer_before_deadline_wins(engine: Engine, ns: str) -> None:
    case, fp = f"{ns}-c", hexid(ns, "fp")
    race = _approval_waiting(engine, ns, case, fp, engine.now() + 30_000)
    engine.insert("approval_responses", fingerprint=fp, outcome="approved", approver="ann")
    engine.execute("UPDATE approval_responses SET at = now() WHERE fingerprint = %s", [fp])
    assert engine.current(race)["result"]["outcome"] == "approved"
    assert case in engine.due(case)


def test_race_late_answer_cannot_reverse_a_timeout(engine: Engine, ns: str) -> None:
    case, fp = f"{ns}-c", hexid(ns, "fp")
    race = _approval_waiting(engine, ns, case, fp, engine.now() + 1500)
    engine.wait_for(lambda: engine.due(case))
    assert engine.current(race) == {"timed_out": True}

    # The re-run sees the timeout and finishes the decision without the refund.
    deadline = engine.query("SELECT fire_at::text::bigint FROM intents WHERE run_id = %s AND key = %s",
                            [f"{case}-r1", race])[0][0]
    engine.record_run(f"{case}-r2", case, version=2, status="done",
                      timed={race: (deadline, f"result:{fp}", {"timed_out": True})})
    assert engine.due(case) == {}

    engine.execute("INSERT INTO approval_responses (fingerprint, outcome, approver, at) VALUES (%s, 'approved', 'ann', now())", [fp])
    assert engine.current(race) == {"timed_out": True}
    assert not engine.rolled_back(f"{case}-r2")


def test_overlay_covers_cdc_lag_and_own_write(engine: Engine, ns: str) -> None:
    order = f"{ns}-o"
    payment(engine, order, refunded=0)
    ticket(engine, f"{ns}-a", order)
    ticket(engine, f"{ns}-b", order)
    now = engine.now()
    eff = refund_effect(order, 4000, now - 1000, eid=hexid(ns, "e"))
    engine.record_run(f"{ns}-ra", f"{ns}-a", status="done", reads={k_refunded(order): 0}, effects=[eff],
                      writes=[{"effect_id": eff["effect_id"], "key": k_refunded(order), "val": 4000}])
    # Another case decided on the same balance.
    engine.record_run(f"{ns}-rb", f"{ns}-b", status="done", reads={k_refunded(order): 0})

    # Admission: the outbox row and the predicted write land together.
    with engine.conn.transaction():
        engine.execute("INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) VALUES (%s, %s, %s, %s, %s, 'admitted', now())",
                       [WF, eff["effect_id"], eff["action"], eff["key"], Jsonb(eff["args"])])
        engine.execute("INSERT INTO admitted_writes VALUES (%s, %s, %s, %s, now(), %s::text::mz_timestamp)",
                       [eff["effect_id"], k_refunded(order), Jsonb(0), Jsonb(4000), str(now + 120_000)])

    assert engine.current(k_refunded(order)) == 4000  # The prediction stands in for the world.
    assert not engine.rolled_back(f"{ns}-ra")          # Its own admitted write explains the change.
    assert engine.rolled_back(f"{ns}-rb")              # Everyone else sees the new balance.

    # CDC catches up with the value we predicted: the world takes over.
    engine.execute("UPDATE payment_state SET refunded_cents = 4000 WHERE order_id = %s", [order])
    assert engine.query("SELECT val FROM overlay WHERE key = %s", [k_refunded(order)]) == []
    assert engine.current(k_refunded(order)) == 4000
    assert not engine.rolled_back(f"{ns}-ra")


def test_child_sees_parent_tentative_write(engine: Engine, ns: str) -> None:
    order, parent, child, stranger = f"{ns}-o", f"{ns}-p", f"{ns}-child", f"{ns}-s"
    payment(engine, order, refunded=0)
    ticket(engine, parent, order)
    ticket(engine, stranger, order)
    eff = refund_effect(order, 4000, engine.now() + 600_000, eid=hexid(ns, "e"))
    engine.record_run(
        f"{ns}-rp", parent, status="pending",
        reads={k_chargeback(order): False, k_refunded(order): 0},
        effects=[eff], writes=[{"effect_id": eff["effect_id"], "key": k_refunded(order), "val": 4000}],
        children=[{"workflow": "reply", "case_id": child, "input": {"order_id": order}}],
    )
    assert engine.query("SELECT parent_case FROM cases WHERE workflow = 'reply' AND case_id = %s", [child]) == [(parent,)]

    # The child reads the parent's tentative balance and holds; the stranger reads committed state and holds.
    engine.record_run(f"{ns}-rc", child, workflow="reply", status="done", reads={k_refunded(order): 4000})
    engine.record_run(f"{ns}-rs", stranger, status="done", reads={k_refunded(order): 0})
    assert not engine.rolled_back(f"{ns}-rc")
    assert not engine.rolled_back(f"{ns}-rs")
    assert engine.query("SELECT on_effect FROM depends WHERE run_id = %s", [f"{ns}-rc"]) == [(eff["effect_id"],)]

    # The parent is re-deciding: its tentative write is void, and the child waits rather than running.
    set_chargeback(engine, order, True)
    assert engine.rolled_back(f"{ns}-rp")
    assert engine.rolled_back(f"{ns}-rc")
    assert engine.query("SELECT 1 FROM waiting_on_ancestor WHERE case_id = %s", [child]) == [(1,)]
    due = engine.due(parent, child)
    assert parent in due and child not in due
