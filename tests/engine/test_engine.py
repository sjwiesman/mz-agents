"""The generated engine (src/mz_workflows/runtime/sql) deployed from manifests: keys, runs, seals, timers,
approvals and deploys. Keys are built with mz_workflows.protocol.keys, so these tests also check that the
SQL and the protocol agree on every key.
"""

from __future__ import annotations

from typing import Any

import pytest

from mz_workflows.client import Client
from mz_workflows.protocol.keys import (
    EVENT_PAGE,
    after_key,
    checkpoint_key,
    child_result_key,
    event_count_key,
    event_page_key,
    input_key,
    outcome_key,
    race_key,
    released_key,
    result_key,
    row_key,
    sealed_key,
)
from mz_workflows.runtime.deploy import deploy, maintain
from mz_workflows.sdk.errors import ApprovalClosedError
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
    publish,
    refund,
    seal_case,
    set_payment,
    ticket,
)


def run_done(
    e: Engine, case: str, run: str, body: str = "broken", output: object = None, version: int = 1, **kw: Any
) -> None:
    e.record_run(
        run, case, version=version, status="done", reads={row_key(TICKETS, case, "body"): body}, output=output, **kw
    )


def body(e: Engine, case: str, text: str) -> None:
    e.execute("UPDATE support.open_tickets SET body = %s WHERE case_id = %s", [text, case])


def test_world_keys_match_protocol_keys(engine: Engine, ns: str) -> None:
    case, order = f"{ns}/c|1", f"{ns}-o"
    ticket(engine, case, order)
    engine.execute("INSERT INTO support.orders VALUES (%s, 30000, NULL, '1 Main St')", [order])
    assert engine.current(row_key(TICKETS, case, "body")) == "broken"
    assert engine.current(row_key(ORDERS, order, "total_cents")) == 30000
    assert engine.current(row_key(ORDERS, order, "tracking_no")) is None  # SQL NULL is present JSON null.
    assert engine.current(row_key(POLICY, "default", "auto_limit_cents")) == 20000
    # Only declared columns are in the world.
    assert engine.current(row_key(ORDERS, order, "shipping_address")) is ABSENT


def test_current_holds_rows_live_runs_read(engine: Engine, ns: str) -> None:
    """A user relation's row has keys in `current` only while a live run reads one of them, directly or
    through a race, and `world_rows` has every row. A finished case's reads are not live."""
    e = engine
    case, order = f"{ns}/c|1", f"{ns}-o"
    ticket(e, case, order)
    e.execute("INSERT INTO support.orders VALUES (%s, 30000, NULL, '1 Main St')", [order])
    keys = [row_key(TICKETS, case, "body"), row_key(TICKETS, case, "channel"), row_key(ORDERS, order, "total_cents")]

    def present() -> list[str]:
        return sorted(k for (k,) in e.query("SELECT key FROM current WHERE key = ANY(%s::text[])", [keys]))

    assert present() == []
    assert sorted(k for (k,) in e.query("SELECT key FROM world_rows WHERE key = ANY(%s::text[])", [keys])) == sorted(
        keys
    )
    e.record_run(
        f"{ns}-t1", case, reads={keys[0]: "broken"}, timed={race_key(WF, case, "paid"): (e.now() + 3_600_000, keys[2])}
    )
    assert present() == sorted(keys)  # Every column of a row read, and the raced row.
    e.record_run(
        f"{ns}-t2", case, version=2, status="done", finished=True, sealed=True, output={}, reads={keys[0]: "broken"}
    )
    assert present() == []


@pytest.mark.parametrize("value", [{"sku": "A1"}, None])
def test_started_case_input_key(engine: Engine, ns: str, value: object) -> None:
    case = f"{ns}-p"
    with Client(engine.url, engine.schema) as client:
        client.start("price_check", case, value)
    assert engine.current(input_key("price_check", case)) == value  # No input is present JSON null.
    assert engine.due(case) == {case: "new case"}


def test_start_and_send_write_facts(engine: Engine, ns: str) -> None:
    """Start and stop are rows of one `facts` table, stamped with logical times in write order, and a stop
    removes the case whatever else names it. A sent event waits in `event_inbox` until it is published, and
    a case's published events are its `event_page:` keys, in position order."""
    case = f"{ns}-p"
    key = event_page_key("price_check", case, "poke", 0)
    with Client(engine.url, engine.schema) as client:
        client.start("price_check", case, {"sku": "A1"})
        client.send("price_check", case, "poke", {"n": 1})
        client.send("price_check", case, "poke", {"n": 2})
        assert engine.current(key) is ABSENT
        publish(engine, "price_check", case, "poke")
        assert engine.current(key) == [{"n": 1}, {"n": 2}]
        client.send("price_check", case, "poke", {"n": 3})
        publish(engine, "price_check", case, "poke")
        publish(engine, "price_check", case, "poke")
        assert engine.current(key) == [{"n": 1}, {"n": 2}, {"n": 3}]
        client.stop("price_check", case)
    rows = engine.query(
        "SELECT kind, payload, at::text::bigint FROM facts WHERE case_id = %s ORDER BY at, kind", [case]
    )
    assert [r[:2] for r in rows] == [("start", {"sku": "A1"}), ("stop", None)]
    assert rows[0][2] <= rows[1][2]
    positions = engine.query(
        "SELECT p.n, i.payload, p.at::text::bigint FROM event_positions p "
        "JOIN event_inbox i USING (producer, seq) WHERE p.case_id = %s ORDER BY p.n",
        [case],
    )
    assert [r[:2] for r in positions] == [(1, {"n": 1}), (2, {"n": 2}), (3, {"n": 3})]
    assert [r[2] for r in positions] == sorted(r[2] for r in positions)
    assert engine.query("SELECT 1 FROM cases WHERE case_id = %s", [case]) == []
    tables = {
        n
        for (n,) in engine.query(
            "SELECT t.name FROM mz_tables t JOIN mz_schemas s ON s.id = t.schema_id "
            "JOIN mz_databases d ON d.id = s.database_id WHERE s.name = %s AND d.name = current_database()",
            [engine.schema],
        )
    }
    assert {"facts", "event_inbox", "event_positions"} <= tables
    assert not tables & {"started", "events", "cancels"}


def test_a_new_case_is_due_once(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    assert engine.due(case) == {case: "new case"}
    engine.record_run(f"{ns}-t1", case, reads={row_key(TICKETS, case, "body"): "broken", result_key("f" * 32): ABSENT})
    assert engine.due(case) == {}


def test_a_sealed_case_never_reruns(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    run_done(engine, case, f"{ns}-t1", finished=True, sealed=True, output={"sent": True})
    body(engine, case, "never mind")
    assert engine.due(case) == {}
    assert engine.query("SELECT status, output FROM case_results WHERE case_id = %s", [case]) == [
        ("done", {"sent": True})
    ]


def test_finished_needs_a_seal(engine: Engine, ns: str) -> None:
    """A finishing run makes its case sealable. The case finishes only once the seal is written, and stays,
    with its result, after its source row goes away."""
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    engine.record_run(
        f"{ns}-t1",
        case,
        status="done",
        finished=True,
        output={"v": 1},
        reads={row_key(TICKETS, case, "body"): "broken"},
    )
    assert engine.query("SELECT * FROM finished WHERE case_id = %s", [case]) == []
    assert engine.query("SELECT case_id, run_id, output FROM sealing WHERE case_id = %s", [case]) == [
        (case, f"{ns}-t1", '{"v":1}')
    ]
    assert engine.due(case) == {}  # Nothing else runs while the seal is pending.
    assert engine.current(child_result_key(WF, case)) is ABSENT

    engine.execute(
        "INSERT INTO seals (workflow, case_id, scope, run_id, output, state, owner, at) "
        "VALUES (%s, %s, '', %s, '{\"v\": 1}', 'reserved', 'o', now())",
        [WF, case, f"{ns}-t1"],
    )
    assert engine.query("SELECT * FROM sealing WHERE case_id = %s", [case]) == []
    assert engine.query("SELECT * FROM finished WHERE case_id = %s", [case]) == []
    engine.execute(
        "INSERT INTO seals (workflow, case_id, scope, run_id, output, state, owner, at) "
        "VALUES (%s, %s, '', %s, '{\"v\": 1}', 'sealed', 'o', now())",
        [WF, case, f"{ns}-t1"],
    )
    assert engine.query("SELECT case_id FROM finished WHERE case_id = %s", [case]) == [(case,)]
    assert engine.current(child_result_key(WF, case)) == {
        "status": "done",
        "output": {"v": 1},
        "error": None,
        "input": None,
    }

    engine.execute("DELETE FROM support.open_tickets WHERE case_id = %s", [case])
    assert engine.query("SELECT case_id FROM cases WHERE case_id = %s", [case]) == [(case,)]
    assert engine.query("SELECT status, output FROM case_results WHERE case_id = %s", [case]) == [("done", {"v": 1})]


def test_a_finish_over_a_stale_read_is_not_sealable(engine: Engine, ns: str) -> None:
    """A finishing run recorded after the world moved past its read is due again, not sealable."""
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    body(engine, case, "changed while the step ran")
    engine.record_run(
        f"{ns}-t1", case, status="done", finished=True, output={}, reads={row_key(TICKETS, case, "body"): "broken"}
    )
    assert engine.query("SELECT * FROM sealing WHERE case_id = %s", [case]) == []
    assert engine.due(case) == {case: f"read {row_key(TICKETS, case, 'body')}"}


def test_a_released_seal_does_not_finish(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    run_done(engine, case, f"{ns}-t1", finished=True, output={})
    for state in ("reserved", "released"):
        engine.execute(
            "INSERT INTO seals (workflow, case_id, scope, run_id, state, owner, at) "
            "VALUES (%s, %s, '', %s, %s, 'o', now())",
            [WF, case, f"{ns}-t1", state],
        )
    assert engine.query("SELECT * FROM finished WHERE case_id = %s", [case]) == []
    assert engine.query("SELECT run_id FROM sealing WHERE case_id = %s", [case]) == [(f"{ns}-t1",)]
    # A changed read invalidates the finishing run, which can no longer seal.
    body(engine, case, "never mind")
    assert engine.query("SELECT * FROM sealing WHERE case_id = %s", [case]) == []
    assert engine.due(case) == {case: f"read {row_key(TICKETS, case, 'body')}"}


def test_late_commit_is_due_at_once(engine: Engine, ns: str) -> None:
    """A run recorded after the world moved past its read_at is due again without waiting for a change."""
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    body(engine, case, "changed while the step ran")
    run_done(engine, case, f"{ns}-t1", body="broken", output={})
    assert engine.due(case) == {case: f"read {row_key(TICKETS, case, 'body')}"}


def test_child_result_comes_from_the_finishing_run(engine: Engine, ns: str) -> None:
    case, child = f"{ns}-c", f"{ns}-cust"
    ticket(engine, case, f"{ns}-o")
    engine.record_run(
        f"{ns}-r1",
        case,
        reads={child_result_key("fraud_review", child): ABSENT},
        children=[{"workflow": "fraud_review", "case_id": child, "input": {"customer_id": child}}],
    )
    assert engine.due(child) == {child: "new case"}
    assert engine.current(input_key("fraud_review", child)) == {"customer_id": child}

    engine.record_run(
        f"{ns}-a1",
        child,
        workflow="fraud_review",
        status="done",
        finished=True,
        sealed=True,
        input={"customer_id": child},
        reads={input_key("fraud_review", child): {"customer_id": child}},
        output={"risk": "low"},
    )
    assert engine.current(child_result_key("fraud_review", child)) == {
        "status": "done",
        "output": {"risk": "low"},
        "error": None,
        "input": {"customer_id": child},
    }
    assert engine.due(case) == {case: f"read {child_result_key('fraud_review', child)}"}


def test_timer_key_names_the_case(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    key = after_key(WF, case, "follow_up")
    engine.record_run(
        f"{ns}-t1", case, reads={row_key(TICKETS, case, "body"): "broken"}, timed={key: (engine.now() + 1200, None)}
    )
    assert engine.wait_for(lambda: engine.due(case)) == {case: f"read {key}"}


def test_late_answer_cannot_reverse_a_timeout(engine: Engine, ns: str) -> None:
    case, fp = f"{ns}-c", hexid(ns)
    ticket(engine, case, f"{ns}-o")
    race = race_key(WF, case, "refund")
    deadline = engine.now() + 1500
    engine.record_run(f"{ns}-t1", case, reads={result_key(fp): ABSENT}, timed={race: (deadline, result_key(fp))})
    assert engine.wait_for(lambda: engine.due(case)) == {case: f"read {race}"}
    assert engine.current(race) == {"timed_out": True}

    # The re-run sees the timeout and decides without the answer.
    engine.record_run(
        f"{ns}-t2",
        case,
        version=2,
        status="done",
        output={},
        timed={race: (deadline, result_key(fp), {"timed_out": True})},
    )
    # A request whose race timed out is no longer asked, so its answer is refused and nothing is recorded.
    with Client(engine.url, engine.schema) as client, pytest.raises(ApprovalClosedError):
        client.respond(fp, "approved", approver="ann")
    assert engine.current(result_key(fp)) is ABSENT
    assert engine.current(race) == {"timed_out": True}
    assert engine.due(case) == {}


def ask(e: Engine, case: str, run: str, fp: str, amount: int, version: int = 1, reads: dict | None = None) -> None:
    e.record_run(
        run,
        case,
        version=version,
        reads={**(reads or {}), result_key(fp): ABSENT},
        approvals=[
            {
                "fingerprint": fp,
                "name": "refund",
                "queue": "refunds",
                "show": {"amount_cents": amount},
                "material": {"amount_cents": amount},
            }
        ],
    )


def queue(e: Engine, case: str) -> list[str]:
    return [r[0] for r in e.query("SELECT fingerprint FROM approvals WHERE case_id = %s", [case])]


def test_rolled_back_approval_leaves_queue_at_once(engine: Engine, ns: str) -> None:
    case, order, fp = f"{ns}-c", f"{ns}-o", hexid(ns)
    ticket(engine, case, order)
    payment(engine, order)
    ask(engine, case, f"{ns}-t1", fp, 30000, reads={chargeback_key(order): False})
    assert engine.query("SELECT queue FROM approvals WHERE case_id = %s", [case]) == [("refunds",)]
    set_payment(engine, order, "open_chargeback", True)
    assert queue(engine, case) == []


def test_answer_to_a_replaced_request_has_no_effect(engine: Engine, ns: str) -> None:
    case, old, new = f"{ns}-c", hexid(ns, "old"), hexid(ns, "new")
    ticket(engine, case, f"{ns}-o")
    ask(engine, case, f"{ns}-t1", old, 30000)
    ask(engine, case, f"{ns}-t2", new, 25000, version=2)  # The material changed: a new request.
    with Client(engine.url, engine.schema) as client:
        with pytest.raises(ApprovalClosedError):  # No longer asked: refused, and nothing is recorded.
            client.respond(old, "approved", approver="ann")
        assert (queue(engine, case), engine.due(case)) == ([new], {})
        client.respond(new, "approved", approver="ann")
    assert (queue(engine, case), engine.due(case)) == ([], {case: f"read {result_key(new)}"})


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
    assert engine.current(outcome_key(eff["effect_id"])) == {
        "state": "confirmed",
        "result": {"refund_id": "re-1"},
        "error": None,
    }
    assert engine.due(case) == {case: f"read {outcome_key(eff['effect_id'])}"}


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
    run_done(engine, case, f"{ns}-t1", output={"v": 1})

    deploy(engine.conn, [manifest(extra=True)], engine.schema, replace=True)
    assert engine.query("SELECT run_id FROM latest WHERE case_id = %s", [case]) == [(f"{ns}-t1",)]
    assert engine.due(case) == {}
    assert engine.current(row_key(ORDERS, order, "shipping_address")) == "1 Main St"
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('audit_log', %s, 'start', '{}', now())",
        [case],
    )
    assert engine.query("SELECT reason FROM due WHERE workflow = 'audit_log' AND case_id = %s", [case]) == [
        ("new case",)
    ]


def test_runs_have_no_step_column(engine: Engine) -> None:
    """A cell is (workflow, case_id): no table has a step column and the step graph views are gone."""
    rows = engine.query(
        "SELECT o.name, c.name FROM mz_columns c JOIN mz_objects o ON o.id = c.id "
        "JOIN mz_schemas s ON s.id = o.schema_id JOIN mz_databases d ON d.id = s.database_id "
        "WHERE s.name = %s AND d.name = current_database()",
        [engine.schema],
    )
    assert {t for t, c in rows if c == "step"} == set()
    assert not {t for t, _ in rows} & {"steps", "step_ancestors", "blocked_steps"}
    assert {c for t, c in rows if t == "due"} == {"workflow", "case_id", "reason"}


def test_no_predicted_write_views(engine: Engine) -> None:
    views = {
        r[0]
        for r in engine.query(
            "SELECT v.name FROM mz_views v JOIN mz_schemas s ON s.id = v.schema_id "
            "JOIN mz_databases d ON d.id = s.database_id WHERE s.name = %s AND d.name = current_database()",
            [engine.schema],
        )
    }
    assert "rollback" in views
    assert not views & {"overlay", "unobserved", "own_admitted", "tentative", "visible", "depends"}


def test_a_step_seal_holds_only_while_reached(engine: Engine, ns: str) -> None:
    """A step that ended in a run is sealed once its own reads are current, and
    then fixed: its reads stop counting. Its effect stays owned while some run of
    the case reaches it, held runs included. Once a done run omits it, the effect
    is an orphan."""
    case, scope = f"{ns}-p", "step:pick:k"
    sealed = sealed_key("price_check", case, scope)
    body = row_key(TICKETS, f"{ns}-t", "body")
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )
    eff = {
        "effect_id": hexid(ns),
        "action": "email.send",
        "key": f'["{case}","x"]',
        "args": {"case_id": case},
        "ready_at": 0,
        "scope": scope,
    }
    engine.record_run(
        f"{ns}-p1",
        case,
        workflow="price_check",
        effects=[eff],
        reads={sealed: ABSENT, body: ABSENT, result_key(hexid(ns, "w")): ABSENT},
        scopes={sealed: scope, body: scope},
        scopes_done=[{"scope": scope, "output": "picked", "input": {"args": []}}],
    )
    assert engine.query("SELECT scope, output FROM sealable WHERE case_id = %s", [case]) == [(scope, "picked")]
    engine.execute(
        "INSERT INTO seals (workflow, case_id, scope, run_id, output, input, state, owner, at) "
        "VALUES ('price_check', %s, %s, %s, '\"picked\"', '{\"args\": []}', 'sealed', 'test', now())",
        [case, scope, f"{ns}-p1"],
    )
    outbox(engine, eff, "confirmed")
    ticket(engine, f"{ns}-t", f"{ns}-o")  # The step's read changed, but its seal fixes it.
    assert engine.due(case) == {}
    assert engine.current(sealed)["output"] == "picked"
    assert engine.query("SELECT effect_id FROM versions WHERE effect_id = %s", [eff["effect_id"]]) == [
        (eff["effect_id"],)
    ]

    # A pending run that does not reach the step holds it.
    engine.record_run(f"{ns}-p2", case, workflow="price_check", version=2, reads={result_key(hexid(ns, "x")): ABSENT})
    assert engine.query("SELECT scope, held FROM reached WHERE case_id = %s", [case]) == [(scope, True)]
    assert engine.query("SELECT effect_id FROM orphans WHERE effect_id = %s", [eff["effect_id"]]) == []

    # A done run that omits it leaves it unreached.
    engine.record_run(f"{ns}-p3", case, workflow="price_check", version=3, status="done", output="x")
    assert engine.query("SELECT scope FROM reached WHERE case_id = %s", [case]) == []
    assert engine.query("SELECT effect_id FROM orphans WHERE effect_id = %s", [eff["effect_id"]]) == [
        (eff["effect_id"],)
    ]


def test_a_loop_checkpoint_reaches_every_sealed_iteration(engine: Engine, ns: str) -> None:
    """`checkpoint:` holds a loop's newest sealed iteration. A run that read it
    reaches every sealed iteration of the loop, so the effects of the first
    stay owned when only the newest is read, and its read in the iteration
    that sealed next never rolls it back."""
    case = f"{ns}-l"
    cp = checkpoint_key("price_check", case, "loop:pages")
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )

    def page(i: int, seen: object) -> None:
        scope = f"loop:pages:{i}"
        eff = {
            "effect_id": hexid(ns, str(i)),
            "action": "email.send",
            "key": f'["{case}","{i}"]',
            "args": {"case_id": case},
            "ready_at": 0,
            "scope": scope,
        }
        waits = result_key(hexid(ns, f"w{i}"))
        engine.record_run(
            f"{ns}-l{i}",
            case,
            workflow="price_check",
            version=i + 1,
            effects=[eff],
            reads={cp: seen, waits: ABSENT},
            scopes={cp: scope, waits: f"loop:pages:{i + 1}"},
            scopes_done=[
                {
                    "scope": scope,
                    "output": {"state": i, "stop": False},
                    "input": {"seed": "s", "prev": None if i == 0 else f"loop:pages:{i - 1}"},
                }
            ],
        )
        ((run, out, inp),) = engine.wait_for(
            lambda: engine.query(
                "SELECT run_id, output, input FROM sealing WHERE case_id = %s AND scope = %s", [case, scope]
            )
        )
        engine.execute(
            "INSERT INTO seals (workflow, case_id, scope, run_id, output, input, state, owner, at) "
            "VALUES ('price_check', %s, %s, %s, %s::jsonb, %s::jsonb, 'sealed', 'test', now())",
            [case, scope, run, out, inp],
        )

    page(0, ABSENT)
    first = engine.current(cp)
    assert first == {
        "status": "done",
        "index": 0,
        "output": {"state": 0, "stop": False},
        "input": {"seed": "s", "prev": None},
    }
    page(1, first)
    assert engine.current(cp)["index"] == 1
    assert engine.due(case) == {}
    assert sorted(engine.query("SELECT scope FROM reached WHERE case_id = %s", [case])) == [
        ("loop:pages:0",),
        ("loop:pages:1",),
    ]
    assert engine.query("SELECT count(*) FROM owned WHERE case_id = %s AND kind = 'effect'", [case]) == [(2,)]


def test_events_are_a_count_and_pages(engine: Engine, ns: str) -> None:
    """A stream's published events are its count and its pages of EVENT_PAGE events. A new event changes the
    count and the last page alone, so a run that read an earlier page is not due."""
    case = f"{ns}-e"
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )
    count, page0, page1 = (
        event_count_key("price_check", case, "msg"),
        event_page_key("price_check", case, "msg", 0),
        event_page_key("price_check", case, "msg", 1),
    )
    assert engine.current(count) is ABSENT
    with Client(engine.url, engine.schema) as client:
        for i in range(EVENT_PAGE + 1):
            client.send("price_check", case, "msg", i)
    publish(engine, "price_check", case, "msg")
    assert engine.current(count) == EVENT_PAGE + 1
    assert engine.current(page0) == list(range(EVENT_PAGE))
    assert engine.current(page1) == [EVENT_PAGE]
    engine.record_run(f"{ns}-e1", case, workflow="price_check", reads={page0: list(range(EVENT_PAGE))})
    assert engine.due(case) == {}
    with Client(engine.url, engine.schema) as client:
        client.send("price_check", case, "msg", "late")
    publish(engine, "price_check", case, "msg")
    assert engine.current(page1) == [EVENT_PAGE, "late"]
    assert engine.current(count) == EVENT_PAGE + 2
    assert engine.due(case) == {}


def test_one_version_recorded_twice_resolves_to_the_larger_run_id(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    engine.record_run(
        f"{ns}-b", case, status="done", output={"by": "b"}, reads={row_key(TICKETS, case, "body"): "broken"}
    )
    engine.record_run(f"{ns}-a", case, status="pending", reads={row_key(TICKETS, case, "body"): "broken"})
    assert engine.query("SELECT run_id FROM latest WHERE case_id = %s", [case]) == [(f"{ns}-b",)]
    assert engine.query("SELECT run_id FROM latest_done WHERE case_id = %s", [case]) == [(f"{ns}-b",)]


def hold_of(case: str, eid: str) -> dict:
    return {"effect_id": eid, "action": "hold.place", "key": f'["{case}"]', "args": {"case_id": case}, "ready_at": 0}


def nap(e: Engine, case: str, run: str, version: int, fire_at: int, **kw: Any) -> None:
    """A timed wait: the run read the body and waits on the timer `nap` alone, due at `fire_at`."""
    timer = after_key(WF, case, "nap")
    e.record_run(
        run,
        case,
        version=version,
        reads={row_key(TICKETS, case, "body"): "broken"},
        timed={timer: (fire_at, None)},
        sleeps_until=fire_at,
        **kw,
    )


def accepted(e: Engine, run: str) -> int:
    return len(e.query("SELECT 1 FROM accepted WHERE run_id = %s", [run]))


def owning(e: Engine, case: str) -> list[tuple]:
    return e.query("SELECT run_id, held FROM owning_runs WHERE case_id = %s ORDER BY version", [case])


def test_a_timed_wait_is_accepted_by_the_sealer_and_not_by_its_record(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    run_done(engine, case, f"{ns}-t1")
    nap(engine, case, f"{ns}-t2", 2, engine.now() + 3_600_000)
    assert engine.wait_for(lambda: engine.query("SELECT scope FROM sealing WHERE case_id = %s", [case])) == [("wait",)]
    assert engine.query("SELECT run_id FROM base_runs WHERE case_id = %s", [case]) == [(f"{ns}-t1",)]
    seal_case(engine, case)
    assert accepted(engine, f"{ns}-t2") == 1
    assert engine.wait_for(lambda: engine.query("SELECT run_id FROM base_runs WHERE case_id = %s", [case])) == [
        (f"{ns}-t2",)
    ]
    assert owning(engine, case) == [(f"{ns}-t2", False)]
    # A restart offers nothing more: the run is accepted once.
    assert engine.query("SELECT * FROM sealing WHERE case_id = %s", [case]) == []
    seal_case(engine, case)
    assert accepted(engine, f"{ns}-t2") == 1
    # A later run pending on an approval owns from the accepted run on, not from the done run before it.
    engine.record_run(f"{ns}-t3", case, version=3, reads={result_key(hexid(ns, "fp")): ABSENT})
    assert engine.wait_for(lambda: owning(engine, case)) == [(f"{ns}-t2", True), (f"{ns}-t3", False)]


def test_a_timed_wait_that_no_longer_holds_is_not_accepted(engine: Engine, ns: str) -> None:
    """One recorded after its deadline (its timer is present), and one whose other read changed before the
    recheck, are not accepted, and withdraw nothing."""
    late, moved = f"{ns}-late", f"{ns}-moved"
    for case in (late, moved):
        ticket(engine, case, f"{ns}-o")
    eff = hold_of(late, hexid(ns, "x"))
    run_done(engine, late, f"{ns}-l1", effects=[eff])
    nap(engine, late, f"{ns}-l2", 2, engine.now() - 1000)
    nap(engine, moved, f"{ns}-m1", 1, engine.now() + 3_600_000)
    body(engine, moved, "fixed")
    assert engine.wait_for(lambda: engine.due(late, moved)) == {
        late: f"read {after_key(WF, late, 'nap')}",
        moved: f"read {row_key(TICKETS, moved, 'body')}",
    }
    for case in (late, moved):
        seal_case(engine, case)
    assert (accepted(engine, f"{ns}-l2"), accepted(engine, f"{ns}-m1")) == (0, 0)
    assert engine.query("SELECT ref FROM owned WHERE case_id = %s AND kind = 'effect'", [late]) == [(eff["effect_id"],)]


def test_a_scope_seal_and_a_wait_acceptance_are_handled_one_after_the_other(engine: Engine, ns: str) -> None:
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    nap(
        engine,
        case,
        f"{ns}-t1",
        1,
        engine.now() + 3_600_000,
        scopes_done=[{"scope": "step:a", "output": 1, "input": None}],
    )
    assert engine.wait_for(lambda: sorted(engine.query("SELECT scope FROM sealing WHERE case_id = %s", [case]))) == [
        ("step:a",),
        ("wait",),
    ]
    seal_case(engine, case)
    assert accepted(engine, f"{ns}-t1") == 1
    assert engine.query("SELECT state FROM seal_state WHERE case_id = %s AND scope = 'step:a'", [case]) == [("sealed",)]


def undo_run(e: Engine, eff: dict, lift: str) -> None:
    """The `undo:hold.place` case of `eff` declares its undo."""
    e.record_run(
        f"{lift}-run",
        eff["effect_id"],
        workflow="undo:hold.place",
        status="done",
        effects=[
            {
                "effect_id": lift,
                "action": "hold.lift",
                "key": eff["key"],
                "args": eff["args"],
                "ready_at": 0,
                "compensates": eff["effect_id"],
            }
        ],
    )


def blocked(e: Engine, eid: str) -> list[tuple]:
    return e.query("SELECT why FROM blocked_admissions WHERE effect_id = %s", [eid])


def test_an_undo_waits_while_its_asker_decides_again(engine: Engine, ns: str) -> None:
    """A wait accepted after its timer fired: the base moves under a case that is running again. The undo of
    what the wait omitted is held as `asker re-deciding` until the case is decided, and never sent when the
    re-run declares the effect again."""
    for again in (True, False):
        case = f"{ns}-{again}"
        ticket(engine, case, f"{ns}-o")
        eff, lift = hold_of(case, hexid(ns, case, "x")), hexid(ns, case, "lift")
        run_done(engine, case, f"{case}-t1", effects=[eff])
        for state in ("admitted", "attempting", "confirmed"):
            outbox(engine, eff, state)
        fire_at = engine.now() + 1500
        nap(engine, case, f"{case}-t2", 2, fire_at)
        timer = after_key(WF, case, "nap")
        assert engine.wait_for(lambda case=case, timer=timer: engine.due(case)) == {case: f"read {timer}"}
        # The Sealer's recheck passed before the timer fired, and its write lands after.
        engine.execute("INSERT INTO accepted (run_id, scope, at) VALUES (%s, '', now())", [f"{case}-t2"])
        assert engine.wait_for(
            lambda eff=eff: engine.query("SELECT 1 FROM cases WHERE case_id = %s", [eff["effect_id"]])
        )
        undo_run(engine, eff, lift)
        assert engine.wait_for(lambda lift=lift: blocked(engine, lift)) == [("asker re-deciding",)]
        assert not admissible(engine, lift)
        engine.record_run(
            f"{case}-t3",
            case,
            version=3,
            status="done",
            reads={row_key(TICKETS, case, "body"): "broken"},
            timed={timer: (fire_at, None, {"fired_at": str(fire_at)})},
            effects=[eff] if again else [],
        )
        if again:  # Declared again: owned, no undo case, nothing sent.
            assert engine.wait_for(
                lambda eff=eff: not engine.query("SELECT 1 FROM cases WHERE case_id = %s", [eff["effect_id"]])
            )
            assert not admissible(engine, lift)
        else:  # Decided without it: the undo goes.
            assert engine.wait_for(lambda lift=lift: admissible(engine, lift)) == {lift}


def test_the_undo_wait_outlives_the_runs_maintenance_deletes(engine: Engine, ns: str) -> None:
    """A pending run declares X, which confirms. A timed wait omits X and is accepted after its timer fired.
    Maintenance deletes the pending run, now stale, and the undo of X is still held while the case decides
    again: the case is still an asker of X through `declared`."""
    case = f"{ns}-c"
    ticket(engine, case, f"{ns}-o")
    eff, lift = hold_of(case, hexid(ns, "x")), hexid(ns, "lift")
    engine.record_run(
        f"{ns}-t1",
        case,
        reads={row_key(TICKETS, case, "body"): "broken", result_key(hexid(ns, "fp")): ABSENT},
        effects=[eff],
    )
    for state in ("admitted", "attempting", "confirmed"):
        outbox(engine, eff, state)
    fire_at = engine.now() + 1500
    nap(engine, case, f"{ns}-t2", 2, fire_at)
    timer = after_key(WF, case, "nap")
    assert engine.wait_for(lambda: engine.due(case)) == {case: f"read {timer}"}
    engine.execute("INSERT INTO accepted (run_id, scope, at) VALUES (%s, '', now())", [f"{ns}-t2"])
    assert engine.wait_for(lambda: engine.query("SELECT run_id FROM stale_runs WHERE run_id = %s", [f"{ns}-t1"]))
    maintain(engine.conn, engine.schema)
    assert engine.query("SELECT 1 FROM runs WHERE run_id = %s", [f"{ns}-t1"]) == []
    undo_run(engine, eff, lift)
    assert engine.wait_for(lambda: blocked(engine, lift)) == [("asker re-deciding",)]


def order_row(e: Engine, order: str, total: int) -> None:
    e.execute("INSERT INTO support.orders VALUES (%s, %s, NULL, NULL)", [order, total])


def test_a_peeked_row_is_no_premise(engine: Engine, ns: str) -> None:
    """A peeked row changes: the case is not due, `peeked` marks it changed, and a case seal and a scope seal
    whose runs peeked it are still written."""
    sealing_case, step_case, order = f"{ns}-s", f"{ns}-p", f"{ns}-o"
    for case in (sealing_case, step_case):
        ticket(engine, case, order)
    order_row(engine, order, 100)
    total = row_key(ORDERS, order, "total_cents")
    engine.record_run(
        f"{ns}-s1",
        sealing_case,
        status="done",
        finished=True,
        output="ok",
        reads={row_key(TICKETS, sealing_case, "body"): "broken"},
        peeks={total: 100},
    )
    engine.record_run(
        f"{ns}-p1",
        step_case,
        reads={result_key(hexid(ns, "fp")): ABSENT},
        peeks={total: 100},
        scopes={total: "step:a"},
        scopes_done=[{"scope": "step:a", "output": 1, "input": None}],
    )
    engine.execute("UPDATE support.orders SET total_cents = 200 WHERE order_id = %s", [order])
    assert engine.wait_for(lambda: engine.query("SELECT changed FROM peeked WHERE case_id = %s", [sealing_case])) == [
        (True,)
    ]
    assert engine.due(sealing_case, step_case) == {}
    for case in (sealing_case, step_case):
        seal_case(engine, case)
    assert engine.query("SELECT scope, state FROM seal_state WHERE case_id = %s", [sealing_case]) == [("", "sealed")]
    assert engine.query("SELECT state FROM seal_state WHERE case_id = %s AND scope = 'step:a'", [step_case]) == [
        ("sealed",)
    ]


def test_a_declaration_follows_released_and_not_the_outcome(engine: Engine, ns: str) -> None:
    """A case that maintains an unawaited effect does not run again when it confirms. It runs again when an
    undo case compensates it, and when an operator chooses `reissue` for it."""
    undone, decided = f"{ns}-u", f"{ns}-d"
    effects = {}
    for case in (undone, decided):
        ticket(engine, case, f"{ns}-o")
        eff = hold_of(case, hexid(ns, case))
        effects[case] = eff
        engine.record_run(
            f"{case}-t1",
            case,
            status="done",
            reads={row_key(TICKETS, case, "body"): "broken", released_key(eff["effect_id"]): ABSENT},
            effects=[eff],
        )
    for state in ("admitted", "attempting", "confirmed"):
        outbox(engine, effects[undone], state)
    for state in ("admitted", "attempting", "unknown"):
        outbox(engine, effects[decided], state)
    assert engine.wait_for(
        lambda: engine.query(
            "SELECT 1 FROM effect_state WHERE state = 'unknown' AND effect_id = %s", [effects[decided]["effect_id"]]
        )
    )
    assert engine.due(undone, decided) == {}
    eff = effects[undone]
    lift = {**hold_of(undone, hexid(ns, "lift")), "action": "hold.lift", "compensates": eff["effect_id"]}
    for state in ("admitted", "attempting", "confirmed"):
        outbox(engine, {**lift, "workflow": "undo:hold.place"}, state)
    outbox(engine, eff, "compensated")
    assert engine.wait_for(lambda: engine.due(undone)) == {undone: f"read {released_key(eff['effect_id'])}"}
    assert engine.current(released_key(eff["effect_id"])) == {"by": "undo"}
    engine.execute(
        "INSERT INTO decisions (effect_id, choice, decided_by, at) VALUES (%s, 'reissue', 'ann', now())",
        [effects[decided]["effect_id"]],
    )
    assert engine.wait_for(lambda: engine.due(decided)) == {
        decided: f"read {released_key(effects[decided]['effect_id'])}"
    }
    assert engine.current(released_key(effects[decided]["effect_id"])) == {"by": "decision"}
