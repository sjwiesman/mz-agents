"""Phase 1 engine checks (PLAN.md): the Materialize behaviors the runtime relies on.

Each test pins down one behavior, so an upgrade that changes it fails loudly.
Findings are written up in docs/sql-deltas.md.
"""

from __future__ import annotations

import threading
import time

import psycopg
import pytest
from tests.engine.conftest import hexid
from psycopg.types.json import Jsonb

from tests.engine.harness import Engine

READ_AT = "SELECT mz_now()::text::bigint FROM (SELECT 1 FROM runs LIMIT 0) RIGHT JOIN (SELECT 1) ON true"


# --- Admission ---------------------------------------------------------------


def test_admission_cannot_be_insert_select_from_eligible(engine: Engine) -> None:
    """The doc's proposed fix for the admission gap is rejected: `eligible` reaches
    temporal filters, and mz_now() is not allowed in write statements, even
    behind a materialized view."""
    sql = ("INSERT INTO outbox (workflow, effect_id, action, key, args, state, at) "
           "SELECT workflow, effect_id, action, key, args, 'admitted', now() FROM {} WHERE effect_id = 'x'")
    for source in ("eligible", "candidates", "versions"):
        with pytest.raises(psycopg.Error, match="mz_now in write statements"):
            engine.execute(sql.format(source))
    engine.execute("CREATE MATERIALIZED VIEW IF NOT EXISTS eligible_mv AS SELECT * FROM eligible")
    with pytest.raises(psycopg.Error, match="mz_now in write statements"):
        engine.execute(sql.format("eligible_mv"))


ADMISSION_SPIKE_SQL = """
-- Stands in for outbox rows: a reservation, and its release if the recheck fails.
CREATE TABLE IF NOT EXISTS reservations (rid text, action text, key text, effect_id text, state text);
-- eligible without its outbox clause: may this effect run?
CREATE VIEW IF NOT EXISTS admissible AS
    SELECT c.effect_id FROM candidates c
    WHERE mz_now() >= c.ready_at
      AND NOT EXISTS (SELECT FROM valid_intents i JOIN pauses p
                        ON (p.action = c.action OR p.action = '*') AND (p.workflow IS NULL OR p.workflow = i.workflow)
                      WHERE i.kind = 'effect' AND i.ref = c.effect_id)
      AND NOT EXISTS (SELECT FROM valid_intents i JOIN depends d USING (run_id)
                      WHERE i.kind = 'effect' AND i.ref = c.effect_id)
"""


_rids = iter(range(10**9))


def _admit(e: Engine, eff: dict) -> str:
    """One admission attempt by the (single) runtime: reserve, then recheck.

    The runtime saw the effect in its eligible SUBSCRIBE, but that row may be
    stale. Writing the reservation first and then reading `admissible` gives a
    read strictly after the reservation (strict serializable), so any invalidation
    committed before the reservation is seen. If the effect is no longer
    admissible, the reservation is released and nothing runs. Returns admitted or
    invalid.
    """
    rid = f"r{next(_rids)}"
    e.execute("INSERT INTO reservations VALUES (%s, %s, %s, %s, 'reserved')",
              [rid, eff["action"], eff["key"], eff["effect_id"]])
    if e.query("SELECT 1 FROM admissible WHERE effect_id = %s", [eff["effect_id"]]):
        return "admitted"
    e.execute("INSERT INTO reservations VALUES (%s, %s, %s, %s, 'released')",
              [rid, eff["action"], eff["key"], eff["effect_id"]])
    return "invalid"


@pytest.fixture
def spike(engine: Engine) -> Engine:
    for stmt in ADMISSION_SPIKE_SQL.split(";"):
        if stmt.strip():
            engine.execute(stmt)
    return engine


def _settled_refund(e: Engine, ns: str) -> tuple[dict, str]:
    order = f"{ns}-o"
    e.insert("payment_state", order_id=order, refunded_cents=0, open_chargeback=False)
    e.insert("tickets", case_id=f"{ns}-c", order_id=order, channel="email", body="x")
    eff = {"effect_id": hexid(ns, "e"), "action": "payments.refund", "key": f'["{order}"]',
           "args": {"order_id": order, "amount_cents": 4000}, "ready_at": e.now() - 1000}
    e.record_run(f"{ns}-r", f"{ns}-c", status="done",
                 reads={f"row:payment_state/{order}/open_chargeback": False}, effects=[eff])
    assert e.query("SELECT 1 FROM eligible WHERE effect_id = %s", [eff["effect_id"]])
    return eff, order


def test_reserve_then_recheck_closes_the_admission_gap(spike: Engine, ns: str) -> None:
    eff, order = _settled_refund(spike, ns)
    # The runtime saw the effect in eligible. Before it reserves, a chargeback lands.
    spike.execute("UPDATE payment_state SET open_chargeback = true WHERE order_id = %s", [order])
    # The stale runtime reserves anyway. The recheck reads after the reservation and
    # after the chargeback, so it refuses and releases: nothing runs.
    assert _admit(spike, eff) == "invalid"


def test_reserve_then_recheck_admits_a_valid_effect(spike: Engine, ns: str) -> None:
    eff, _ = _settled_refund(spike, ns)
    assert _admit(spike, eff) == "admitted"


# --- Recording runs ------------------------------------------------------------


def test_multi_table_write_transaction_is_atomic(engine: Engine, ns: str) -> None:
    with pytest.raises(psycopg.Error):
        with engine.conn.transaction():
            engine.execute("INSERT INTO runs (run_id, workflow, case_id, version, status) VALUES (%s, 'w', 'c', 1, 'done')", [f"{ns}-r"])
            engine.execute("INSERT INTO intents (run_id, kind, key) VALUES (%s, 'read', 'row:t/1/f')", [f"{ns}-r"])
            engine.execute("INSERT INTO calls (workflow, fingerprint, kind, request) VALUES ('w', %s, 'model', %s)",
                           [hexid(ns, "fp"), Jsonb({})])
            engine.execute("INSERT INTO no_such_table VALUES (1)")
    assert engine.query("SELECT 1 FROM runs WHERE run_id = %s", [f"{ns}-r"]) == []
    assert engine.query("SELECT 1 FROM intents WHERE run_id = %s", [f"{ns}-r"]) == []

    with engine.conn.transaction():
        engine.execute("INSERT INTO runs (run_id, workflow, case_id, version, status) VALUES (%s, 'w', 'c', 1, 'done')", [f"{ns}-r"])
        engine.execute("INSERT INTO intents (run_id, kind, key) VALUES (%s, 'read', 'row:t/1/f')", [f"{ns}-r"])
    assert engine.query("SELECT 1 FROM intents WHERE run_id = %s", [f"{ns}-r"]) == [(1,)]


def test_reads_and_writes_cannot_share_a_transaction(engine: Engine) -> None:
    """So a run's read transaction and its write transaction are separate (protocol §5.3)."""
    with pytest.raises(psycopg.Error):
        with engine.conn.transaction():
            engine.query("SELECT 1 FROM runs LIMIT 1")
            engine.execute("INSERT INTO pauses VALUES ('w', 'a')")


# --- Snapshots ---------------------------------------------------------------


def test_read_transaction_pins_read_at_across_rounds(engine: Engine, ns: str) -> None:
    order = f"{ns}-o"
    key = f"row:payment_state/{order}/refunded_cents"
    engine.insert("payment_state", order_id=order, refunded_cents=0, open_chargeback=False)
    with engine.connect(autocommit=False) as rt:
        read_at = rt.execute(READ_AT).fetchone()[0]
        round1 = rt.execute("SELECT val FROM current WHERE key = %s", [key]).fetchone()[0]
        engine.execute("UPDATE payment_state SET refunded_cents = 500 WHERE order_id = %s", [order])
        round2 = rt.execute("SELECT val FROM current WHERE key = %s", [key]).fetchone()[0]
        again = rt.execute(READ_AT).fetchone()[0]
        rt.rollback()
    assert (round1, round2) == (0, 0)
    assert again == read_at
    assert engine.current(key) == 500


def test_held_read_transaction_does_not_block_writes_or_subscribe(engine: Engine, ns: str) -> None:
    order = f"{ns}-o"
    key = f"row:payment_state/{order}/refunded_cents"
    engine.insert("payment_state", order_id=order, refunded_cents=0, open_chargeback=False)
    seen: list[int] = []
    stop = time.monotonic() + 8

    def subscribe() -> None:
        with engine.connect() as c, c.cursor() as cur:
            for row in cur.stream(f"SUBSCRIBE (SELECT val FROM current WHERE key = '{key}') WITH (PROGRESS)"):
                if row[1] is False and row[2] == 1:
                    seen.append(row[3])
                if 700 in seen or time.monotonic() > stop:
                    break

    with engine.connect(autocommit=False) as rt:
        rt.execute(READ_AT).fetchone()
        t = threading.Thread(target=subscribe)
        t.start()
        time.sleep(0.5)
        started = time.monotonic()
        engine.execute("UPDATE payment_state SET refunded_cents = 700 WHERE order_id = %s", [order])
        assert time.monotonic() - started < 2
        t.join()
        rt.rollback()
    assert 700 in seen


def test_transactions_are_confined_to_one_timedomain(engine: Engine) -> None:
    """Every runtime read must go through the engine schema, never a user schema."""
    engine.execute("CREATE SCHEMA IF NOT EXISTS elsewhere")
    engine.execute("CREATE TABLE IF NOT EXISTS elsewhere.t (x int)")
    with engine.connect(autocommit=False) as rt:
        rt.execute(READ_AT).fetchone()
        with pytest.raises(psycopg.Error, match="timedomain"):
            rt.execute("SELECT * FROM elsewhere.t").fetchall()


def test_as_of_needs_retained_history(engine: Engine) -> None:
    """AS OF is not a fallback for a held transaction without RETAIN HISTORY."""
    now = engine.now()
    with pytest.raises(psycopg.Error, match="valid timestamp"):
        engine.query(f"SELECT val FROM current AS OF {now - 10_000}")
