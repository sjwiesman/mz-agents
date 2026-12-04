"""Materialize behaviors the runtime relies on, pinned so an upgrade that changes one fails loudly.

docs/sql-deltas.md explains what each one means for the engine.
"""

from __future__ import annotations

from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from mz_workflows.runtime.db import READ_AT_SQL
from mz_workflows.runtime.sqltext import trusted
from tests.engine.conftest import hexid
from tests.engine.harness import Engine, payment, refunded_key, set_payment

RUN = "INSERT INTO runs (run_id, workflow, case_id, version, status) VALUES (%s, 'w', 'c', 1, 'done')"
INTENT = "INSERT INTO intents (run_id, kind, key) VALUES (%s, 'read', 'row:t/1/f')"


def _scalar(cur: psycopg.Cursor) -> Any:
    row = cur.fetchone()
    assert row is not None
    return row[0]


def test_multi_table_write_transaction_is_atomic(engine: Engine, ns: str) -> None:
    """A run, its intents and its requests are recorded all or nothing."""
    with pytest.raises(psycopg.Error), engine.conn.transaction():
        engine.execute(RUN, [f"{ns}-r"])
        engine.execute(INTENT, [f"{ns}-r"])
        engine.execute(
            "INSERT INTO requests (workflow, fingerprint, kind, request) VALUES ('w', %s, 'observe', %s)",
            [hexid(ns, "fp"), Jsonb({})],
        )
        engine.execute("INSERT INTO no_such_table VALUES (1)")
    assert engine.query("SELECT 1 FROM runs WHERE run_id = %s", [f"{ns}-r"]) == []
    assert engine.query("SELECT 1 FROM intents WHERE run_id = %s", [f"{ns}-r"]) == []

    with engine.conn.transaction():
        engine.execute(RUN, [f"{ns}-r"])
        engine.execute(INTENT, [f"{ns}-r"])
    assert engine.query("SELECT 1 FROM intents WHERE run_id = %s", [f"{ns}-r"]) == [(1,)]


def test_reads_and_writes_cannot_share_a_transaction(engine: Engine) -> None:
    """A run's read transaction and its write transaction are separate, so a run can land already invalid."""
    with pytest.raises(psycopg.Error), engine.conn.transaction():
        engine.query("SELECT 1 FROM runs LIMIT 1")
        engine.execute("INSERT INTO pauses VALUES ('w', 'a')")


def test_read_transaction_pins_read_at_across_rounds(engine: Engine, ns: str) -> None:
    """Every round of one invocation reads the snapshot at the same read_at. The key is one no live run
    reads, so the runtime reads it from `world_rows`."""
    order = f"{ns}-o"
    payment(engine, order)
    with engine.connect(autocommit=False) as rt:
        read_at = _scalar(rt.execute(READ_AT_SQL))
        round1 = _scalar(rt.execute("SELECT val FROM world_rows WHERE key = %s", [refunded_key(order)]))
        set_payment(engine, order, "refunded_cents", 500)
        round2 = _scalar(rt.execute("SELECT val FROM world_rows WHERE key = %s", [refunded_key(order)]))
        assert _scalar(rt.execute(READ_AT_SQL)) == read_at
        rt.rollback()
    assert (round1, round2) == (0, 0)
    assert engine.current(refunded_key(order)) == 500


def test_held_read_transaction_does_not_block_writes_or_subscribe(engine: Engine, ns: str) -> None:
    """A long invocation holding its read transaction does not stall recording or the runtime's subscriptions."""
    order = f"{ns}-o"
    payment(engine, order)
    with engine.connect(autocommit=False) as rt:
        rt.execute(READ_AT_SQL).fetchone()
        set_payment(engine, order, "refunded_cents", 700)
        with engine.connect() as c, c.cursor() as cur:
            for _, _, val in cur.stream(
                trusted(f"SUBSCRIBE (SELECT val FROM world_rows WHERE key = '{refunded_key(order)}')")
            ):
                if val == 700:
                    break
        # Still inside the held transaction: the write and the SUBSCRIBE completed while it was open.
        assert _scalar(rt.execute("SELECT val FROM world_rows WHERE key = %s", [refunded_key(order)])) == 0
        rt.rollback()


def test_transactions_are_confined_to_one_timedomain(engine: Engine) -> None:
    """Every runtime read goes through the engine schema, never a user schema."""
    engine.execute("CREATE SCHEMA IF NOT EXISTS elsewhere")
    engine.execute("CREATE TABLE IF NOT EXISTS elsewhere.t (x int)")
    with engine.connect(autocommit=False) as rt:
        rt.execute(READ_AT_SQL).fetchone()
        with pytest.raises(psycopg.Error, match="timedomain"):
            rt.execute("SELECT * FROM elsewhere.t").fetchall()
