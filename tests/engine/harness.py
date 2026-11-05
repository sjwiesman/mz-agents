"""A throwaway Materialize database with the engine SQL loaded, for engine tests.

Tests write runs, intents, results and outbox rows by hand, the way the runtime
will, and read the views. Set MZ_URL to point at a different Materialize.
"""

from __future__ import annotations

import os
import re
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[2]
REFERENCE_SQL = ROOT / "sql" / "reference" / "durable-workflows.sql"
MZ_URL = os.environ.get("MZ_URL", "postgresql://materialize@localhost:16875/materialize")
MAINTENANCE_DELETES = "-- ## Maintenance deletes"


class _Absent:
    def __repr__(self) -> str:
        return "ABSENT"


ABSENT = _Absent()  # A read of a key with no value: SQL NULL in intents.val.


def statements(sql: str) -> list[str]:
    """Splits a SQL file into statements. The engine SQL has no ';' inside literals."""
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in sql.split(";") if s.strip()]


def schema_sql(path: Path = REFERENCE_SQL) -> str:
    """The schema part of an engine file: everything before the maintenance deletes."""
    text = path.read_text()
    return text.split(MAINTENANCE_DELETES, 1)[0]


def maintenance_sql(path: Path = REFERENCE_SQL) -> str:
    text = path.read_text()
    return text.split(MAINTENANCE_DELETES, 1)[1] if MAINTENANCE_DELETES in text else ""


def _url_for(db: str) -> str:
    return re.sub(r"/[^/?]*(\?|$)", f"/{db}\\1", MZ_URL, count=1)


class Engine:
    """A connection to a fresh database holding the engine schema."""

    def __init__(self, conn: psycopg.Connection, db: str, schema: str | None = None) -> None:
        self.conn = conn
        self.db = db
        self.schema = schema

    def connect(self, **kw: Any) -> psycopg.Connection:
        """Another connection to the same database, with the engine schema on its search path."""
        autocommit = kw.pop("autocommit", True)
        conn = psycopg.connect(_url_for(self.db), autocommit=True, **kw)
        if self.schema:
            conn.execute(f"SET search_path = {self.schema}")
        conn.autocommit = autocommit
        return conn

    def execute(self, sql: str, params: Any = None) -> None:
        self.conn.execute(sql, params)

    def query(self, sql: str, params: Any = None) -> list[tuple]:
        return self.conn.execute(sql, params).fetchall()

    def dicts(self, sql: str, params: Any = None) -> list[dict]:
        cur = self.conn.cursor(row_factory=psycopg.rows.dict_row)
        return cur.execute(sql, params).fetchall()

    def now(self) -> int:
        """mz_now() as epoch ms, from a read that touches a user relation (see the
        reference SQL's Time conventions)."""
        return int(self.query("SELECT mz_now()::text::bigint FROM (SELECT 1 FROM runs LIMIT 0) RIGHT JOIN (SELECT 1) ON true")[0][0])

    def insert(self, table: str, **cols: Any) -> None:
        names = ", ".join(cols)
        marks = ", ".join(["%s"] * len(cols))
        vals = [Jsonb(v) if isinstance(v, (dict, list)) else v for v in cols.values()]
        self.conn.execute(f"INSERT INTO {table} ({names}) VALUES ({marks})", vals)

    def record_run(
        self,
        run_id: str,
        case_id: str,
        *,
        workflow: str = "order_exception",
        step: str | None = None,
        version: int = 1,
        status: str = "pending",
        finished: bool = False,
        output: Any = None,
        reads: dict[str, Any] | None = None,
        timed: dict[str, tuple] | None = None,
        effects: list[dict] | None = None,
        writes: list[dict] | None = None,
        children: list[dict] | None = None,
        approvals: list[dict] | None = None,
        calls: list[dict] | None = None,
        read_at: int | None = None,
    ) -> None:
        """Writes one run, its intents and its calls in one transaction, as the runtime will.

        reads:   key -> value seen, ABSENT for a key with no value.
        timed:   key -> (fire_at, ref[, value seen]) for after:/before:/race: reads; default absent.
        effects: {effect_id, action, key, args, ready_at}
        writes:  {effect_id, key, val}
        children:{workflow, case_id, input}
        calls:   {fingerprint, kind, request}
        """
        read_at = self.now() if read_at is None else read_at
        with self.conn.transaction():
            cur = self.conn.cursor()
            # The reference schema has no `step` column; the engine schema does.
            step_col, step_val = (", step", [step]) if step is not None else ("", [])
            cur.execute(
                f"INSERT INTO runs (run_id, workflow, case_id{step_col}, version, status, finished, output, reason,"
                " approvals, read_at, at)"
                f" VALUES (%s, %s, %s{', %s' if step_col else ''}, %s, %s, %s, %s, 'test', %s,"
                " %s::text::mz_timestamp, now())",
                [run_id, workflow, case_id, *step_val, version, status, finished,
                 None if output is None else Jsonb(output),
                 None if approvals is None else Jsonb(approvals), str(read_at)],
            )
            rows: list[tuple] = []
            for key, val in (reads or {}).items():
                rows.append(("read", key, None if val is ABSENT else Jsonb(val), None, None, None))
            for key, spec in (timed or {}).items():
                fire_at, ref, *seen = spec
                val = seen[0] if seen else ABSENT
                rows.append(("read", key, None if val is ABSENT else Jsonb(val), ref, str(fire_at), None))
            for e in effects or []:
                val = {"action": e["action"], "key": e["key"], "args": e["args"]}
                rows.append(("effect", f"effect:{e['effect_id']}", Jsonb(val), e["effect_id"], None, str(e["ready_at"])))
            for w in writes or []:
                rows.append(("write", w["key"], Jsonb(w["val"]), w["effect_id"], None, None))
            for c in children or []:
                rows.append(("child", f"child:{c['workflow']}/{c['case_id']}", Jsonb(c), None, None, None))
            for kind, key, val, ref, fire_at, ready_at in rows:
                cur.execute(
                    "INSERT INTO intents (run_id, kind, key, val, ref, fire_at, ready_at)"
                    " VALUES (%s, %s, %s, %s, %s, %s::text::mz_timestamp, %s::text::mz_timestamp)",
                    [run_id, kind, key, val, ref, fire_at, ready_at],
                )
            for c in calls or []:
                cur.execute(
                    "INSERT INTO calls (workflow, fingerprint, kind, request, at) VALUES (%s, %s, %s, %s, now())",
                    [workflow, c["fingerprint"], c["kind"], Jsonb(c["request"])],
                )

    def current(self, key: str) -> Any:
        rows = self.query("SELECT val FROM current WHERE key = %s", [key])
        assert len(rows) <= 1, f"{key} has {len(rows)} values in current"
        return rows[0][0] if rows else ABSENT

    def rolled_back(self, run_id: str) -> bool:
        return bool(self.query("SELECT 1 FROM rollback WHERE run_id = %s", [run_id]))

    def due(self, *case_ids: str) -> dict[str, str]:
        rows = self.query("SELECT case_id, reason FROM due WHERE case_id = ANY(%s::text[])", [list(case_ids)])
        return {c: r for c, r in rows}

    def due_steps(self, *case_ids: str) -> dict[tuple[str, str], str]:
        rows = self.query("SELECT case_id, step, reason FROM due WHERE case_id = ANY(%s::text[])", [list(case_ids)])
        return {(c, st): r for c, st, r in rows}

    def wait_for(self, check: Callable[[], Any], timeout: float = 20.0, interval: float = 0.1) -> Any:
        """Polls until check() is truthy. Views reflect writes after the write's
        timestamp closes, and temporal filters after mz_now() passes."""
        deadline = time.monotonic() + timeout
        while True:
            value = check()
            if value:
                return value
            if time.monotonic() > deadline:
                raise AssertionError(f"timed out after {timeout}s waiting for {check}")
            time.sleep(interval)


@contextmanager
def fresh_engine(sql: str | None = None) -> Iterator[Engine]:
    db = f"wf_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {db}")
    try:
        with psycopg.connect(_url_for(db), autocommit=True) as conn:
            for stmt in statements(schema_sql() if sql is None else sql):
                try:
                    conn.execute(stmt)
                except psycopg.Error as e:
                    raise RuntimeError(f"failed: {e}\n---\n{stmt[:400]}") from e
            yield Engine(conn, db)
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(f"DROP DATABASE IF EXISTS {db} CASCADE")


@contextmanager
def fresh_deployed(manifests: list, setup_sql: str = "", schema: str = "agents") -> Iterator[Engine]:
    """A fresh database with user relations from `setup_sql` and the generated engine deployed."""
    from mz_agents.runtime.deploy import deploy
    from mz_agents.runtime.schema import EngineSchema

    db = f"wf_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {db}")
    try:
        with psycopg.connect(_url_for(db), autocommit=True) as conn:
            for stmt in statements(setup_sql):
                conn.execute(stmt)
            deploy(conn, EngineSchema.from_manifests(manifests), schema)
            yield Engine(conn, db, schema)
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(f"DROP DATABASE IF EXISTS {db} CASCADE")
