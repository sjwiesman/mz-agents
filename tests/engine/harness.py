"""The shipped engine deployed into a throwaway Materialize database, for engine tests.

Tests write runs, intents, results and outbox rows by hand, the way the runtime
does, and read the views. The blender scenario below (tables, manifest and
helpers) is shared by every engine test module.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
import uuid
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from mz_workflows.protocol import Manifest, budget_part
from mz_workflows.protocol.keys import row_key
from mz_workflows.protocol.v2 import codec, pb
from mz_workflows.runtime.db import Database, Pool
from mz_workflows.runtime.deploy import deploy
from mz_workflows.runtime.dispatch import Dispatcher, Kind
from mz_workflows.runtime.effects import Effects, _effect
from mz_workflows.runtime.events import EventPublisher
from mz_workflows.runtime.local import stub
from mz_workflows.runtime.registry import Registry
from mz_workflows.runtime.sealer import Sealer
from mz_workflows.runtime.sqltext import statements, trusted
from tests.conftest import MZ_URL
from tests.protocol.fixtures import OUT as FIXTURES


class _Absent:
    def __repr__(self) -> str:
        return "ABSENT"


ABSENT = _Absent()  # A read of a key with no value: SQL NULL in intents.val.


def _url_for(db: str) -> str:
    return re.sub(r"/[^/?]*(\?|$)", f"/{db}\\1", MZ_URL, count=1)


class Engine:
    """A connection to a fresh database holding the deployed engine."""

    def __init__(self, conn: psycopg.Connection, db: str, schema: str) -> None:
        self.conn = conn
        self.db = db
        self.schema = schema
        self.url = _url_for(db)

    def connect(self, autocommit: bool = True) -> psycopg.Connection:
        """Another connection to the same database, with the engine schema on its search path."""
        conn = psycopg.connect(self.url, autocommit=True)
        conn.execute(trusted(f"SET search_path = {self.schema}"))
        conn.autocommit = autocommit
        return conn

    def execute(self, sql: str, params: Any = None) -> None:
        self.conn.execute(trusted(sql), params)

    def query(self, sql: str, params: Any = None) -> list[tuple]:
        return self.conn.execute(trusted(sql), params).fetchall()

    def now(self) -> int:
        """mz_now() as epoch ms, from a read that touches an engine table (a bare mz_now() runs elsewhere)."""
        return int(
            self.query("SELECT mz_now()::text::bigint FROM (SELECT 1 FROM runs LIMIT 0) RIGHT JOIN (SELECT 1) ON true")[
                0
            ][0]
        )

    def record_run(
        self,
        run_id: str,
        case_id: str,
        *,
        workflow: str = "order_exception",
        version: int = 1,
        status: str = "pending",
        finished: bool = False,
        sealed: bool = False,
        seal_scope: str = "",
        input: Any = None,
        output: Any = None,
        reads: dict[str, Any] | None = None,
        peeks: dict[str, Any] | None = None,
        timed: dict[str, tuple] | None = None,
        effects: list[dict] | None = None,
        children: list[dict] | None = None,
        approvals: list[dict] | None = None,
        scopes: dict[str, str] | None = None,
        scopes_done: list[dict] | None = None,
        sleeps_until: int | None = None,
        at: str = "now()",
        code_version: str | None = None,
    ) -> None:
        """Writes one run and its intents in one transaction, as the runtime does.

        reads:   key -> value seen, ABSENT for a key with no value.
        peeks:   row key -> value seen, for the rows the run only peeked.
        timed:   key -> (fire_at, ref[, value seen]) for after: and race: reads; default absent.
        effects: {effect_id, action, key, args, ready_at[, scope, mode, commit_at_ms, commit_after_ms,
                 compensates]}
        children:{workflow, case_id, input[, scope]}
        scopes:  read key -> the step or iteration it was read in.
        scopes_done: {scope, output, input} for each step or iteration that ended in the run.
        sleeps_until: the deadline of a timed wait (pending only), as the SDK computes it.
        at:      a SQL expression for runs.at.
        code_version: the code version that ran it.
        sealed:  also seal the case with this run's output and `input`, as the runtime's Sealer does once the
                 run passes its recheck, with a seal of `seal_scope` ('' for a case seal, else a step or
                 iteration's scope).
        """
        with self.conn.transaction():
            cur = self.conn.cursor()
            cur.execute(
                trusted(
                    "INSERT INTO runs (run_id, workflow, case_id, version, status, finished, output, reason,"
                    f" read_at, at, sleeps_until, code_version) VALUES (%s, %s, %s, %s, %s, %s, %s, 'test', {at},"
                    f" {at}, %s::text::mz_timestamp, %s)"
                ),
                [
                    run_id,
                    workflow,
                    case_id,
                    version,
                    status,
                    finished,
                    None if output is None else Jsonb(output),
                    None if sleeps_until is None else str(sleeps_until),
                    code_version,
                ],
            )
            # The runtime records what the run declares in `declared` with the run.
            for e in effects or []:
                cur.execute(
                    "INSERT INTO declared (workflow, case_id, kind, ref) VALUES (%s, %s, 'effect', %s)",
                    [workflow, case_id, e["effect_id"]],
                )
            for c in children or []:
                cur.execute(
                    "INSERT INTO declared (workflow, case_id, kind, ref) VALUES (%s, %s, 'child', %s)",
                    [workflow, case_id, f"{c['workflow']}/{c['case_id']}"],
                )
            for a in approvals or []:
                request = {
                    "case": case_id,
                    "name": a["name"],
                    "queue": a["queue"],
                    "show": a["show"],
                    "material": a["material"],
                }
                cur.execute(
                    trusted(
                        "INSERT INTO requests (workflow, fingerprint, kind, request, at)"
                        f" VALUES (%s, %s, 'person', %s, {at})"
                    ),
                    [workflow, a["fingerprint"], Jsonb(request)],
                )
            rows: list[tuple] = []
            tags = scopes or {}
            for key, val in (reads or {}).items():
                rows.append(("read", key, val, None, None, None, tags.get(key)))
            for key, val in (peeks or {}).items():
                rows.append(("peek", key, val, None, None, None, tags.get(key)))
            for key, (fire_at, ref, *seen) in (timed or {}).items():
                rows.append(("read", key, seen[0] if seen else ABSENT, ref, str(fire_at), None, tags.get(key)))
            for e in effects or []:
                val = {"action": e["action"], "key": e["key"], "args": e["args"], "spend": e.get("spend")}
                if val["spend"] is None:
                    val["spend"] = default_spend(e["action"], e["args"])
                val |= {
                    k: e[k]
                    for k in (
                        "mode",
                        "commit_at_ms",
                        "commit_after_ms",
                        "compensates",
                        "issue",
                        "reissue_of",
                        "obligation",
                        "asked",
                    )
                    if k in e
                }
                rows.append(
                    (
                        "effect",
                        f"effect:{e['effect_id']}",
                        val,
                        e["effect_id"],
                        None,
                        str(e["ready_at"]),
                        e.get("scope"),
                    )
                )
            for c in children or []:
                val = {k: c[k] for k in ("workflow", "case_id", "input")}
                rows.append(("child", f"child:{c['workflow']}/{c['case_id']}", val, None, None, None, c.get("scope")))
            for d in scopes_done or []:
                rows.append(
                    (
                        "scope",
                        f"scope:{d['scope']}",
                        {"output": d["output"], "input": d["input"]},
                        None,
                        None,
                        None,
                        d["scope"],
                    )
                )
            for kind, key, val, ref, fire_at, ready_at, scope in rows:
                cur.execute(
                    "INSERT INTO intents (run_id, kind, key, val, ref, fire_at, ready_at, scope)"
                    " VALUES (%s, %s, %s, %s, %s, %s::text::mz_timestamp, %s::text::mz_timestamp, %s)",
                    [run_id, kind, key, None if val is ABSENT else Jsonb(val), ref, fire_at, ready_at, scope],
                )
            if sealed:
                cur.execute(
                    trusted(
                        "INSERT INTO seals (workflow, case_id, scope, run_id, output, input, state, owner, at)"
                        f" VALUES (%s, %s, %s, %s, %s, %s, 'sealed', 'test', {at})"
                    ),
                    [
                        workflow,
                        case_id,
                        seal_scope,
                        run_id,
                        None if output is None else Jsonb(output),
                        None if input is None else Jsonb(input),
                    ],
                )

    def current(self, key: str) -> Any:
        """The value a run reads for `key`: from `current`, or from `world_rows` for a `row:` key no live run
        reads, as the runtime does."""
        rows = self.query("SELECT val FROM current WHERE key = %s", [key])
        if not rows and key.startswith("row:"):
            rows = self.query("SELECT val FROM world_rows WHERE key = %s", [key])
        assert len(rows) <= 1, f"{key} has {len(rows)} values in current"
        return rows[0][0] if rows else ABSENT

    def due(self, *case_ids: str) -> dict[str, str]:
        """case -> reason for every due case of `case_ids`."""
        rows = self.query("SELECT case_id, reason FROM due WHERE case_id = ANY(%s::text[])", [list(case_ids)])
        return dict(rows)

    def wait_for(self, check: Callable[[], Any], timeout: float = 20.0) -> Any:
        """Polls until check() is truthy, for temporal filters that need mz_now() to pass an instant."""
        deadline = time.monotonic() + timeout
        while not (value := check()):
            if time.monotonic() > deadline:
                raise AssertionError(f"timed out after {timeout}s waiting for {check}")
            time.sleep(0.1)
        return value


@contextmanager
def fresh_deployed(manifests: list[Manifest], setup_sql: str = "", schema: str = "agents") -> Generator[Engine]:
    """A fresh database with user relations from `setup_sql` and the generated engine deployed."""
    db = f"wf_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(trusted(f"CREATE DATABASE {db}"))
    try:
        with psycopg.connect(_url_for(db), autocommit=True) as conn:
            for stmt in statements(setup_sql):
                conn.execute(trusted(stmt))
            deploy(conn, manifests, schema, replace=True)
            yield Engine(conn, db, schema)
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(trusted(f"DROP DATABASE IF EXISTS {db} CASCADE"))


WF = "order_exception"
TICKETS, ORDERS, PAYMENTS, POLICY = (
    "support.open_tickets",
    "support.orders",
    "payments.payment_state",
    "support.refund_policy",
)

SETUP = """
CREATE SCHEMA support;
CREATE SCHEMA payments;
CREATE TABLE support.open_tickets (case_id text, order_id text, customer_id text, channel text, body text);
CREATE TABLE support.orders (order_id text, total_cents int, tracking_no text, shipping_address text);
CREATE TABLE payments.payment_state (order_id text, refunded_cents int, open_chargeback bool);
CREATE TABLE support.refund_policy (policy_id text, auto_limit_cents int);
"""

_SMS = {
    "name": "sms.send",
    "key": ["case_id"],
    "idempotency": {"kind": "not_idempotent"},
    "args_schema": {"properties": {"case_id": {"type": "string"}}},
    "budget": {"rate_count": 1, "rate_ms": 3_600_000},
}


# An action with an undo, for the undo wait.
_HOLD = {
    "name": "hold.place",
    "key": ["case_id"],
    "idempotency": {"kind": "not_idempotent"},
    "args_schema": {"properties": {"case_id": {"type": "string"}}},
    "undo": "hold.lift",
}
_LIFT = {
    "name": "hold.lift",
    "key": ["case_id"],
    "idempotency": {"kind": "not_idempotent"},
    "args_schema": {"properties": {"case_id": {"type": "string"}}},
}


def default_spend(action: str, args: dict) -> list[dict]:
    """What an effect of `action` spends against its budgets in the test manifest, as the SDK records it."""
    decl = next((a for a in manifest().actions if a.name == action), None)
    if decl is None:
        return []
    return [{"budget": b.name, "part": budget_part(b.per, args)} for b in decl.budgets]


def manifest(extra: bool = False) -> Manifest:
    """The blender fixture manifest plus a child-only workflow, a code-started workflow, and a budgeted
    action. `extra` adds a column and a workflow."""
    doc = json.loads((FIXTURES / "00-manifest.json").read_text())["manifest"]
    doc["actions"] += [_SMS, _HOLD, _LIFT]
    wf = doc["workflows"][0]
    wf["uses"]["children"] = ["fraud_review"]
    wf["uses"]["actions"] += ["sms.send", "hold.place"]
    doc["workflows"] += [
        {"name": "fraud_review"},
        {"name": "price_check", "uses": {"actions": ["email.send"]}},
    ]
    if extra:
        doc["views"][0]["columns"].append("shipping_address")
        doc["workflows"].append({"name": "audit_log"})
    return Manifest.model_validate(doc)


def ticket(e: Engine, case: str, order: str, body: str = "broken") -> None:
    """Inserts a ticket row and records its first stay, as the runtime's stay writer does."""
    e.execute("INSERT INTO support.open_tickets VALUES (%s, %s, 'cust-9', 'email', %s)", [case, order, body])
    stay(e, case, 0, "arrive")


def stay(e: Engine, row: str, n: int, event: str, workflow: str = "order_exception") -> None:
    """Records one stay event (arrive, leave or back) of `row`, as the runtime's stay writer does."""
    e.execute(
        "INSERT INTO stays (workflow, row_key, n, event, at) VALUES (%s, %s, %s, %s, now())",
        [workflow, row, n, event],
    )


def payment(e: Engine, order: str, refunded: int = 0, chargeback: bool = False) -> None:
    e.execute("INSERT INTO payments.payment_state VALUES (%s, %s, %s)", [order, refunded, chargeback])


def set_payment(e: Engine, order: str, column: str, value: Any) -> None:
    e.execute(f"UPDATE payments.payment_state SET {column} = %s WHERE order_id = %s", [value, order])


def chargeback_key(order: str) -> str:
    return row_key(PAYMENTS, order, "open_chargeback")


def refunded_key(order: str) -> str:
    return row_key(PAYMENTS, order, "refunded_cents")


def refund(order: str, eid: str, ready_at: int = 0, amount: int = 4000) -> dict:
    """A refund effect. The default ready_at (epoch) means already settled."""
    return {
        "effect_id": eid,
        "action": "payments.refund",
        "key": json.dumps([order]),
        "args": {"order_id": order, "amount_cents": amount},
        "ready_at": ready_at,
    }


def admissible(e: Engine, *eids: str, view: str = "eligible") -> set[str]:
    rows = e.query(f"SELECT effect_id FROM {view} WHERE effect_id = ANY(%s::text[])", [list(eids)])
    return {r[0] for r in rows}


def outbox(
    e: Engine,
    eff: dict,
    state: str,
    at: str = "now()",
    result: Any = None,
    *,
    replaces: str | None = None,
    ended: list[str] | None = None,
) -> None:
    cols = {
        "workflow": eff.get("workflow", WF),
        "effect_id": eff["effect_id"],
        "action": eff["action"],
        "key": eff["key"],
        "args": Jsonb(eff["args"]),
        "state": state,
        "result": None if result is None else Jsonb(result),
        "compensates": eff.get("compensates"),
    }
    if "code_version" in eff:
        cols["code_version"] = eff["code_version"]
    if replaces is not None:
        cols["replaces"] = replaces
    if ended is not None:
        cols["ended"] = Jsonb(ended)
    e.execute(
        f"INSERT INTO outbox ({', '.join(cols)}, at) VALUES ({', '.join(['%s'] * len(cols))}, {at})",
        list(cols.values()),
    )


def eligible_row(e: Engine, eid: str) -> tuple:
    """The row the runtime's `eligible` subscription would hand to Effects.handle."""
    (row,) = e.query(
        "SELECT effect_id, action, key, args::text, workflow, compensates, refuse, code_version FROM eligible"
        " WHERE effect_id = %s",
        [eid],
    )
    return row


@asynccontextmanager
async def serving(
    e: Engine,
    answer: Callable[[str, Any], Any] | None = None,
    *,
    size: int = 4,
    concurrency: int = 32,
    headroom: int = 2,
) -> AsyncGenerator[_Served]:
    """A dispatcher with one scripted worker of the test manifest connected, and a pool on the engine.
    The worker answers each item with what `answer(kind, message)` returns, as `stub` does. By default it
    answers every act with ok and records it in `acts`. `headroom` is the dispatcher's invoke headroom,
    which is also where a connection's invoke limit starts."""
    registry = Registry([manifest()])
    dispatcher = Dispatcher(registry.pool_of, headroom=headroom)
    acts: list[dict] = []

    def ok(kind: str, message: Any) -> Any:
        assert kind == "act", kind
        acts.append(codec.act_request(message).model_dump(mode="json", by_alias=True))
        return pb.ActResult(result=b"null")

    db = Database(e.url, e.schema)
    pool = Pool(db, size=size)
    worker = await stub(dispatcher, manifest(), answer or ok)
    assert worker.connected
    try:
        yield _Served(db, pool, registry, dispatcher, acts, concurrency)
    finally:
        await dispatcher.close()
        await worker.ended()
        await pool.close()


class _Served:
    def __init__(
        self, db: Database, pool: Pool, registry: Registry, dispatcher: Dispatcher, acts: list[dict], concurrency: int
    ) -> None:
        self.db, self.pool, self.registry, self.dispatcher = db, pool, registry, dispatcher
        self.acts, self.concurrency = acts, concurrency

    def effects(self, owner: str) -> Effects:
        return Effects(self.pool, self.registry, self.dispatcher, owner, concurrency=self.concurrency)


def recover(e: Engine, *, concurrency: int = 32) -> list[dict]:
    """Runs Effects.recover, at most `concurrency` effects at once, against a worker that answers every act
    with ok. Returns the acts it received."""

    async def run() -> list[dict]:
        async with serving(e, concurrency=concurrency) as s:
            effects = s.effects("recovering")
            try:
                await effects.recover()
            finally:
                await effects.close()
            return s.acts

    return asyncio.run(run())


def sweep(e: Engine, *stuck: tuple[dict, str]) -> list[dict]:
    """Runs Effects.sweep, then recovers each (effect, state) of `stuck` as a caller that passes it
    regardless of its state would, against a worker that answers every act with ok. Returns the acts it
    received."""

    async def run() -> list[dict]:
        async with serving(e) as s:
            effects = s.effects("sweeping")
            try:
                await effects.sweep()
                for eff, state in stuck:
                    eff = {**eff, "workflow": WF, "compensates": None}
                    if (attempt := await effects._recover_one(eff, state, "gone")) is not None:
                        await effects.executions.run(attempt)
            finally:
                await effects.close()
            return s.acts

    return asyncio.run(run())


def admit(e: Engine, *rows: tuple, owners: tuple[str, ...] = ()) -> list[dict]:
    """Reserves, rechecks and executes `rows` concurrently, as given, against a worker that answers every
    act with ok. Row i is admitted by the runtime `owners[i]`, default one runtime for all. Returns the
    acts it received."""

    async def run() -> list[dict]:
        async with serving(e, size=len(rows)) as s:
            names = owners or ("harness",) * len(rows)
            runtimes = {o: s.effects(o) for o in names}

            async def one(owner: str, row: tuple) -> None:
                eff = _effect(row)
                lease = s.dispatcher.try_lease(manifest().code_version, Kind.ACT)
                assert lease is not None
                first = await runtimes[owner]._admit(eff, lease)
                if first is None:
                    lease.release()
                    return
                attempt = await runtimes[owner]._load(eff)
                assert attempt is not None
                await runtimes[owner].executions.run(attempt, lease)

            try:
                await asyncio.gather(*(one(o, r) for o, r in zip(names, rows, strict=False)))
            finally:
                for r in runtimes.values():
                    await r.close()
            return s.acts

    return asyncio.run(run())


def seal_case(e: Engine, case: str, workflow: str = "order_exception") -> None:
    """Runs the Sealer on every `sealing` row of the case, one after the other, as the runtime's seal queue
    does."""

    async def run() -> None:
        pool = Pool(Database(e.url, e.schema), size=2)
        try:
            await Sealer(pool, "test").handle_case((workflow, case))
        finally:
            await pool.close()

    asyncio.run(run())


def publish(e: Engine, workflow: str, case: str, name: str) -> None:
    """Publishes the sent events of one stream, as the runtime's publish queue does."""

    async def run() -> None:
        pool = Pool(Database(e.url, e.schema), size=2)
        try:
            await EventPublisher(pool).handle((workflow, case, name))
        finally:
            await pool.close()

    asyncio.run(run())
