"""Simulation: test workflows with real engine semantics.

    sim = Simulation(wf, fraud_review, actions=[refund, send_email], tools=[track])
    sim.table(orders).insert({"order_id": "o-1", "total_cents": 40000, "tracking_no": "T-1"})
    sim.model.on(Remedy, Remedy(kind="refund", amount_cents=30000, rationale="damaged"))
    sim.cases(wf).insert({"case_id": "case-1", ...})
    sim.settle()
    assert len(sim.queue("refunds")) == 1

A Simulation runs the real engine on Materialize (a scratch database per
Simulation) and the real runtime, with the workflows served in-process and
models, tools and actions scripted. Unlike an in-memory model of the engine, it
cannot drift from production semantics.

Time is compressed instead of faked: Materialize's clock cannot be stopped, so
every duration the SDK uses (settle windows, sleeps, timeouts, fresh_for, budget
windows) is multiplied by `time_scale` (default 1/600: ten minutes take one
second). `advance(by)` waits for the scaled duration, then settles.

World relations are created from the workflows' declarations: the key column as
text, every other column as jsonb.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import re
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from datetime import timedelta
from typing import Any

import httpx
import psycopg
from psycopg.types.json import Jsonb

from mz_agents.protocol import ModelCallRequest
from mz_agents.runtime.db import exact_json
from mz_agents.runtime.deploy import deploy
from mz_agents.runtime.endpoints import EndpointClient
from mz_agents.runtime.models import Model, prompt_text
from mz_agents.runtime.runtime import Runtime, RuntimeConfig
from mz_agents.runtime.schema import EngineSchema
from mz_agents.runtime.sqltext import ident, relation
from mz_agents.sdk import Action, Endpoint, PermanentError, Tool, UnknownOutcome, View, Workflow
from mz_agents.sdk.jsonable import json_schema, row_id_text, to_json
from mz_agents.sdk.timescale import scaled

DEFAULT_URL = "postgresql://materialize@localhost:16875/materialize"


def _url_for(url: str, db: str) -> str:
    return re.sub(r"/[^/?]*(\?|$)", f"/{db}\\1", url, count=1)


class _Table:
    def __init__(self, sim: Simulation, view: View) -> None:
        self.sim, self.view = sim, view

    def insert(self, row: Any) -> None:
        data = to_json(row)
        cols = [c for c in data if c == self.view.key or c in self.view.columns]
        vals = [row_id_text(data[c]) if c == self.view.key else Jsonb(data[c]) for c in cols]
        self.sim._sql(f"INSERT INTO {relation(self.view.relation)} ({', '.join(ident(c) for c in cols)}) "
                      f"VALUES ({', '.join(['%s'] * len(cols))})", vals)

    def update(self, key: Any, **fields: Any) -> None:
        sets = ", ".join(f"{ident(c)} = %s" for c in fields)
        params = [Jsonb(to_json(v)) for v in fields.values()]
        where = "" if self.view.key is None else f" WHERE {ident(self.view.key)} = %s"
        if self.view.key is not None:
            params.append(row_id_text(key))
        self.sim._sql(f"UPDATE {relation(self.view.relation)} SET {sets}{where}", params)

    def delete(self, key: Any) -> None:
        if self.view.key is None:
            self.sim._sql(f"DELETE FROM {relation(self.view.relation)}")
        else:
            self.sim._sql(f"DELETE FROM {relation(self.view.relation)} WHERE {ident(self.view.key)} = %s",
                          [row_id_text(key)])


class _Models:
    """Scripted model answers, matched by the call's output type."""

    def __init__(self) -> None:
        self._rules: list[tuple[Any, Any]] = []
        self.requests: list[ModelCallRequest] = []

    def on(self, output: Any, reply: Any) -> None:
        """Answer calls whose `output=` is `output` (use `str` for text calls) with
        `reply`, or with `reply(request)` if it is callable. Later rules win."""
        self._rules.insert(0, (output, reply))

    def calls(self, output: Any = None) -> list[ModelCallRequest]:
        """The requests actually sent (after memoization), optionally for one output type."""
        if output is None:
            return list(self.requests)
        return [r for r in self.requests if self._matches(output, r)]

    @staticmethod
    def _matches(output: Any, r: ModelCallRequest) -> bool:
        if output is str:
            return r.output_schema is None
        return r.output_schema == (json_schema(output) or None)

    async def complete(self, request: ModelCallRequest) -> Any:
        self.requests.append(request)
        for output, reply in self._rules:
            if self._matches(output, request):
                answer = reply(request) if callable(reply) and not isinstance(reply, type) else reply
                return to_json(answer)
        raise LookupError(f"no scripted answer for {prompt_text(request)[:80]!r}; add sim.model.on(...)")


class _ToolScript:
    def __init__(self, tool: Tool) -> None:
        self.tool = tool
        self._result: Any = None
        self._error: Exception | None = None
        self.log: list[tuple] = []

    def returns(self, value: Any) -> _ToolScript:
        self._result, self._error = value, None
        return self

    def raises(self, error: Exception) -> _ToolScript:
        self._error = error
        return self

    def calls(self) -> list[tuple]:
        return list(self.log)

    async def _run(self, *args: Any) -> Any:
        self.log.append(args)
        if self._error is not None:
            raise self._error
        return self._result(*args) if callable(self._result) else self._result


class _ActionScript:
    def __init__(self, sim: Simulation, action: Action) -> None:
        self.sim, self.action = sim, action
        self._outcome = "ok"
        self._apply: Callable | None = None
        self.log: list[tuple[Any, str]] = []

    def succeeds(self, apply: Callable[[Any], Any] | None = None) -> _ActionScript:
        """Each call succeeds. `apply(args)` writes the effect's consequence into the
        world (for example with sim.table(...)), which is how a confirmed check
        or a CDC-driven read sees it."""
        self._outcome, self._apply = "ok", apply
        return self

    def fails(self, *, permanent: bool = True) -> _ActionScript:
        self._outcome = "permanent" if permanent else "retryable"
        return self

    def unknown(self) -> _ActionScript:
        self._outcome = "unknown"
        return self

    def calls(self) -> list[Any]:
        """Every attempt the target received, retries included."""
        return [a for a, _ in self.log]

    def applied(self) -> list[Any]:
        """What the target actually did: successful calls, one per idempotency key."""
        seen: dict[str, Any] = {}
        for args, key in self.log:
            seen.setdefault(key, args)
        return list(seen.values()) if self._outcome == "ok" else []

    async def _run(self, args: Any, idempotency_key: str) -> None:
        self.log.append((args, idempotency_key))
        if self._outcome == "permanent":
            raise PermanentError("scripted failure")
        if self._outcome == "retryable":
            raise RuntimeError("scripted transient failure")
        if self._outcome == "unknown":
            raise UnknownOutcome("scripted unknown outcome")
        if self._apply is not None:
            result = self._apply(args)
            if inspect.isawaitable(result):
                await result


class Simulation:
    def __init__(self, *workflows: Workflow, actions: Sequence[Action] = (), tools: Sequence[Tool] = (),
                 url: str | None = None, time_scale: float = 1 / 600, model_aliases: Sequence[str] = ("default",)
                 ) -> None:
        import os

        self.time_scale = time_scale
        self._lock = threading.Lock()
        self.model = _Models()
        self._tools = {t.name: _ToolScript(t) for t in tools}
        self._actions = {a.name: _ActionScript(self, a) for a in actions}

        # Serve copies of the tools and actions whose bodies are the scripts.
        tool_copies, action_copies = [], []
        for t in tools:
            c = copy.copy(t)
            c.fn = self._tools[t.name]._run
            tool_copies.append(c)
        for a in actions:
            c = copy.copy(a)
            c.fn = self._actions[a.name]._run
            action_copies.append(c)
        with scaled(time_scale):
            self.endpoint = Endpoint(list(workflows), actions=action_copies, tools=tool_copies, code_version="sim")
            manifest = self.endpoint.manifest()

        base = url or os.environ.get("MZ_URL", DEFAULT_URL)
        self.db = f"sim_{uuid.uuid4().hex[:10]}"
        with psycopg.connect(base, autocommit=True) as admin:
            admin.execute(f"CREATE DATABASE {self.db}")
        self._base = base
        self.url = _url_for(base, self.db)
        self.conn = psycopg.connect(self.url, autocommit=True)
        exact_json(self.conn)
        self._create_world(workflows)
        deploy(self.conn, EngineSchema.from_manifests([manifest]))
        self.conn.execute("SET search_path = agents, public")

        self._views = {v.relation: v for w in workflows for v in w.views}
        for w in workflows:
            if w.case_source is not None:
                self._views[w.case_source.relation] = View(w.case_source.relation, w.case_source.key,
                                                           w.case_columns())
        self._workflows = {w.name: w for w in workflows}

        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        self.runtime = Runtime(RuntimeConfig(
            url=self.url, maintenance_every=None,
            endpoints=[EndpointClient("http://sim", transport=httpx.ASGITransport(app=self.endpoint.app()))],
            models=[Model(alias, "sim", self.model) for alias in model_aliases],
        ))
        self._task: asyncio.Task = asyncio.run_coroutine_threadsafe(self._spawn(), self._loop).result()
        deadline = time.monotonic() + 30
        while not self.runtime.started.is_set():
            self._raise_if_dead()
            if time.monotonic() > deadline:
                raise TimeoutError("the runtime did not start")
            time.sleep(0.05)

    async def _spawn(self) -> asyncio.Task:
        return asyncio.create_task(self._run_scaled())

    def _raise_if_dead(self) -> None:
        if self._task.done() and not self._task.cancelled() and self._task.exception() is not None:
            raise self._task.exception()

    async def _stop(self) -> None:
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)

    async def _run_scaled(self) -> None:
        with scaled(self.time_scale):
            await self.runtime.run()

    # -- setup -------------------------------------------------------------------

    def _create_world(self, workflows: Sequence[Workflow]) -> None:
        tables: dict[str, tuple[str | None, list[str]]] = {}
        for w in workflows:
            views = list(w.views)
            if w.case_source is not None:
                views.append(View(w.case_source.relation, w.case_source.key, w.case_columns()))
            for v in views:
                key, cols = tables.get(v.relation, (v.key, []))
                tables[v.relation] = (key, cols + [c for c in v.columns if c not in cols and c != key])
        for name, (key, cols) in tables.items():
            if "." in name:
                self.conn.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(name.split('.')[0])}")
            defs = ([f"{ident(key)} text"] if key else []) + [f"{ident(c)} jsonb" for c in cols]
            self.conn.execute(f"CREATE TABLE {relation(name)} ({', '.join(defs)})")

    def _sql(self, stmt: str, params: Sequence[Any] | None = None) -> None:
        with self._lock:
            self.conn.execute(stmt, params)

    def _query(self, stmt: str, params: Sequence[Any] | None = None) -> list[tuple]:
        with self._lock:
            return self.conn.execute(stmt, params).fetchall()

    # -- the world ------------------------------------------------------------------

    def table(self, view: View) -> _Table:
        return _Table(self, self._views[view.relation])

    def cases(self, workflow: Workflow) -> _Table:
        src = workflow.case_source
        return _Table(self, View(src.relation, src.key, workflow.case_columns()))

    def start(self, workflow: Workflow, case_id: str, input: Any = None) -> None:
        if not case_id:
            raise ValueError("case_id must be non-empty: it is a component of every key of the case")
        self._sql("INSERT INTO started VALUES (%s, %s, %s, now())",
                  [workflow.name, case_id, None if input is None else Jsonb(to_json(input))])

    def send(self, workflow: Workflow, case_id: str, name: str, payload: Any = None) -> None:
        self._sql("INSERT INTO events VALUES (%s, %s, %s, %s, now())",
                  [workflow.name, case_id, name, Jsonb(to_json(payload))])

    def tool(self, tool: Tool) -> _ToolScript:
        return self._tools[tool.name]

    def action(self, action: Action) -> _ActionScript:
        return self._actions[action.name]

    # -- time -------------------------------------------------------------------------

    def settle(self, timeout: float = 30.0) -> None:
        """Runs until nothing is due, open, eligible or in flight. Effects still in
        their settle window, and timers not yet due, wait for advance().

        Each check first takes a logical time after every write committed so far
        and waits until every subscription has passed it, so a check never misses
        work the subscriptions have not yet seen. Two quiet checks in a row settle.
        """
        deadline = time.monotonic() + timeout
        quiet = 0
        while quiet < 2:
            self._raise_if_dead()
            if time.monotonic() > deadline:
                raise TimeoutError("the simulation did not settle")
            t = self._now()
            while not asyncio.run_coroutine_threadsafe(self._caught_up(t), self._loop).result():
                self._raise_if_dead()
                if time.monotonic() > deadline:
                    raise TimeoutError("the runtime's subscriptions did not catch up")
                time.sleep(0.02)
            busy = asyncio.run_coroutine_threadsafe(self._busy(), self._loop).result()
            quiet = 0 if busy else quiet + 1
            time.sleep(0.05)

    def _now(self) -> int:
        return int(self._query(
            "SELECT mz_now()::text::bigint FROM (SELECT 1 FROM runs LIMIT 0) RIGHT JOIN (SELECT 1) ON true")[0][0])

    async def _caught_up(self, t: int) -> bool:
        return all(w.frontier > t for w in self.runtime.watchers)

    async def _busy(self) -> bool:
        return self.runtime.busy()

    def advance(self, by: timedelta) -> None:
        """Lets `by` of (scaled) time pass, then settles."""
        target = time.time() + by.total_seconds() * self.time_scale
        while self._now() < target * 1000:
            time.sleep(0.05)
        self.settle()

    # -- inspection ----------------------------------------------------------------------

    def case(self, workflow: Workflow, case_id: str) -> dict:
        """{status, output, error}: status is done, failed or pending."""
        rows = self._query("SELECT status, output, error FROM case_results WHERE workflow = %s AND case_id = %s",
                           [workflow.name, case_id])
        if rows:
            return {"status": rows[0][0], "output": rows[0][1], "error": rows[0][2]}
        return {"status": "pending", "output": None, "error": None}

    def output(self, workflow: Workflow, case_id: str, step: str) -> Any:
        rows = self._query("SELECT output FROM latest WHERE workflow = %s AND case_id = %s AND step = %s "
                           "AND status = 'done'", [workflow.name, case_id, step])
        return rows[0][0] if rows else None

    def queue(self, name: str) -> list[dict]:
        rows = self._query("SELECT workflow, case_id, step, name, fingerprint, show, material FROM approvals "
                           "WHERE queue = %s ORDER BY case_id", [name])
        keys = ("workflow", "case_id", "step", "name", "fingerprint", "show", "material")
        return [dict(zip(keys, r)) for r in rows]

    def respond(self, approval: dict, outcome: str, *, approver: str = "sim", note: str | None = None,
                edited: Any = None) -> None:
        self._sql("INSERT INTO approval_responses (fingerprint, outcome, note, approver, edited, at) "
                  "VALUES (%s, %s, %s, %s, %s, now())",
                  [approval["fingerprint"], outcome, note, approver, Jsonb(to_json(edited))])

    def effects(self, action: Action) -> list[dict]:
        """Every effect of `action` ever declared, with its status: emitted (wanted,
        not yet admitted), dropped (no longer wanted, never admitted), or its outbox
        state (admitted, attempting, executed, confirmed, failed, unknown)."""
        rows = self._query("""
            SELECT e.effect_id, e.args,
                   coalesce(s.state, CASE WHEN v.effect_id IS NOT NULL THEN 'emitted' ELSE 'dropped' END)
            FROM (SELECT DISTINCT ref AS effect_id, val -> 'args' AS args FROM intents
                  WHERE kind = 'effect' AND val ->> 'action' = %s) e
            LEFT JOIN effect_state s ON s.effect_id = e.effect_id AND s.state <> 'released'
            LEFT JOIN versions v ON v.effect_id = e.effect_id
            ORDER BY e.effect_id""", [action.name])
        return [{"effect_id": r[0], "args": r[1], "status": r[2]} for r in rows]

    def close(self) -> None:
        # Let the runtime shut down (and close its connections) before stopping the loop.
        asyncio.run_coroutine_threadsafe(self._stop(), self._loop).result(timeout=30)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5)
        self.conn.close()
        with psycopg.connect(self._base, autocommit=True) as admin:
            admin.execute(f"DROP DATABASE IF EXISTS {self.db} CASCADE")

    def __enter__(self) -> Simulation:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
