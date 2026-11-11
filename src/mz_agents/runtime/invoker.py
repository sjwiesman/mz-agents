"""Running a due case: the round loop against the endpoint, then recording the run.

One invocation holds one read transaction for all its rounds, so every value it sends was read at one
`read_at`. Materialize does not let reads and writes share a transaction, so the run is recorded afterwards
in a separate write transaction. If an input changed in between, the recorded run is already rolled back and
the case is simply due again.
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import psycopg

from mz_agents.protocol import wire
from mz_agents.protocol import PROTOCOL_VERSION, InvokeRequest, InvokeResponse, Snapshot, verify_invoke
from mz_agents.protocol.keys import events_since_source, input_key, row_key, version_key
from mz_agents.protocol.models import WorkflowDecl
from mz_agents.runtime.db import Database, Pool, logical_now
from mz_agents.runtime.endpoints import EndpointClient, Registry
from mz_agents.runtime.models import Model

log = logging.getLogger("mz_agents.runtime")

TIMER = "timer:"  # The seal scope prefix of a deadline, followed by its timed read key.


class ProtocolViolation(Exception):
    """The endpoint's response failed verification. Nothing is recorded."""


@dataclass
class _Snapshot:
    """The keys fetched so far at one `read_at`. Values are kept as text so recorded reads compare exactly."""

    text: dict[str, str] = field(default_factory=dict)  # key -> val::text, exactly as `current` holds it
    absent: set[str] = field(default_factory=set)

    def knows(self, key: str) -> bool:
        return key in self.text or key in self.absent

    def wire(self) -> Snapshot:
        return Snapshot(values={k: wire.loads(v) for k, v in self.text.items()}, absent=sorted(self.absent))


async def current_text(conn: psycopg.AsyncConnection, keys: list[str]) -> dict[str, str]:
    """The present values of `keys` in `current`, as text. An `events_since:` key that no run has read
    yet is not in `current`, so it is sliced from its `events:` key, as `current` will hold it once a run
    reads it."""
    found: dict[str, str] = {}
    cur = await conn.execute("SELECT key, val::text FROM current WHERE key = ANY(%s::text[])", [keys])
    for k, v in await cur.fetchall():
        if v is not None:
            found[k] = v
    tails = {k: events_since_source(k) for k in keys if k not in found and k.startswith("events_since:")}
    if tails:
        cur = await conn.execute("SELECT key, val::text FROM current WHERE key = ANY(%s::text[])",
                                 [sorted({source for source, _ in tails.values()})])
        events = {k: wire.loads(v) for k, v in await cur.fetchall() if v is not None}
        for k, (source, start) in tails.items():
            rest = events.get(source, [])[start:]
            if rest:
                found[k] = wire.dumps(rest)
    return found


def input_keys(wf: WorkflowDecl, case_id: str) -> list[str]:
    """The keys a body's input is read from: the case relation's columns for a workflow with `cases`, else the
    case's `input:` key."""
    if wf.cases is not None:
        return [row_key(wf.cases.relation, case_id, c) for c in wf.cases.columns]
    return [input_key(wf.name, case_id)]


class Invoker:
    """Runs due cases against their endpoints and records the runs.

    `max_rounds` bounds the `needs` rounds of one read transaction, and `max_hold` (seconds) bounds how long
    one is held open. Hitting either restarts at a fresh `read_at`, keeping every key learned so far, for as
    long as each transaction learns a key the invocation did not know. `max_keys` bounds the distinct keys
    one invocation may learn. `owner` names this runtime on the timer seals it writes."""

    def __init__(self, db: Database, pool: Pool, registry: Registry, models: dict[str, Model], *,
                 max_rounds: int = 8, max_hold: float = 5.0, max_keys: int = 10_000, owner: str = "") -> None:
        self.db = db
        self.owner = owner
        self.pool = pool
        self.registry = registry
        self.models = models
        self.max_rounds = max_rounds
        self.max_hold = max_hold
        self.max_keys = max_keys

    async def handle(self, row: tuple) -> None:
        workflow, case_id, reason = row
        async with self.pool.connection() as conn:
            await self.invoke(conn, workflow, case_id, reason)

    async def _fetch(self, conn: psycopg.AsyncConnection, snap: _Snapshot, keys: list[str]) -> None:
        """Adds the keys `snap` does not know yet, as present or absent."""
        keys = [k for k in dict.fromkeys(keys) if not snap.knows(k)]
        if not keys:
            return
        found = await current_text(conn, keys)
        for k in keys:
            if k in found and found[k] is not None:
                snap.text[k] = found[k]
            else:
                snap.absent.add(k)

    async def invoke(self, conn: psycopg.AsyncConnection, workflow: str, case_id: str, reason: str) -> None:
        """Runs one case to a recorded run.

        The warm snapshot holds the case's input keys, every key the previous run of the case read
        and the case's `version:` key, which picks the endpoint and is recorded as a read, so a rollout that
        assigns the case another version rolls the run back. The case's timer seals are
        passed as `timers`, so a re-run cannot move a deadline an earlier run fixed, even after a run that
        never reached it. A transaction that runs out of rounds or time restarts at a fresh `read_at` with
        every key learned so far. Raises ProtocolViolation when the response fails verification,
        RuntimeError when a transaction learns no new key or the invocation learns more than `max_keys`, and
        lets endpoint and database errors propagate. Nothing is recorded in any of those cases."""
        wf = self.registry.workflow(workflow)
        learned: dict[str, None] = {}  # Every key the endpoint asked for, in order.
        while True:
            async with conn.transaction():
                read_at = await self.db.now(conn)
                cur = await conn.execute(
                    "SELECT run_id, version FROM runs WHERE workflow = %s AND case_id = %s "
                    "ORDER BY version DESC, run_id DESC LIMIT 1", [workflow, case_id])
                prev = await cur.fetchone()
                prev_reads: list[str] = []
                prev_ready: dict[str, int] = {}
                if prev is not None:
                    cur = await conn.execute(
                        "SELECT kind, key, ref, ready_at::text FROM intents WHERE run_id = %s", [prev[0]])
                    for kind, key, ref, ready_at in await cur.fetchall():
                        if kind == "read":
                            prev_reads.append(key)
                        elif kind == "effect" and ready_at is not None:
                            prev_ready[ref] = int(ready_at)
                cur = await conn.execute(
                    "SELECT scope, fire_at::text FROM seal_state "
                    "WHERE workflow = %s AND case_id = %s AND scope LIKE 'timer:%%'", [workflow, case_id])
                timers = {scope.removeprefix(TIMER): int(fire_at) for scope, fire_at in await cur.fetchall()}
                version = (prev[1] if prev else 0) + 1

                snap = _Snapshot()
                vkey = version_key(workflow, case_id)
                await self._fetch(conn, snap, [*input_keys(wf, case_id), *prev_reads, *learned, vkey])
                assigned = wire.loads(snap.text[vkey]) if vkey in snap.text else None
                endpoint = self.registry.endpoint_for(workflow, assigned)

                invocation_id = str(uuid.uuid4())
                started = time.monotonic()
                res: InvokeResponse | None = None
                progressed = False
                for rnd in range(1, self.max_rounds + 1):
                    req = InvokeRequest(
                        protocol=PROTOCOL_VERSION, invocation_id=invocation_id, round=rnd,
                        code_version=endpoint.manifest.code_version, workflow=workflow, case_id=case_id,
                        reason=reason, read_at=read_at, snapshot=snap.wire(), timers=timers,
                        models={m.alias: m.version for m in self.models.values()},
                    )
                    res = await endpoint.invoke(req)
                    if res.status != "needs":
                        break
                    fresh = [k for k in res.missing if k not in learned]
                    learned.update(dict.fromkeys(fresh))
                    progressed = progressed or bool(fresh)
                    if len(learned) > self.max_keys:
                        raise RuntimeError(f"{workflow}/{case_id}: read more than {self.max_keys} keys")
                    if time.monotonic() - started > self.max_hold:
                        break
                    await self._fetch(conn, snap, res.missing)
                if res is None or res.status == "needs":
                    if not progressed:
                        raise RuntimeError(f"{workflow}/{case_id}: a read transaction learned no new key")
                    log.info("%s/%s: restarting at a fresh read_at after %d rounds", workflow, case_id, rnd)
                    continue

                existing: dict[str, Any] = {}
                asked = [c.fingerprint for c in res.calls] + [a.fingerprint for a in res.approvals]
                if asked:
                    cur = await conn.execute(
                        "SELECT DISTINCT ON (fingerprint) fingerprint, request::text FROM requests "
                        "WHERE fingerprint = ANY(%s::text[]) ORDER BY fingerprint, at DESC", [asked])
                    existing = {fp: wire.loads(request) for fp, request in await cur.fetchall()}

            problems = verify_invoke(endpoint.manifest, req, res)
            if problems:
                raise ProtocolViolation(f"{workflow}/{case_id}: {problems}")
            await self._record(conn, endpoint, req, res, snap, version, prev_ready, existing, timers, [vkey])
            for entry in res.logs:
                log.log(logging.getLevelName(entry.level.upper()), "%s/%s: %s %s", workflow, case_id,
                        entry.msg, entry.fields)
            return

    async def _record(self, conn: psycopg.AsyncConnection, endpoint: EndpointClient, req: InvokeRequest,
                      res: InvokeResponse, snap: _Snapshot, version: int, prev_ready: dict[str, int],
                      existing: dict[str, Any], timers: dict[str, int], extra_reads: list[str] = ()) -> None:
        """Writes the run, its intents (the steps and iterations that ended in it among them), logs, moved
        deadlines and new requests in one transaction, stamped with the logical time read just before it. `existing`
        maps each request fingerprint already recorded to its newest request. A model or tool request is
        written once. A person's request is written again when what the reviewer is shown changes."""
        manifest = endpoint.manifest
        run_id = uuid.uuid4().hex
        rows: list[tuple] = []
        for r in res.reads:
            rows.append(("read", r.key, snap.text.get(r.key), r.ref, r.fire_at, None, r.scope))
        # Reads the runtime made on the run's behalf, such as its code version assignment, so a change to them
        # rolls the run back too.
        for key in extra_reads:
            if all(r.key != key for r in res.reads):
                rows.append(("read", key, snap.text.get(key), None, None, None, None))
        for e in res.effects:
            settle = manifest.action(e.action).settle_ms
            # The settle window runs from the first of an unbroken series of runs emitting this effect.
            ready_at = prev_ready.get(e.effect_id, req.read_at + settle)
            val = wire.dumps({"action": e.action, "key": e.key, "args": e.args, "issue": e.issue,
                              "value": e.value, "compensates": e.compensates})
            rows.append(("effect", f"effect:{e.effect_id}", val, e.effect_id, None, ready_at, e.scope))
        for c in res.children:
            val = wire.dumps({"workflow": c.workflow, "case_id": c.case_id, "input": c.input})
            rows.append(("child", f"child:{c.workflow}/{c.case_id}", val, None, None, None, c.scope))
        for d in res.scopes_done:
            val = wire.dumps({"output": d.output, "input": d.input})
            rows.append(("scope", f"scope:{d.scope}", val, None, None, None, d.scope))

        new_requests: list[tuple[str, str, Any]] = []
        for c in res.calls:
            if c.fingerprint not in existing:
                keyed = {} if c.key is None else {"key": c.key, "digest": c.digest}
                scoped = {} if c.scope is None else {"scope": c.scope}
                new_requests.append((c.fingerprint, c.kind,
                                     {"case": req.case_id, **scoped, **c.request.model_dump(), **keyed}))
        for a in res.approvals:
            request = {"case": req.case_id, "name": a.name, "queue": a.queue, "show": a.show,
                       "material": a.material, **({} if a.scope is None else {"scope": a.scope})}
            if existing.get(a.fingerprint) != request:
                new_requests.append((a.fingerprint, "person", request))
        at = str(await logical_now(conn))
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO runs (run_id, workflow, case_id, version, status, finished, output, error, reason,"
                " suspended_on, read_at, at, code_version) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s,"
                " %s::jsonb, %s::text::mz_timestamp, %s::text::mz_timestamp, %s)",
                [run_id, req.workflow, req.case_id, version, res.status, res.finished,
                 None if res.status != "done" else wire.dumps(res.output),
                 None if res.error is None else f"{res.error.type}: {res.error.message}", req.reason,
                 wire.dumps(res.suspended_on) if res.suspended_on else None,
                 str(req.read_at), at, req.code_version],
            )
            if rows:
                values = ", ".join(["(%s, %s, %s, %s::jsonb, %s, %s::text::mz_timestamp, %s::text::mz_timestamp, %s)"]
                                   * len(rows))
                params: list[Any] = []
                for kind, key, val, ref, fire_at, ready_at, scope in rows:
                    params += [run_id, kind, key, val, ref, None if fire_at is None else str(fire_at),
                               None if ready_at is None else str(ready_at), scope]
                await conn.execute("INSERT INTO intents (run_id, kind, key, val, ref, fire_at, ready_at, scope) "
                                   f"VALUES {values}", params)
            if res.logs:
                values = ", ".join(["(%s, %s, %s, %s, %s, %s::jsonb, %s::text::mz_timestamp)"] * len(res.logs))
                params = []
                for entry in res.logs:
                    params += [run_id, req.workflow, req.case_id, entry.level, entry.msg,
                               wire.dumps(entry.fields), at]
                await conn.execute(f"INSERT INTO logs (run_id, workflow, case_id, level, msg, fields, at) "
                                   f"VALUES {values}", params)
            # A deadline is fixed when a run first records it. `sleep_until` computes its own, so a run that
            # records a different one replaces it.
            moved = [r for r in res.reads if r.fire_at is not None and timers.get(r.key) != r.fire_at]
            if moved:
                values = ", ".join(["(%s, %s, %s, %s, 'sealed', %s, %s::text::mz_timestamp, %s::text::mz_timestamp)"]
                                   * len(moved))
                params = []
                for r in moved:
                    params += [req.workflow, req.case_id, TIMER + r.key, run_id, self.owner, str(r.fire_at), at]
                await conn.execute(f"INSERT INTO seals (workflow, case_id, scope, run_id, state, owner, fire_at, at) "
                                   f"VALUES {values}", params)
            if new_requests:
                values = ", ".join(["(%s, %s, %s, %s::jsonb, %s::text::mz_timestamp, %s)"] * len(new_requests))
                params = []
                for fp, kind, request in new_requests:
                    params += [req.workflow, fp, kind, wire.dumps(request), at, req.code_version]
                await conn.execute(f"INSERT INTO requests (workflow, fingerprint, kind, request, at, code_version) "
                                   f"VALUES {values}", params)
        log.debug("%s/%s v%d: %s", req.workflow, req.case_id, version, res.status)
