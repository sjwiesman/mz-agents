"""Running a due case: the round loop against the endpoint, then recording the run.

One invocation holds one read transaction for all its rounds, so every value it sends was read at one
`read_at`. Materialize does not let reads and writes share a transaction, so the run is recorded afterwards
in a separate write transaction. If an input changed in between, the recorded run is already rolled back and
the case is simply due again.

A run that waits only on observations it made for the first time is answered inline: the invoker
records the run and its requests, answers the calls through the `Caller`, which records their results as it
would for an `open_calls` row, and runs the case again at a fresh `read_at` without waiting for `due`.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, LiteralString

import psycopg

from mz_workflows.protocol import PROTOCOL_VERSION, InvokeRequest, InvokeResponse, Snapshot, verify_invoke, wire
from mz_workflows.protocol.held import holds, moved
from mz_workflows.protocol.keys import events_since_source, input_key, result_key, row_key, version_key
from mz_workflows.protocol.models import Call, Held, WorkflowDecl
from mz_workflows.runtime.caller import Caller
from mz_workflows.runtime.db import Database, Pool, logical_now
from mz_workflows.runtime.endpoints import EndpointClient, Registry
from mz_workflows.tracing import span

log = logging.getLogger("mz_workflows.runtime")

TIMER = "timer:"  # The seal scope prefix of a deadline, followed by its timed read key.
CONTINUED_MEMORY = 4096  # Cases run inline again remembered, so a stale `due` row for one is checked first.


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


LOOKUP_CHUNK = 1000  # Values in one `IN` list.


async def lookup(
    conn: psycopg.AsyncConnection, select: LiteralString, column: LiteralString, values: list[str]
) -> list[tuple]:
    """The rows of `select` whose `column` is one of `values`. A literal `IN` list is an index lookup
    where `= ANY(array)` would build a dataflow for each query."""
    rows: list[tuple] = []
    for i in range(0, len(values), LOOKUP_CHUNK):
        chunk = values[i : i + LOOKUP_CHUNK]
        cur = await conn.execute(f"{select} WHERE {column} IN ({', '.join(['%s'] * len(chunk))})", chunk)
        rows += await cur.fetchall()
    return rows


async def current_text(conn: psycopg.AsyncConnection, keys: list[str]) -> dict[str, str]:
    """The present values of `keys` in `current`, as text. `current` holds only the keys live runs read
    of two kinds, so the others are read as `current` will hold them once a run reads them: a `row:` key
    from `world_rows`, and an `events_since:` key sliced from its `events:` key."""
    found: dict[str, str] = {}
    for k, v in await lookup(conn, "SELECT key, val::text FROM current", "key", keys):
        if v is not None:
            found[k] = v
    rows = [k for k in keys if k not in found and k.startswith("row:")]
    if rows:
        for k, v in await lookup(conn, "SELECT key, val::text FROM world_rows", "key", rows):
            if v is not None:
                found[k] = v
    tails = {k: events_since_source(k) for k in keys if k not in found and k.startswith("events_since:")}
    if tails:
        rows = await lookup(
            conn, "SELECT key, val::text FROM current", "key", sorted({source for source, _ in tails.values()})
        )
        events = {k: wire.loads(v) for k, v in rows if v is not None}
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
    one invocation may learn. `owner` names this runtime on the timer seals it writes.

    With a `caller`, one invocation answers up to `eager_calls` new calls inline, spending at most
    `eager_seconds` on them, and runs the case again after each answer. 0 calls answers none inline.
    Its connection pool must have more connections than invocations run at once, since an invocation
    holds one while its inline calls record their results on others."""

    def __init__(
        self,
        db: Database,
        pool: Pool,
        registry: Registry,
        *,
        max_rounds: int = 8,
        max_hold: float = 5.0,
        max_keys: int = 10_000,
        owner: str = "",
        caller: Caller | None = None,
        eager_calls: int = 4,
        eager_seconds: float = 30.0,
    ) -> None:
        self.db = db
        self.owner = owner
        self.pool = pool
        self.registry = registry
        self.max_rounds = max_rounds
        self.max_hold = max_hold
        self.max_keys = max_keys
        self.caller = caller
        self.eager_calls = eager_calls if caller is not None else 0
        self.eager_seconds = eager_seconds
        self._cases: dict[tuple[str, str], tuple[asyncio.Lock, list[int]]] = {}  # Lock and handlers using it.
        self._continued: OrderedDict[tuple[str, str], None] = OrderedDict()

    async def handle(self, row: tuple) -> None:
        """Runs a `due` row `(workflow, case_id, reason)`. One case runs one invocation at a time in this
        invoker. A row for a case another invocation was running, or that an invocation ran again inline,
        may predate those runs, so the case runs only if `due` still lists it."""
        workflow, case_id, reason = row
        cell = (workflow, case_id)
        lock, users = self._cases.setdefault(cell, (asyncio.Lock(), [0]))
        users[0] += 1
        stale = lock.locked() or cell in self._continued
        self._continued.pop(cell, None)
        try:
            async with lock, self.pool.connection() as conn:
                if stale:
                    cur = await conn.execute(
                        "SELECT reason FROM due WHERE workflow = %s AND case_id = %s", [workflow, case_id]
                    )
                    still = await cur.fetchone()
                    if still is None:
                        return
                    reason = still[0]
                if await self.invoke(conn, workflow, case_id, reason):
                    self._continued[cell] = None
                    self._continued.move_to_end(cell)
                    while len(self._continued) > CONTINUED_MEMORY:
                        self._continued.popitem(last=False)
        finally:
            users[0] -= 1
            if users[0] == 0:
                del self._cases[cell]

    async def _fetch(self, conn: psycopg.AsyncConnection, snap: _Snapshot, keys: list[str]) -> None:
        """Adds the keys `snap` does not know yet, as present or absent."""
        keys = [k for k in dict.fromkeys(keys) if not snap.knows(k)]
        if not keys:
            return
        with span("fetch", keys=len(keys)):
            found = await current_text(conn, keys)
        for k in keys:
            if k in found and found[k] is not None:
                snap.text[k] = found[k]
            else:
                snap.absent.add(k)

    async def invoke(self, conn: psycopg.AsyncConnection, workflow: str, case_id: str, reason: str) -> bool:
        """Runs one case to a recorded run, then, while that run waits only on calls it made for the first
        time and the invocation's inline budget covers them, answers them inline and runs the case again.
        Returns whether it ran the case again.

        A call answered inline is recorded as the `Caller` records any call. When an inline call raises,
        or the budget's time runs out before every call is answered, the invocation ends: a call still
        running records its result when it ends, and one that raised stays open for the `Caller`. Errors
        are those of `run`. The invocation is one `invoke` span, with the number of runs it recorded."""
        with span("invoke", workflow=workflow, case_id=case_id, reason=reason) as s:
            started = time.monotonic()
            calls_left = self.eager_calls
            runs = 0
            rounds = [0]
            while True:
                budget = calls_left if time.monotonic() - started < self.eager_seconds else 0
                res, calls = await self.run(conn, workflow, case_id, reason, budget, rounds)
                runs += 1
                s.set_attribute("mz_workflows.runs", runs)
                s.set_attribute("mz_workflows.rounds", rounds[0])
                if not calls:
                    return runs > 1
                calls_left -= len(calls)
                assert self.caller is not None  # Without a caller the budget is 0, so `run` answers no call inline.
                tasks = [self.caller.answer_inline(c) for c in calls]
                done, running = await asyncio.wait(tasks, timeout=self.eager_seconds - (time.monotonic() - started))
                failed = [t for t in done if t.exception() is not None]
                if running or failed:
                    for t in failed:
                        log.warning(
                            "%s/%s: an inline call failed, leaving it open: %r", workflow, case_id, t.exception()
                        )
                    return runs > 1
                reason = f"read {res.suspended_on[0]}"

    async def run(
        self,
        conn: psycopg.AsyncConnection,
        workflow: str,
        case_id: str,
        reason: str,
        budget: int = 0,
        rounds: list[int] | None = None,
    ) -> tuple[InvokeResponse, list[tuple]]:
        """Runs one case to a recorded run. Returns the run's response and, when the run waits only on
        observations it requested for the first time and there are at most `budget` of them, those
        calls as `open_calls` rows, reserved with the `Caller` before the run commits.

        The warm snapshot holds the case's input keys, every key the previous run of the case read or peeked
        and the case's `version:` key, which picks the endpoint and is recorded as a read, so a rollout that
        assigns the case another version rolls the run back. The case's timer seals are
        passed as `timers`, so a re-run cannot move a deadline an earlier run fixed, even after a run that
        never reached it. The previous run's peeks that hold (`protocol.held`) are passed as `held`, so a
        peek made again in the same scope sees the value that run saw and a model request built from it is
        the one already answered. A transaction that runs out of rounds or time restarts at a fresh
        `read_at` with every key learned so far. Raises ProtocolViolation when the response fails verification,
        RuntimeError when a transaction learns no new key or the invocation learns more than `max_keys`, and
        lets endpoint and database errors propagate. Nothing is recorded in any of those cases. Each round sent
        adds one to `rounds[0]`, when given."""
        wf = self.registry.workflow(workflow)
        learned: dict[str, None] = {}  # Every key the endpoint asked for, in order.
        while True:
            async with conn.transaction():
                read_at = await self.db.now(conn)
                cur = await conn.execute(
                    "SELECT run_id, version, status, suspended_on::text FROM runs WHERE workflow = %s AND case_id = %s "
                    "ORDER BY version DESC, run_id DESC LIMIT 1",
                    [workflow, case_id],
                )
                prev = await cur.fetchone()
                prev_reads: list[str] = []
                prev_ready: dict[str, int] = {}
                premises: list[tuple[str, str | None, str | None]] = []
                peeks: list[tuple[str, str | None, str | None, str | None]] = []
                ended: list[str] = []
                if prev is not None:
                    cur = await conn.execute(
                        "SELECT kind, key, ref, ready_at::text, val::text, scope FROM intents WHERE run_id = %s",
                        [prev[0]],
                    )
                    for kind, key, ref, ready_at, val, scope in await cur.fetchall():
                        if kind in ("read", "peek"):
                            prev_reads.append(key)
                            if kind == "read":
                                premises.append((key, scope, val))
                            else:
                                peeks.append((key, scope, val, ref))
                        elif kind == "effect" and ready_at is not None:
                            prev_ready[ref] = int(ready_at)
                        elif kind == "scope":
                            ended.append(scope)
                cur = await conn.execute(
                    "SELECT scope, state, fire_at::text FROM seal_state WHERE workflow = %s AND case_id = %s",
                    [workflow, case_id],
                )
                timers: dict[str, int] = {}
                sealed: set[str] = set()
                for scope, state, fire_at in await cur.fetchall():
                    if scope.startswith(TIMER):
                        timers[scope.removeprefix(TIMER)] = int(fire_at)
                    elif state == "sealed":
                        sealed.add(scope)
                version = (prev[1] if prev else 0) + 1

                snap = _Snapshot()
                vkey = version_key(workflow, case_id)
                await self._fetch(conn, snap, [*input_keys(wf, case_id), *prev_reads, *learned, vkey])
                held: dict[tuple[str, str | None], tuple[str | None, str]] = {}  # (key, scope) -> (val, first run)
                if prev is not None:
                    moves = moved(
                        workflow=workflow,
                        case_id=case_id,
                        status=prev[2],
                        suspended_on=wire.loads(prev[3]) if prev[3] else [],
                        ended=ended,
                        premises=premises,
                        now={k: snap.text.get(k) for k, _, _ in premises},
                        sealed=sealed.__contains__,
                    )
                    held = {
                        (key, scope): (val, ref or prev[0]) for key, scope, val, ref in peeks if holds(scope, moves)
                    }
                assigned = wire.loads(snap.text[vkey]) if vkey in snap.text else None
                endpoint = self.registry.endpoint_for(workflow, assigned)

                invocation_id = str(uuid.uuid4())
                started = time.monotonic()
                res: InvokeResponse | None = None
                progressed = False
                for rnd in range(1, self.max_rounds + 1):
                    req = InvokeRequest(
                        protocol=PROTOCOL_VERSION,
                        invocation_id=invocation_id,
                        round=rnd,
                        code_version=endpoint.loaded.code_version,
                        workflow=workflow,
                        case_id=case_id,
                        reason=reason,
                        read_at=read_at,
                        snapshot=snap.wire(),
                        timers=timers,
                        held=[
                            Held(key=k, scope=sc, value=None if v is None else wire.loads(v), absent=v is None)
                            for (k, sc), (v, _) in held.items()
                        ],
                    )
                    if rounds is not None:
                        rounds[0] += 1
                    with span("round", round=rnd, keys=len(snap.text) + len(snap.absent)) as rs:
                        res = await endpoint.invoke(req)
                        rs.set_attribute("mz_workflows.status", res.status)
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
                newest: dict[str, int] = {}
                for fp, request, at in await lookup(
                    conn, "SELECT fingerprint, request::text, at::text::bigint FROM requests", "fingerprint", asked
                ):
                    if at >= newest.get(fp, at):
                        newest[fp], existing[fp] = at, wire.loads(request)

            problems = verify_invoke(endpoint.loaded, req, res)
            if problems:
                raise ProtocolViolation(f"{workflow}/{case_id}: {problems}")
            calls = _new_calls(req, res, existing)
            caller = self.caller
            if caller is None or len(calls) > budget:
                calls = []
            else:
                for c in calls:
                    caller.reserve(c[1])
            try:
                with span("record"):
                    await self._record(
                        conn, endpoint, req, res, snap, version, prev_ready, existing, timers, held, [vkey]
                    )
            except BaseException:
                if caller is not None:
                    for c in calls:
                        caller.release(c[1])
                raise
            for entry in res.logs:
                log.log(
                    logging.getLevelNamesMapping()[entry.level.upper()],
                    "%s/%s: %s %s",
                    workflow,
                    case_id,
                    entry.msg,
                    entry.fields,
                )
            return res, calls

    async def _record(
        self,
        conn: psycopg.AsyncConnection,
        endpoint: EndpointClient,
        req: InvokeRequest,
        res: InvokeResponse,
        snap: _Snapshot,
        version: int,
        prev_ready: dict[str, int],
        existing: dict[str, Any],
        timers: dict[str, int],
        held: dict[tuple[str, str | None], tuple[str | None, str]],
        extra_reads: Sequence[str] = (),
    ) -> None:
        """Writes the run, its intents (the steps and iterations that ended in it among them), the effects and
        children it declares that the case's `declared` rows lack, logs, moved deadlines and new requests in
        one transaction, stamped with the logical time read just before it. `existing`
        maps each request fingerprint already recorded to its newest request. An observe request is
        written once. A person's request is written again when what the reviewer is shown changes. `held`
        maps each peek the request held to the value it held and the run that first saw that value: such a
        peek is recorded with that value, and `ref` naming that run."""
        manifest = endpoint.loaded
        run_id = uuid.uuid4().hex
        rows: list[tuple] = []
        for r in res.reads:
            if r.premise:
                rows.append(("read", r.key, snap.text.get(r.key), r.ref, r.fire_at, None, r.scope))
            elif (r.key, r.scope) in held:  # A peek is recorded with the value seen and read by no rule.
                val, first = held[(r.key, r.scope)]
                rows.append(("peek", r.key, val, first, None, None, r.scope))
            else:
                rows.append(("peek", r.key, snap.text.get(r.key), None, None, None, r.scope))
        # Reads the runtime made on the run's behalf, such as its code version assignment, so a change to them
        # rolls the run back too.
        for key in extra_reads:
            if all(r.key != key for r in res.reads):
                rows.append(("read", key, snap.text.get(key), None, None, None, None))
        for e in res.effects:
            action = manifest.action(e.action)
            assert action is not None  # verify_invoke checked that the endpoint declares every effect's action.
            settle = action.settle_ms
            # The settle window runs from the first of an unbroken series of runs emitting this effect.
            ready_at = prev_ready.get(e.effect_id, req.read_at + settle)
            val = wire.dumps(
                {
                    "action": e.action,
                    "key": e.key,
                    "args": e.args,
                    "issue": e.issue,
                    "spend": [sp.model_dump(exclude_none=True) for sp in e.spend],
                    "compensates": e.compensates,
                    "reissue_of": e.reissue_of,
                    "mode": e.mode,
                    "commit_after_ms": e.commit_after_ms,
                    "commit_at_ms": e.commit_at_ms,
                    "obligation": e.obligation,
                    **({} if e.asked is None else {"asked": e.asked}),
                }
            )
            rows.append(("effect", f"effect:{e.effect_id}", val, e.effect_id, None, ready_at, e.scope))
        for c in res.children:
            retain = {} if c.retain_ms is None else {"retain_ms": c.retain_ms}
            val = wire.dumps({"workflow": c.workflow, "case_id": c.case_id, "input": c.input, **retain})
            rows.append(("child", f"child:{c.workflow}/{c.case_id}", val, None, None, None, c.scope))
        for d in res.scopes_done:
            val = wire.dumps({"output": d.output, "input": d.input})
            rows.append(("scope", f"scope:{d.scope}", val, None, None, None, d.scope))

        new_requests: list[tuple[str, str, Any]] = []
        for c in res.calls:
            if c.fingerprint not in existing:
                new_requests.append((c.fingerprint, c.kind, _call_request(req, c)))
        for a in res.approvals:
            request = {
                "case": req.case_id,
                "name": a.name,
                "queue": a.queue,
                "show": a.show,
                "material": a.material,
                **({} if a.scope is None else {"scope": a.scope}),
            }
            if existing.get(a.fingerprint) != request:
                new_requests.append((a.fingerprint, "person", request))
        # One invocation per case at a time, so the case's `declared` rows read here are all there are.
        cur = await conn.execute(
            "SELECT kind, ref FROM declared WHERE workflow = %s AND case_id = %s", [req.workflow, req.case_id]
        )
        known = {(kind, ref) for kind, ref in await cur.fetchall()}
        declared = [("effect", e.effect_id) for e in res.effects] + [
            ("child", f"{c.workflow}/{c.case_id}") for c in res.children
        ]
        declared = [d for d in dict.fromkeys(declared) if d not in known]
        at = str(await logical_now(conn))
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO runs (run_id, workflow, case_id, version, status, finished, output, error, reason,"
                " suspended_on, read_at, at, code_version, sleeps_until) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb,"
                " %s, %s, %s::jsonb, %s::text::mz_timestamp, %s::text::mz_timestamp, %s, %s::text::mz_timestamp)",
                [
                    run_id,
                    req.workflow,
                    req.case_id,
                    version,
                    res.status,
                    res.finished,
                    None if res.status != "done" else wire.dumps(res.output),
                    None if res.error is None else f"{res.error.type}: {res.error.message}",
                    req.reason,
                    wire.dumps(res.suspended_on) if res.suspended_on else None,
                    str(req.read_at),
                    at,
                    req.code_version,
                    None if res.sleeps_until is None else str(res.sleeps_until),
                ],
            )
            if declared:
                values = ", ".join(["(%s, %s, %s, %s)"] * len(declared))
                params = [v for kind, ref in declared for v in (req.workflow, req.case_id, kind, ref)]
                await conn.execute(f"INSERT INTO declared (workflow, case_id, kind, ref) VALUES {values}", params)
            if rows:
                values = ", ".join(
                    ["(%s, %s, %s, %s::jsonb, %s, %s::text::mz_timestamp, %s::text::mz_timestamp, %s)"] * len(rows)
                )
                params: list[Any] = []
                for kind, key, val, ref, fire_at, ready_at, scope in rows:
                    params += [
                        run_id,
                        kind,
                        key,
                        val,
                        ref,
                        None if fire_at is None else str(fire_at),
                        None if ready_at is None else str(ready_at),
                        scope,
                    ]
                await conn.execute(
                    f"INSERT INTO intents (run_id, kind, key, val, ref, fire_at, ready_at, scope) VALUES {values}",
                    params,
                )
            if res.logs:
                values = ", ".join(["(%s, %s, %s, %s, %s, %s::jsonb, %s::text::mz_timestamp)"] * len(res.logs))
                params = []
                for entry in res.logs:
                    params += [run_id, req.workflow, req.case_id, entry.level, entry.msg, wire.dumps(entry.fields), at]
                await conn.execute(
                    f"INSERT INTO logs (run_id, workflow, case_id, level, msg, fields, at) VALUES {values}", params
                )
            # A deadline is fixed when a run first records it. `sleep_until` computes its own, so a run that
            # records a different one replaces it.
            moved = [r for r in res.reads if r.fire_at is not None and timers.get(r.key) != r.fire_at]
            if moved:
                values = ", ".join(
                    ["(%s, %s, %s, %s, 'sealed', %s, %s::text::mz_timestamp, %s::text::mz_timestamp)"] * len(moved)
                )
                params = []
                for r in moved:
                    params += [req.workflow, req.case_id, TIMER + r.key, run_id, self.owner, str(r.fire_at), at]
                await conn.execute(
                    f"INSERT INTO seals (workflow, case_id, scope, run_id, state, owner, fire_at, at) VALUES {values}",
                    params,
                )
            if new_requests:
                values = ", ".join(["(%s, %s, %s, %s::jsonb, %s::text::mz_timestamp, %s)"] * len(new_requests))
                params = []
                for fp, kind, request in new_requests:
                    params += [req.workflow, fp, kind, wire.dumps(request), at, req.code_version]
                await conn.execute(
                    f"INSERT INTO requests (workflow, fingerprint, kind, request, at, code_version) VALUES {values}",
                    params,
                )
        log.debug("%s/%s v%d: %s", req.workflow, req.case_id, version, res.status)


def _call_request(req: InvokeRequest, c: Call) -> dict[str, Any]:
    """The `requests` row of an observation."""
    scoped = {} if c.scope is None else {"scope": c.scope}
    return {"case": req.case_id, **scoped, **c.request.model_dump()}


def _new_calls(req: InvokeRequest, res: InvokeResponse, existing: dict[str, Any]) -> list[tuple]:
    """The `open_calls` rows of the calls a pending run waits on, when every key it waits on is the result
    of an observation it requests for the first time. Otherwise none."""
    if res.status != "pending":
        return []
    calls = {result_key(c.fingerprint): c for c in res.calls if c.fingerprint not in existing}
    if any(k not in calls for k in res.suspended_on):
        return []
    return [
        (req.workflow, c.fingerprint, c.kind, wire.dumps(_call_request(req, c)), req.code_version)
        for c in (calls[k] for k in res.suspended_on)
    ]
