"""Running a due case: one invocation on a worker, then recording the run.

An invocation takes a lease on a worker of the case's code version before it holds anything else: with
no worker free it leaves the queue (`Waiting`), holding no connection and no read transaction. The version
comes from the subscription and is checked against the case's assignment inside the read transaction.

One invocation holds one read transaction open until its answer, and answers the worker's fetches inside
it, so every value it sends was read at one `read_at`. Materialize does not let reads and writes share a
transaction, so the run is recorded afterwards in a separate write transaction. If an input changed in
between, the recorded run is already rolled back and the case is simply due again.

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
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, LiteralString

import psycopg

from mz_workflows.protocol import InvokeResponse, Manifest, verify_invoke, wire
from mz_workflows.protocol.held import holds, moved
from mz_workflows.protocol.keys import (
    deadline_key,
    deadline_of,
    events_since_source,
    input_key,
    is_timed,
    parse_key,
    result_key,
    row_key,
    version_key,
)
from mz_workflows.protocol.models import Call, WorkflowDecl
from mz_workflows.protocol.v2.codec import HeldPeek, SentInvoke, keys_fit
from mz_workflows.runtime.caller import Caller
from mz_workflows.runtime.db import Database, Pool, logical_now
from mz_workflows.runtime.dispatch import (
    ENVELOPE_BYTES,
    POISON_LOSSES,
    Dispatcher,
    Kind,
    Lease,
    NotSent,
    ProtocolViolation,
    Refused,
    Restart,
    serve_invocation,
)
from mz_workflows.runtime.registry import Registry
from mz_workflows.runtime.watch import Park, Waiting
from mz_workflows.tracing import span

log = logging.getLogger("mz_workflows.runtime")

TIMER = "timer:"  # The seal scope prefix of a deadline, followed by its timed read key.
CONTINUED_MEMORY = 4096  # Cases run inline again remembered, so a stale `due` row for one is checked first.

REASSIGN_LIMIT = 3  # Bound retries if the assignment changes during the snapshot read.

__all__ = ["Invoker", "ProtocolViolation", "current_text", "input_keys", "lookup"]


class _Reassigned(Exception):
    """The case is assigned another code version than the lease's."""

    def __init__(self, version: str) -> None:
        super().__init__(version)
        self.version = version


@dataclass
class _Snapshot:
    """The keys fetched so far at one `read_at`. Values are kept as text so recorded reads compare exactly."""

    text: dict[str, str] = field(default_factory=dict)  # key -> val::text, exactly as `current` holds it
    absent: set[str] = field(default_factory=set)

    def knows(self, key: str) -> bool:
        return key in self.text or key in self.absent

    def fitting(self, required: Sequence[str], limit: int) -> dict[str, str]:
        """The present values an Invoke of `limit` bytes carries: all of them when they fit, else the
        `required` keys and as many others as fit. Raises Refused (`too_large`) when the required ones
        alone do not fit. Internal deadline keys are never values: the Invoke carries them in `timers`.
        The result is a new dictionary, which later fetches into the snapshot leave unchanged."""
        text = {k: v for k, v in self.text.items() if deadline_of(k) is None}
        if sum(len(k) + 4 * len(v) + 8 for k, v in text.items()) <= limit:
            return text
        fit = keys_fit(text, required, limit)
        if fit is None:
            raise Refused("too_large", f"the keys the body reads are over the {limit} bytes one message carries")
        return {k: v for k, v in text.items() if k in fit}


LOOKUP_CHUNK = 1000  # Values in one `IN` list.


async def lookup(
    conn: psycopg.AsyncConnection,
    select: LiteralString,
    column: LiteralString,
    values: list[str],
    where: LiteralString = "",
    params: Sequence[Any] = (),
) -> list[tuple]:
    """The rows of `select` whose `column` is one of `values` and that satisfy `where` with `params`, a
    conjunction of equalities that prefixes `column` in an index. A literal `IN` list is an index lookup
    where `= ANY(array)` would build a dataflow for each query."""
    rows: list[tuple] = []
    for i in range(0, len(values), LOOKUP_CHUNK):
        chunk = values[i : i + LOOKUP_CHUNK]
        cond = f"{where} AND " if where else ""
        cur = await conn.execute(
            f"{select} WHERE {cond}{column} IN ({', '.join(['%s'] * len(chunk))})", [*params, *chunk]
        )
        rows += await cur.fetchall()
    return rows


def _own_deadlines(workflow: str, case_id: str, keys: Iterable[str]) -> None:
    """Raises ProtocolViolation when `keys` names the deadline of another case than `workflow`/`case_id`."""
    for k in keys:
        timed = deadline_of(k)
        if timed is not None and parse_key(timed).components[:2] != (workflow, case_id):
            raise ProtocolViolation(f"{workflow}/{case_id}: fetched the deadline {k} of another case")


async def deadlines(conn: psycopg.AsyncConnection, keys: list[str]) -> dict[str, str]:
    """The deadline each internal deadline key of `keys` names, as JSON text, for those whose case recorded
    one: one indexed lookup per case, by the exact `timer:` scope."""
    by_case: dict[tuple[str, str], dict[str, str]] = {}
    for k in keys:
        timed = deadline_of(k)
        assert timed is not None
        parsed = parse_key(timed)
        by_case.setdefault((parsed.components[0], parsed.components[1]), {})[TIMER + timed] = k
    found: dict[str, str] = {}
    for (workflow, case_id), scopes in by_case.items():
        for scope, fire_at in await lookup(
            conn, "SELECT scope, fire_at::text FROM timer_seals", "scope", sorted(scopes),
            "workflow = %s AND case_id = %s", [workflow, case_id],
        ):  # fmt: skip
            found[scopes[scope]] = fire_at
    return found


async def current_text(conn: psycopg.AsyncConnection, keys: list[str]) -> dict[str, str]:
    """The present values of `keys` in `current`, as text. `current` holds only the keys live runs read
    of two kinds, so the others are read as `current` will hold them once a run reads them: a `row:` key
    from `world_rows`, and an `events_since:` key sliced from its `events:` key. An internal deadline key
    (`deadline_key`) is the deadline its case recorded for the timed key, looked up by its exact seal."""
    found: dict[str, str] = await deadlines(conn, [k for k in keys if deadline_of(k) is not None])
    keys = [k for k in keys if deadline_of(k) is None]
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


@dataclass
class _Previous:
    """What an invocation needs of the case's newest run, without the values it recorded."""

    run_id: str
    version: int
    status: str
    suspended_on: list[str]
    reads: list[str]  # Every key it read or peeked, in order.
    peeks: bool  # Whether it peeked a key.
    ready: dict[str, int]  # When each effect it declared is ready, by effect ID.
    ended: list[str]  # The scopes that ended in it.


async def _previous(conn: psycopg.AsyncConnection, workflow: str, case_id: str) -> _Previous | None:
    """The case's newest run, or None for a new case. Reads no value the run recorded: neither the scope
    outputs, nor the effect arguments, nor the values its reads saw."""
    cur = await conn.execute(
        "SELECT run_id, version, status, suspended_on::text FROM newest_runs WHERE workflow = %s AND case_id = %s",
        [workflow, case_id],
    )
    row = await cur.fetchone()
    if row is None:
        return None
    run_id, version, status, suspended_on = row
    prev = _Previous(run_id, version, status, wire.loads(suspended_on) if suspended_on else [], [], False, {}, [])
    cur = await conn.execute("SELECT kind, key, ref, ready_at::text, scope FROM intents WHERE run_id = %s", [run_id])
    for kind, key, ref, ready_at, scope in await cur.fetchall():
        if kind in ("read", "peek"):
            prev.reads.append(key)
            prev.peeks = prev.peeks or kind == "peek"
        elif kind == "effect" and ready_at is not None:
            prev.ready[ref] = int(ready_at)
        elif kind == "scope":
            prev.ended.append(scope)
    return prev


async def _premises_and_peeks(
    conn: psycopg.AsyncConnection, run_id: str
) -> tuple[list[tuple[str, str | None, str | None]], list[tuple[str, str | None, str | None, str | None]]]:
    """The run's premises as `(key, scope, value seen)` and its peeks as `(key, scope, value seen, first run)`,
    values as text."""
    cur = await conn.execute(
        "SELECT kind, key, ref, val::text, scope FROM intents WHERE run_id = %s AND kind IN ('read', 'peek')", [run_id]
    )
    premises: list[tuple[str, str | None, str | None]] = []
    peeks: list[tuple[str, str | None, str | None, str | None]] = []
    for kind, key, ref, val, scope in await cur.fetchall():
        if kind == "read":
            premises.append((key, scope, val))
        else:
            peeks.append((key, scope, val, ref))
    return premises, peeks


def _enclosing(scopes: Iterable[str | None]) -> list[str]:
    """Every scope among `scopes`, and every scope enclosing one, sorted. The body (None) is none."""
    out: set[str] = set()
    for scope in scopes:
        if scope is not None:
            parts = scope.split("/")
            out.update("/".join(parts[: i + 1]) for i in range(len(parts)))
    return sorted(out)


async def _sealed_among(conn: psycopg.AsyncConnection, workflow: str, case_id: str, scopes: list[str]) -> set[str]:
    """Which of `scopes` of the case are sealed, each looked up by its exact scope."""
    found: set[str] = set()
    for i in range(0, len(scopes), LOOKUP_CHUNK):
        chunk = scopes[i : i + LOOKUP_CHUNK]
        cur = await conn.execute(
            "SELECT scope FROM seal_state WHERE workflow = %s AND case_id = %s AND state = 'sealed' "
            f"AND scope IN ({', '.join(['%s'] * len(chunk))})",
            [workflow, case_id, *chunk],
        )
        found.update(r[0] for r in await cur.fetchall())
    return found


class Invoker:
    """Runs due cases on workers of their code version and records the runs.

    `max_fetches` bounds the fetches one read transaction answers, and `max_hold` (seconds) how long one is
    held open. A fetch past either restarts the invocation at a fresh `read_at`, with every key learned so
    far in its snapshot. `max_keys` bounds the distinct keys one handling may learn by fetches. `owner`
    names this runtime on the timer seals it writes.

    With a `caller`, one invocation answers up to `eager_calls` new calls inline, spending at most
    `eager_seconds` on them, and runs the case again after each answer. 0 calls answers none inline.
    Its connection pool must have more connections than invocations run at once, since an invocation
    holds one while its inline calls record their results on others."""

    def __init__(
        self,
        db: Database,
        pool: Pool,
        registry: Registry,
        dispatcher: Dispatcher,
        *,
        max_fetches: int = 8,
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
        self.dispatcher = dispatcher
        self.max_fetches = max_fetches
        self.max_hold = max_hold
        self.max_keys = max_keys
        self.caller = caller
        self.eager_calls = eager_calls if caller is not None else 0
        self.eager_seconds = eager_seconds
        self._cases: dict[tuple[str, str], tuple[asyncio.Lock, list[int]]] = {}  # Lock and handlers using it.
        self._continued: OrderedDict[tuple[str, str], None] = OrderedDict()

    async def handle(self, row: tuple, lease: Lease | None = None) -> None:
        """Runs a `due` row `(workflow, case_id, reason, assigned)`. One case runs one invocation at a time in this
        invoker. A row for a case another invocation was running, or that an invocation ran again inline,
        may predate those runs, so the case runs only if `due` still lists it.

        Raises Waiting, holding nothing, when no worker of the case's code version has a free invoke
        credit, and Park for a case lost with its worker `POISON_LOSSES` times in a row or assigned a
        version that is not deployed."""
        workflow, case_id, reason, assigned = row
        version = lease.pool if lease is not None else self.registry.version_for(workflow, assigned)
        cell = (workflow, case_id)
        key = ("invoke", workflow, case_id)
        if self.dispatcher.poisoned(key):
            self.dispatcher.forget(key)
            raise Park(f"{workflow}/{case_id}: its worker was lost {POISON_LOSSES} times in a row while it ran")
        lock, users = self._cases.setdefault(cell, (asyncio.Lock(), [0]))
        users[0] += 1
        stale = lock.locked() or cell in self._continued
        self._continued.pop(cell, None)
        try:
            async with lock:
                for _ in range(REASSIGN_LIMIT):
                    lease = lease or self.dispatcher.try_lease(version, Kind.INVOKE, key=key)
                    if lease is None:
                        raise Waiting(version, Kind.INVOKE, key=key)
                    try:
                        async with self.pool.connection() as conn:
                            if stale:
                                cur = await conn.execute(
                                    "SELECT reason FROM due WHERE workflow = %s AND case_id = %s", [workflow, case_id]
                                )
                                still = await cur.fetchone()
                                if still is None:
                                    return
                                reason = still[0]
                            if await self.invoke(conn, lease, workflow, case_id, reason):
                                self._continued[cell] = None
                                self._continued.move_to_end(cell)
                                while len(self._continued) > CONTINUED_MEMORY:
                                    self._continued.popitem(last=False)
                            return
                    except _Reassigned as e:
                        version = e.version
                    except NotSent:
                        pass  # Nothing reached the worker: take another lease, or wait for one.
                    finally:
                        lease.release()
                        lease = None
                raise RuntimeError(f"{workflow}/{case_id}: its code version assignment kept changing")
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

    async def invoke(
        self, conn: psycopg.AsyncConnection, lease: Lease, workflow: str, case_id: str, reason: str
    ) -> bool:
        """Runs one case to a recorded run on `lease`, then, while that run waits only on calls it made for
        the first time and the invocation's inline budget covers them, answers them inline and runs the case
        again. Returns whether it ran the case again. The lease is given back while inline calls are
        answered, and the case runs again only if a credit is free then; every lease taken is given back.

        A call answered inline is recorded as the `Caller` records any call. When an inline call raises,
        or the budget's time runs out before every call is answered, the invocation ends: a call still
        running records its result when it ends, and one that raised stays open for the `Caller`. Errors
        are those of `run`. The invocation is one `invoke` span, with the number of runs it recorded."""
        with span("invoke", workflow=workflow, case_id=case_id, reason=reason) as s:
            started = time.monotonic()
            calls_left = self.eager_calls
            runs = 0
            sent = [0]
            try:
                while True:
                    budget = calls_left if time.monotonic() - started < self.eager_seconds else 0
                    res, calls = await self.run(conn, lease, workflow, case_id, reason, budget, sent)
                    runs += 1
                    s.set_attribute("mz_workflows.runs", runs)
                    s.set_attribute("mz_workflows.invokes", sent[0])
                    if not calls:
                        return runs > 1
                    lease.release()
                    calls_left -= len(calls)
                    assert self.caller is not None  # Without a caller the budget is 0: `run` answers no call inline.
                    tasks = [self.caller.answer_inline(c) for c in calls]
                    done, running = await asyncio.wait(tasks, timeout=self.eager_seconds - (time.monotonic() - started))
                    failed = [t for t in done if t.exception() is not None]
                    if running or failed:
                        for t in failed:
                            if not isinstance(t.exception(), Waiting):
                                log.warning(
                                    "%s/%s: an inline call failed, leaving it open: %r",
                                    workflow,
                                    case_id,
                                    t.exception(),
                                )
                        return runs > 1
                    again = self.dispatcher.try_lease(lease.pool, Kind.INVOKE, key=lease.key)
                    if again is None:
                        return runs > 1  # The results make the case due, and it waits for a credit there.
                    lease = again
                    reason = f"read {res.suspended_on[0]}"
            finally:
                lease.release()

    async def run(
        self,
        conn: psycopg.AsyncConnection,
        lease: Lease,
        workflow: str,
        case_id: str,
        reason: str,
        budget: int = 0,
        sent: list[int] | None = None,
    ) -> tuple[InvokeResponse, list[tuple]]:
        """Runs one case to a recorded run on the worker `lease` names, keeping the lease. Returns the
        run's response and, when the run waits only on observations it requested for the first time and
        there are at most `budget` of them, those calls as `open_calls` rows, reserved with the `Caller`
        before the run commits.

        The warm snapshot holds the case's input keys, every key the previous run of the case read or peeked
        and the case's `version:` key, which picks the code version and is recorded as a read, so a rollout that
        assigns the case another version rolls the run back. The deadlines the case recorded for the timed
        keys the previous run read are passed as `timers`, and the worker fetches the deadline of any other
        by its internal `deadline_key`, so a re-run cannot move a deadline an earlier run fixed, even after a
        run that never reached it. The previous run's peeks that hold (`protocol.held`) are passed as `held`,
        so a peek made again in the same scope sees the value that run saw and a model request built from it
        is the one already answered. The worker fetches the keys the body reads that the snapshot lacks, and
        they are read in the same transaction. A transaction that answered `max_fetches` fetches or was held
        `max_hold` seconds is not continued: the invocation is cancelled and sent again, with a new
        invocation ID, at a fresh `read_at` with every key learned so far. A snapshot larger than one message
        carries is sent without the warm keys that do not fit, and the worker fetches those the body reads.

        Raises ProtocolViolation when the response fails verification or a fetch names no new key,
        RuntimeError when the invocation learns more than `max_keys`, Refused (the case parks) when the
        worker refuses the item or a value the body reads does not fit one message, NotSent when the lease's
        connection closed before the invocation was handed to it, Lost when one sent has no answer, and lets
        database errors propagate. It raises before it sends when the case is assigned another code version
        than the lease's. Nothing is recorded in any of those cases. Each `Invoke` sent adds one to
        `sent[0]`, when given."""
        wf = self.registry.workflow(workflow)
        learned: dict[str, None] = {}  # Every key the worker fetched, in order.
        restart: Restart | None = None
        while True:
            if restart is not None:
                await restart.given_up()  # After the read closed: the lease sends again once it returns.
                restart = None
                _own_deadlines(workflow, case_id, learned)  # The keys of a Fetch the restart left unanswered.
            async with conn.transaction():
                opened = time.monotonic()
                read_at = await self.db.now(conn)
                prev = await _previous(conn, workflow, case_id)
                version = (prev.version if prev else 0) + 1

                snap = _Snapshot()
                vkey = version_key(workflow, case_id)
                # The deadlines the previous run read go with the invocation; the worker fetches any other.
                hints = [
                    deadline_key(k)
                    for k in (prev.reads if prev else ())
                    if is_timed(k) and parse_key(k).components[:2] == (workflow, case_id)
                ]
                await self._fetch(
                    conn, snap, [*input_keys(wf, case_id), *(prev.reads if prev else ()), *hints, *learned, vkey]
                )
                timers = {deadline_of(k) or "": int(v) for k, v in snap.text.items() if deadline_of(k) is not None}
                held: dict[tuple[str, str | None], tuple[str | None, str]] = {}  # (key, scope) -> (val, first run)
                if prev is not None and prev.status == "pending" and prev.peeks:
                    premises, peeks = await _premises_and_peeks(conn, prev.run_id)
                    sealed = await _sealed_among(conn, workflow, case_id, _enclosing(s for _, s, _ in premises))
                    moves = moved(
                        workflow=workflow,
                        case_id=case_id,
                        status=prev.status,
                        suspended_on=prev.suspended_on,
                        ended=prev.ended,
                        premises=premises,
                        now={k: snap.text.get(k) for k, _, _ in premises},
                        sealed=sealed.__contains__,
                    )
                    held = {
                        (key, scope): (val, ref or prev.run_id) for key, scope, val, ref in peeks if holds(scope, moves)
                    }
                assigned = wire.loads(snap.text[vkey]) if vkey in snap.text else None
                code_version = self.registry.version_for(workflow, assigned)
                if code_version != lease.pool:
                    raise _Reassigned(code_version)
                manifest = self.registry.manifest(code_version)

                limit = lease.connection.max_message_bytes - ENVELOPE_BYTES
                sending = SentInvoke(
                    invocation_id=str(uuid.uuid4()),
                    code_version=code_version,
                    workflow=workflow,
                    case_id=case_id,
                    reason=reason,
                    read_at=read_at,
                    values=snap.fitting([*input_keys(wf, case_id), *learned], limit),
                    absent=frozenset(snap.absent),
                    timers=timers,
                    held=tuple(HeldPeek(k, sc, v) for (k, sc), (v, _) in held.items()),
                )

                async def fetch(keys: list[str], snap: _Snapshot = snap) -> dict[str, str]:
                    _own_deadlines(workflow, case_id, keys)
                    await self._fetch(conn, snap, keys)
                    return {k: snap.text[k] for k in keys if k in snap.text}

                if sent is not None:
                    sent[0] += 1
                try:
                    req, res = await serve_invocation(
                        lease,
                        sending,
                        fetch,
                        max_fetches=self.max_fetches,
                        max_hold=self.max_hold,
                        max_keys=self.max_keys - len(learned),
                        opened=opened,
                    )
                except Restart as e:
                    restart = e
                    learned.update(dict.fromkeys(e.learned))
                    log.info("%s/%s: restarting at a fresh read_at after %d fetches", workflow, case_id, e.fetches)
                    continue

                existing: dict[str, Any] = {}
                asked = [c.fingerprint for c in res.calls] + [a.fingerprint for a in res.approvals]
                newest: dict[str, int] = {}
                for fp, request, at in await lookup(
                    conn, "SELECT fingerprint, request::text, at::text::bigint FROM requests", "fingerprint", asked
                ):
                    if at >= newest.get(fp, at):
                        newest[fp], existing[fp] = at, wire.loads(request)

            problems = verify_invoke(manifest, req, res)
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
                        conn, manifest, req, res, snap, version, prev.ready if prev else {}, existing, held,
                        [vkey],
                    )  # fmt: skip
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
        manifest: Manifest,
        req: SentInvoke,
        res: InvokeResponse,
        snap: _Snapshot,
        version: int,
        prev_ready: dict[str, int],
        existing: dict[str, Any],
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
            assert action is not None  # verify_invoke checked that the manifest declares every effect's action.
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
        declared = list(
            dict.fromkeys(
                [("effect", e.effect_id) for e in res.effects]
                + [("child", f"{c.workflow}/{c.case_id}") for c in res.children]
            )
        )
        if declared:
            # One invocation per case at a time, so the case's `declared` rows read here are all there are.
            known: set[tuple[str, str]] = set()
            for kind in sorted({k for k, _ in declared}):
                refs = sorted({r for k, r in declared if k == kind})
                rows_known = await lookup(
                    conn, "SELECT ref FROM declared", "ref", refs, "workflow = %s AND case_id = %s AND kind = %s",
                    [req.workflow, req.case_id, kind],
                )  # fmt: skip
                known |= {(kind, ref) for (ref,) in rows_known}
            declared = [d for d in declared if d not in known]
        # A deadline is fixed when a run first records it: the deadlines recorded for the timers this run read.
        timed = [deadline_key(r.key) for r in res.reads if r.fire_at is not None]
        recorded = {deadline_of(k) or "": int(v) for k, v in (await deadlines(conn, timed)).items()}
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
            moved = [r for r in res.reads if r.fire_at is not None and recorded.get(r.key) != r.fire_at]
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


def _call_request(req: SentInvoke, c: Call) -> dict[str, Any]:
    """The `requests` row of an observation."""
    scoped = {} if c.scope is None else {"scope": c.scope}
    return {"case": req.case_id, **scoped, **c.request.model_dump()}


def _new_calls(req: SentInvoke, res: InvokeResponse, existing: dict[str, Any]) -> list[tuple]:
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
