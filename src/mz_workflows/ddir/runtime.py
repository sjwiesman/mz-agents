"""The runtime on the ddir engine: the same loops as the Materialize runtime, over the engine's mirrors.

    due          -> Invoker  (run a case's body)
    open_calls   -> Caller   (answer an observation)
    admitted     -> Effects  (execute an effect the program admitted)
    refused      -> Effects  (record an effect the program refused for a budget as failed)
    seals        -> Seals    (log each seal the program granted)
    commitments  -> Store    (log each commitment the program granted)
    waits        -> Store    (log each timed wait the program accepted)

Admission, sealing and commitments are decided in the dataflow, with no request from the runtime. The
program grants each eligible effect and holds its key from the next epoch, until the effect's `attempting`
row lands; the runtime writes that row for each grant in `admitted`, and calls the action once it is
logged. A grant carries what its admission read: the effect it replaces by an update and the update action,
and in `admitted_ended` the ended effects of its key. The `attempting` row records both, so a retry after a
restart calls what the first attempt called. Two effects of one key are never both granted. A grant is
never logged: one the runtime had not written `attempting` for when it stopped was not acted on, and is
granted again. The program also seals and commits on its own: it grants each sealable scope and each
commitment and keeps them from the next epoch. The runtime logs each as it appears, before it sends any
later write, and moves loop checkpoints to a seal.

An invocation reads every key at one pinned snapshot of `current`, as of the epoch it started at, and
records its run in one write.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import httpx

from mz_workflows.ddir.codec import NULL
from mz_workflows.ddir.engine import Engine
from mz_workflows.ddir.server import DdirServer
from mz_workflows.ddir.store import AUTO_UNDO, Request, Run, Store, Wal
from mz_workflows.protocol import (
    PROTOCOL_VERSION,
    ActRequest,
    InvokeRequest,
    InvokeResponse,
    Ok,
    Replaced,
    Snapshot,
    verify_invoke,
    wire,
)
from mz_workflows.protocol.held import holds, moved
from mz_workflows.protocol.keys import events_since_source
from mz_workflows.protocol.models import BUDGET_EXCEEDED, Held, Idempotent, ObserveCall
from mz_workflows.runtime.caller import Caller
from mz_workflows.runtime.effects import LOST_BACKOFF, LOST_BACKOFF_CAP
from mz_workflows.runtime.endpoints import EndpointClient, Registry
from mz_workflows.runtime.invoker import ProtocolViolation, _call_request, input_keys
from mz_workflows.runtime.watch import WorkQueue
from mz_workflows.tracing import span

log = logging.getLogger("mz_workflows.ddir")

FRESH_MS = 10  # How far `now` may trail the wall clock when an invocation fixes its `read_at`.


class Invoker:
    """Runs due cases against their endpoints and records the runs. One case runs one invocation at a time.
    An invocation reads every round at one pinned snapshot, so rounds never restart at a fresh time; it
    may learn at most `max_keys` keys."""

    def __init__(self, engine: Engine, store: Store, registry: Registry, *, max_keys: int = 10_000) -> None:
        self.engine = engine
        self.store = store
        self.registry = registry
        self.max_keys = max_keys
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}

    async def handle(self, row: tuple) -> None:
        """Runs a `due` row `(workflow, case_id, reason)`, if `due` still lists the case once its lock is
        free."""
        workflow, case_id, reason = row
        lock = self._locks.setdefault((workflow, case_id), asyncio.Lock())
        async with lock:
            if not self.engine.mirrors["due"].indexed[(workflow, case_id)]:
                return
            with span("invoke", workflow=workflow, case_id=case_id, reason=reason) as s:
                rounds = [0]
                try:
                    await self.run(workflow, case_id, reason, rounds)
                finally:
                    s.set_attribute("mz_workflows.runs", 1)
                    s.set_attribute("mz_workflows.rounds", rounds[0])

    async def _read(self, snapshot: dict[str, str | None], frontier: int, keys: list[str]) -> None:
        """Adds the keys `snapshot` does not know yet, as their text or None when absent, as of `frontier`.
        `current` holds an `events_since:` key only once a run read it, so one it lacks is sliced from its
        `events:` key, as `current` will hold it."""
        names = self.engine.names
        wanted = list(dict.fromkeys(k for k in keys if k not in snapshot))
        sliced = []
        with span("fetch", keys=len(wanted)):
            values = await self.engine.read([names.name(k) for k in wanted], frontier)
        for k, v in zip(wanted, values, strict=True):
            if v != NULL:
                snapshot[k] = names.wire(v)
            elif k.startswith("events_since:"):
                sliced.append(k)
            else:
                snapshot[k] = None
        sources = [events_since_source(k) for k in sliced]
        found = await self.engine.read([names.name(source) for source, _ in sources], frontier)
        for k, (_, start), events in zip(sliced, sources, found, strict=True):
            rest = [] if events == NULL else wire.loads(names.wire(events))[start:]
            snapshot[k] = wire.dumps(rest) if rest else None

    async def run(self, workflow: str, case_id: str, reason: str, rounds: list[int] | None = None) -> InvokeResponse:
        """Runs the case to a recorded run and returns the run's response. Raises ProtocolViolation when the
        response fails verification, and lets endpoint errors propagate; nothing is recorded then. Each round
        sent adds one to `rounds[0]`, when given."""
        wf = self.registry.workflow(workflow)
        endpoint = self.registry.endpoint_for(workflow, None)
        prev = self.store.newest(workflow, case_id)
        version = (prev.version if prev else 0) + 1
        prev_reads = [r["key"] for r in prev.reads] if prev else []
        prev_ready = {e["effect_id"]: e["ready_at"] for e in prev.effects} if prev else {}
        timers = self.store.timers(workflow, case_id)
        held: dict[tuple[str, str | None], tuple[str | None, str]] = {}  # (key, scope) -> (val, first run)
        # After a quiet stretch no tick has moved `now`; `read_at`, and every `ready_at` set from it, must
        # not lag the wall clock.
        await self.engine.fresh(FRESH_MS)
        frontier = self.engine.pin()
        try:
            read_at = self.engine.ms(frontier - 1)
            snapshot: dict[str, str | None] = {}
            keys = input_keys(wf, case_id)
            await self._read(snapshot, frontier, [*keys, *prev_reads])
            if prev is not None:
                moves = moved(
                    workflow=workflow,
                    case_id=case_id,
                    status=prev.status,
                    suspended_on=prev.suspended_on,
                    ended=[d["scope"] for d in prev.scopes],
                    premises=[(r["key"], r["scope"], r["val"]) for r in prev.reads if r.get("premise", True)],
                    now=snapshot,
                    sealed=lambda scope: (workflow, case_id, scope) in self.store.seals,
                )
                held = {
                    (r["key"], r["scope"]): (r["val"], r.get("ref") or prev.run_id)
                    for r in prev.reads
                    if not r.get("premise", True) and holds(r["scope"], moves)
                }
            invocation_id = str(uuid.uuid4())
            rnd = 0
            while True:
                rnd += 1
                snap = Snapshot(
                    values={k: wire.loads(v) for k, v in snapshot.items() if v is not None},
                    absent=sorted(k for k, v in snapshot.items() if v is None),
                )
                req = InvokeRequest(
                    protocol=PROTOCOL_VERSION,
                    invocation_id=invocation_id,
                    round=rnd,
                    code_version=endpoint.loaded.code_version,
                    workflow=workflow,
                    case_id=case_id,
                    reason=reason,
                    read_at=read_at,
                    snapshot=snap,
                    timers=timers,
                    held=[
                        Held(key=k, scope=sc, value=None if v is None else wire.loads(v), absent=v is None)
                        for (k, sc), (v, _) in held.items()
                    ],
                )
                if rounds is not None:
                    rounds[0] += 1
                with span("round", round=rnd, keys=len(snapshot)) as rs:
                    res = await endpoint.invoke(req)
                    rs.set_attribute("mz_workflows.status", res.status)
                if res.status != "needs":
                    break
                fresh = [k for k in res.missing if k not in snapshot]
                if not fresh:
                    raise RuntimeError(f"{workflow}/{case_id}: a round learned no new key")
                if len(snapshot) + len(fresh) > self.max_keys:
                    raise RuntimeError(f"{workflow}/{case_id}: read more than {self.max_keys} keys")
                await self._read(snapshot, frontier, fresh)
        finally:
            self.engine.unpin(frontier)
        problems = verify_invoke(endpoint.loaded, req, res)
        if problems:
            raise ProtocolViolation(f"{workflow}/{case_id}: {problems}")
        with span("record"):
            await self._record(endpoint, req, res, snapshot, version, prev_ready, timers, keys, held)
        for entry in res.logs:
            log.log(
                logging.getLevelNamesMapping()[entry.level.upper()],
                "%s/%s: %s %s",
                workflow,
                case_id,
                entry.msg,
                entry.fields,
            )
        return res

    async def _record(
        self,
        endpoint: EndpointClient,
        req: InvokeRequest,
        res: InvokeResponse,
        snapshot: dict[str, str | None],
        version: int,
        prev_ready: dict[str, int],
        timers: dict[str, int],
        input_keys_: list[str],
        held: dict[tuple[str, str | None], tuple[str | None, str]],
    ) -> None:
        manifest = endpoint.loaded
        inputs = [None if (v := snapshot.get(k)) is None else wire.loads(v) for k in input_keys_]
        wf = manifest.workflow(req.workflow)
        case_input = inputs[0] if wf is None or wf.cases is None else dict(zip(wf.cases.columns, inputs, strict=True))
        run = Run(
            run_id=uuid.uuid4().hex,
            workflow=req.workflow,
            case_id=req.case_id,
            version=version,
            status=res.status,
            finished=res.finished,
            output=res.output if res.status == "done" else None,
            error=None if res.error is None else f"{res.error.type}: {res.error.message}",
            reason=req.reason,
            read_at=req.read_at,
            at=self.engine.write_time(),
            code_version=req.code_version,
            input=case_input,
            logs=[e.model_dump(mode="json") for e in res.logs],
            sleeps_until=res.sleeps_until,
            suspended_on=list(res.suspended_on),
        )
        for r in res.reads:
            kept = None if r.premise else held.get((r.key, r.scope))
            run.reads.append(
                {
                    "key": r.key,
                    "val": snapshot.get(r.key) if kept is None else kept[0],
                    "ref": r.ref if kept is None else kept[1],
                    "fire_at": r.fire_at,
                    "scope": r.scope,
                    "premise": r.premise,
                }
            )
        for e in res.effects:
            action = manifest.action(e.action)
            assert action is not None  # verify_invoke checked that the endpoint declares every effect's action.
            settle = action.settle_ms
            run.effects.append(
                {
                    "effect_id": e.effect_id,
                    "action": e.action,
                    "key": e.key,
                    "args": e.args,
                    "ready_at": prev_ready.get(e.effect_id, req.read_at + settle),
                    "spend": [sp.model_dump() for sp in e.spend],
                    "compensates": e.compensates,
                    "issue": e.issue,
                    "reissue_of": e.reissue_of,
                    "scope": e.scope,
                    "workflow": req.workflow,
                    "mode": e.mode,
                    "commit_after_ms": e.commit_after_ms,
                    "commit_at_ms": e.commit_at_ms,
                    "obligation": e.obligation,
                    "asked": e.asked,
                }
            )
        for c in res.children:
            run.children.append(
                {
                    "workflow": c.workflow,
                    "case_id": c.case_id,
                    "input": c.input,
                    "retain_ms": c.retain_ms,
                    "scope": c.scope,
                }
            )
        for d in res.scopes_done:
            run.scopes.append({"scope": d.scope, "output": d.output, "input": d.input})
        requests: list[Request] = []
        at = self.engine.write_time()
        for c in res.calls:
            if c.fingerprint not in self.store.requests:
                requests.append(
                    Request(req.workflow, c.fingerprint, c.kind, _call_request(req, c), at, req.code_version)
                )
        for a in res.approvals:
            request = {
                "case": req.case_id,
                "name": a.name,
                "queue": a.queue,
                "show": a.show,
                "material": a.material,
                **({} if a.scope is None else {"scope": a.scope}),
            }
            old = self.store.requests.get(a.fingerprint)
            if old is None or old.request != request:
                requests.append(Request(req.workflow, a.fingerprint, "person", request, at, req.code_version))
        moved = {r.key: r.fire_at for r in res.reads if r.fire_at is not None and timers.get(r.key) != r.fire_at}
        await self.engine.write(self.store.record_run(run, requests, moved))
        log.debug("%s/%s v%d: %s", req.workflow, req.case_id, version, res.status)


class DdirCaller(Caller):
    """Answers open observations and records their results in the engine."""

    def __init__(self, engine: Engine, store: Store, registry: Registry, *, error_retry: timedelta) -> None:
        super().__init__(None, registry, error_retry=error_retry)
        self.engine = engine
        self.store = store

    async def _answer(self, row: tuple) -> None:
        workflow, fingerprint = row
        request = dict(self.store.requests[fingerprint].request)
        for f in ("case", "scope"):
            request.pop(f, None)
        result, error, expires = await self._observe(workflow, fingerprint, ObserveCall.model_validate(request))
        if error is not None:
            expires = self.error_retry_ms
        await self.engine.write(self.store.record_result(fingerprint, result, error, expires))


class Effects:
    """Executes the effects the dataflow admits."""

    def __init__(self, engine: Engine, store: Store, registry: Registry) -> None:
        self.engine = engine
        self.store = store
        self.registry = registry

    async def handle(self, row: tuple) -> None:
        """Writes the `attempting` row of an `admitted` row `(effect_id, action, key, replaces, update)`,
        which ends its grant, and executes the effect once that row is logged and visible. The row records
        the ended effects of its key that `admitted_ended` lists for the grant. An effect whose grant
        replaces a confirmed effect calls the update action the grant names, and its confirmation
        compensates the replaced effect."""
        effect_id, action, key, replaces, update = row
        effect = self._effect(effect_id, action, key)
        if replaces is not None:
            effect.update(replaces=replaces, via=update)
        ended = sorted(gone for eff, gone in self.engine.mirrors["admitted_ended"].snapshot() if eff == effect_id)
        log.info("effect %s %s admitted", action, key)
        await self.engine.write(self.store.record_outbox(effect, "attempting", admission=True, ended=ended))
        await self._execute(effect, attempt=1)

    async def refuse(self, row: tuple) -> None:
        """Writes the `failed` row of a `refused` row `(effect_id, action, key, budget)`, which ends its refusal.
        The program refused the effect for a budget declared with on_exceed "fail": nothing was sent, so
        `failed` is the truth, and the error names the budget."""
        effect_id, action, key, budget = row
        effect = self._effect(effect_id, action, key)
        log.info("effect %s %s refused: over budget %s", action, key, budget)
        await self.engine.write(self.store.record_outbox(effect, "failed", error=f"{BUDGET_EXCEEDED}{budget}"))

    def _effect(self, effect_id: str, action: str, key: str) -> dict:
        """The effect as the newest run that declared it declared it."""
        e = self.store.declared(effect_id)
        if e is None:
            raise LookupError(f"no run declared effect {effect_id}")
        return {
            "effect_id": effect_id,
            "action": action,
            "key": key,
            "args": e["args"],
            "workflow": e["workflow"],
            "compensates": e.get("compensates"),
        }

    def _confirm(self, eff: dict, result: Any) -> list:
        """The `confirmed` row of `eff`, and when it compensates an effect, that effect's `compensated` row with
        the result it was confirmed with, in one write."""
        rows = self.store.record_outbox(eff, "confirmed", result=result)
        target_id = eff.get("compensates") or eff.get("replaces")
        if target_id and self.store.outbox.get(target_id):
            last = self.store.outbox[target_id][-1]
            if last["state"] != "compensated":
                target = {k: last[k] for k in ("effect_id", "action", "key", "args", "workflow")}
                target["compensates"] = last.get("compensates")
                rows += self.store.record_outbox(
                    target,
                    "compensated",
                    result=self.store.confirmed_result(target_id),
                    auto=bool(eff.get("replaces")) or str(eff.get("workflow", "")).startswith(AUTO_UNDO),
                    released_by="update" if eff.get("replaces") else "undo",
                )
        return rows

    async def recover(self) -> list[asyncio.Task]:
        """Finishes the effects a previous runtime left `attempting`, as the Materialize runtime's recovery
        does: an attempt the restart cut off is a lost response, so an idempotent one is sent again with the
        same key while its window from the first attempt is open, and any other goes to `unknown`. Returns
        the tasks resuming effects."""
        tasks = []
        for effect_id, rows in list(self.store.outbox.items()):
            last = rows[-1]
            if last["state"] != "attempting":
                continue
            eff = {
                k: last.get(k)
                for k in ("effect_id", "action", "key", "args", "workflow", "compensates", "replaces", "via")
                if k in last
            }
            decl, _ = self.registry.action(last["action"])
            attempts = [r["at"] for r in rows if r["state"] == "attempting"]
            if isinstance(decl.idempotency, Idempotent) and self.engine.now() - min(attempts) < decl.idempotency.ttl_ms:
                log.info("recovering %s %s: retrying with the same idempotency key", eff["action"], eff["key"])

                async def resume(eff: dict = eff, n: int = len(attempts) + 1, first: int = min(attempts)) -> None:
                    await self.engine.write(self.store.record_outbox(eff, "attempting"))
                    await self._execute(eff, n, first=first, uncertain=True)

                tasks.append(asyncio.create_task(resume(), name=f"recover:{effect_id}"))
            else:
                await self.engine.write(self.store.record_outbox(eff, "unknown", error="runtime restarted mid-attempt"))
                log.warning("effect %s %s unknown: runtime restarted mid-attempt", eff["action"], eff["key"])
        return tasks

    async def _execute(self, eff: dict, attempt: int, *, first: int | None = None, uncertain: bool = False) -> None:
        """Calls the action for an admitted effect, whose `attempting` row for this attempt is written, until it
        reaches a final outbox state, as the Materialize runtime's Effects.execute does. `first` is the time of
        its first attempt, and `uncertain` whether an earlier attempt may have run. A lost response does not
        read `retry.max_attempts`: only the window bounds sending it again."""
        decl, client = self.registry.action(eff["action"])
        idempotent = isinstance(decl.idempotency, Idempotent)
        first = self.engine.now() if first is None else first
        replaced = None
        if eff.get("replaces") and eff.get("via"):
            prior = self.store.confirmed_result(eff["replaces"])
            replaced = Replaced(action=eff["action"], effect_id=eff["replaces"], result=prior)
        lost_in_a_row = 0
        while True:
            try:
                res = await client.act(
                    ActRequest(
                        protocol=PROTOCOL_VERSION,
                        workflow=eff["workflow"],
                        action=eff.get("via") or eff["action"],
                        effect_id=eff["effect_id"],
                        idempotency_key=eff["effect_id"],
                        args=eff["args"],
                        attempt=attempt,
                        replaces=replaced,
                    )
                )
                if isinstance(res, Ok):
                    await self.engine.write(self._confirm(eff, res.result))
                    log.info("effect %s %s confirmed", eff["action"], eff["key"])
                    return
                last, error, lost = res.error_class, f"{res.error.type}: {res.error.message}", False
            except httpx.HTTPError as e:
                last, error, lost = "unknown", f"{type(e).__name__}: {e}", True
            uncertain = uncertain or last == "unknown"
            retry = lost or (last != "permanent" and attempt < decl.retry.max_attempts)
            if retry and uncertain:
                retry = idempotent and self.engine.now() - first < decl.idempotency.ttl_ms
            if not retry:
                final = "unknown" if uncertain else "failed"
                await self.engine.write(self.store.record_outbox(eff, final, error=error))
                log.warning("effect %s %s %s: %s", eff["action"], eff["key"], final, error)
                return
            if lost:
                lost_in_a_row += 1
                floor = max(decl.retry.backoff_ms / 1000, LOST_BACKOFF)
                await asyncio.sleep(min(floor * 2 ** (lost_in_a_row - 1), LOST_BACKOFF_CAP))
            else:
                lost_in_a_row = 0
                await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (attempt - 1))
            attempt += 1
            await self.engine.write(self.store.record_outbox(eff, "attempting"))


class Seals:
    """Follows the seals the program grants: logs each one as it appears, ahead of any later write, and
    writes the `checkpoint:` value an iteration's seal moves, and the rows `push` gives it for other grants."""

    def __init__(self, engine: Engine, store: Store) -> None:
        self.engine = engine
        self.store = store
        self._rows: list = []
        self._more = asyncio.Event()

    def appeared(self, row: tuple, present: bool) -> None:
        """A `seals` row `(workflow, case_id, scope, run_id, epoch)`. Called as the tick that closed its epoch
        returns, so it is logged before the runtime writes anything after seeing it."""
        if present:
            self._rows += self.store.granted_seal(*row)
            self._more.set()

    def push(self, rows: list) -> None:
        """Rows to write after a grant the program made, such as the `obligation:` value of a commitment."""
        if rows:
            self._rows += rows
            self._more.set()

    def busy(self) -> bool:
        return bool(self._rows)

    async def run(self) -> None:
        while True:
            await self._more.wait()
            self._more.clear()
            rows, self._rows = self._rows, []
            if rows:
                await self.engine.write(rows)


@dataclass
class DdirConfig:
    """What `RuntimeConfig` holds that applies to ddir, and `epoch_ms`, the logical time one epoch stands
    for. `server` is a running `DdirServer` to use, else the runtime starts one."""

    endpoints: list[EndpointClient]
    server: DdirServer | None = None
    epoch_ms: int = 1
    invoke_concurrency: int = 16
    call_concurrency: int = 128
    effect_concurrency: int = 32
    max_keys: int = 10_000
    error_retry: timedelta = timedelta(minutes=5)
    wal: str | None = None  # A write-ahead log: replayed on start, appended to after.
    wal_sync: bool = True  # Whether a write waits for its log records to be fsynced.


class DdirRuntime:
    """Runs the loops until one fails. `started` is set once the engine is installed and every mirror has
    its first snapshot."""

    def __init__(self, config: DdirConfig) -> None:
        self.config = config
        self.registry = Registry(list(config.endpoints))
        self.server = config.server
        self.engine: Engine | None = None
        self.store: Store | None = None
        self.started = asyncio.Event()
        self.queues: list[WorkQueue] = []
        self._derived_at: tuple[int, ...] = ()
        self.seals: Seals | None = None

    async def run(self) -> None:
        cfg = self.config
        own_server = self.server is None
        if own_server:
            self.server = await asyncio.to_thread(DdirServer)
        await self.registry.load()
        engine = Engine(self.server.port, epoch_ms=cfg.epoch_ms)
        names = engine.names
        text = names.text

        def due(k: Any, v: Any) -> tuple:
            reason = v[0]
            return (text(k[0]), text(k[1]), "new case" if reason == NULL else "read " + text(reason))

        await engine.start(
            {
                "due": due,
                "open_calls": lambda k, v: (text(v[0]), text(k[0])),
                "seals": lambda k, v: (text(k[0]), text(k[1]), text(k[2]), text(v[0]), v[1]),
                "approvals": lambda k, v: (text(k[0]), text(v[0]), text(v[1])),
                "asked_approvals": lambda k, v: (text(k[0]), text(v[0]), text(v[1])),
                "case_results": lambda k, v: (text(k[0]), text(k[1]), v[0], text(v[1])),
                "admitted": lambda k, v: (
                    text(k[0]),
                    text(v[0]),
                    text(v[1]),
                    names.text_or_none(v[2]),
                    names.text_or_none(v[3]),
                ),
                "admitted_ended": lambda k, v: (text(k[0]), text(k[1])),
                "commitments": lambda k, v: (text(k[0]),),
                "waits": lambda k, v: (text(k[0]), text(v[0]), text(v[1])),
                "undo_waits": lambda k, v: (text(k[0]),),
                "refused": lambda k, v: (text(k[0]), text(v[0]), text(v[1]), text(v[2])),
                "cases": lambda k, v: (text(k[0]), text(k[1])),
                "orphans": lambda k, v: (text(k[0]), v[0]),
                "voided": lambda k, v: (text(k[0]), text(k[1]), text(k[2])),
                "undoable": lambda k, v: (text(k[0]), text(k[1]), text(k[2]), v[0]),
                "undo_open": lambda k, v: (text(k[0]), text(k[1]), text(k[2]), v[0]),
                "case_outputs": lambda k, v: (text(k[0]), text(k[1]), text(v[0])),
            },
            {"due": lambda r: r[:2]},
        )
        self.engine = engine
        self.store = store = Store(engine)
        # Seals are followed before anything is written: the program may grant one in any tick, the replay's
        # included, and each must be logged.
        seals = Seals(engine, store)
        engine.mirrors["seals"].listeners.append(seals.appeared)
        engine.mirrors["commitments"].listeners.append(
            lambda row, present: seals.push(store.granted_commitment(row[0])) if present else None
        )
        engine.mirrors["waits"].listeners.append(lambda row, present: store.granted_wait(row[0]) if present else None)
        self.seals = seals
        # A replayed stay keeps its grace, so the graces are known before the replay.
        store.graces = {w.name: w.grace_ms for m in self.registry.manifests for w in m.workflows if w.cases}
        wal = None if cfg.wal is None else Wal(cfg.wal, sync=cfg.wal_sync)
        if wal is not None:
            restored = store.replay(wal.read())
            store.wal = wal
            engine.before_send = wal.commit
            await engine.write(restored)  # One tick: each row carries its logical times in its columns.
            log.info("replayed %d engine rows from %s", len(restored), cfg.wal)
        await engine.write(
            [("workflows", (names.name(w),), (), 1) for w in self._workflows()]
            + store.manifest_rows(self.registry.manifests)
        )
        invoker = Invoker(engine, store, self.registry, max_keys=cfg.max_keys)
        caller = DdirCaller(engine, store, self.registry, error_retry=cfg.error_retry)
        effects = Effects(engine, store, self.registry)

        async def now() -> int:
            return engine.frontier - 1

        m = engine.mirrors
        self.queues = [
            WorkQueue("invoke", m["due"], lambda r: r[:2], invoker.handle, now=now, concurrency=cfg.invoke_concurrency),
            WorkQueue(
                "call", m["open_calls"], lambda r: r[1], caller.handle, now=now, concurrency=cfg.call_concurrency
            ),
            WorkQueue(
                "effect", m["admitted"], lambda r: r[0], effects.handle, now=now, concurrency=cfg.effect_concurrency
            ),
            WorkQueue(
                "refuse", m["refused"], lambda r: r[0], effects.refuse, now=now, concurrency=cfg.effect_concurrency
            ),
        ]
        tasks = [asyncio.create_task(q.run(), name=f"queue:{q.name}") for q in self.queues]
        tasks.append(asyncio.create_task(self._derive(), name="derive"))
        tasks.append(asyncio.create_task(seals.run(), name="seals"))
        recovering = await effects.recover()
        self.started.set()
        log.info("ddir runtime started: %d endpoints", len(self.registry.clients))
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            for t in done:
                t.result()
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for t in recovering:
                t.cancel()
            await caller.close()
            await engine.close()
            if wal is not None:
                wal.close()
            await self.registry.close()
            if own_server and self.server is not None:
                self.server.stop()

    def _workflows(self) -> list[str]:
        return sorted({w.name for m in self.registry.manifests for w in m.workflows})

    _DERIVED_FROM = ("cases", "orphans", "voided", "undoable", "undo_open")

    def _derived_versions(self) -> tuple[int, ...]:
        assert self.engine is not None
        return tuple(self.engine.mirrors[n].version for n in self._DERIVED_FROM)

    async def _derive(self) -> None:
        """Feeds the `values` the program's outputs imply (Store.derived_rows) whenever those outputs change."""
        assert self.engine is not None and self.store is not None
        m = self.engine.mirrors
        while True:
            await self.engine.ticked.wait()
            self.engine.ticked.clear()
            seen = self._derived_versions()
            if seen == self._derived_at:
                continue
            rows = self.store.derived_rows(
                [r for r in m["cases"].snapshot()],
                dict(m["orphans"].snapshot()),
                set(m["voided"].snapshot()),
                m["undoable"].snapshot(),
                m["undo_open"].snapshot(),
            )
            if rows:
                await self.engine.write(rows)
            self._derived_at = seen

    def busy(self) -> bool:
        derived = self.engine is not None and self._derived_versions() != self._derived_at
        sealing = self.seals is not None and self.seals.busy()
        return derived or sealing or any(q.busy() for q in self.queues)

    async def write(self, rows: list) -> int:
        assert self.engine is not None
        return await self.engine.write(rows)

    async def idle(self, timeout: float) -> None:
        """Waits until every write so far is visible and no queue has work, twice in a row."""
        assert self.engine is not None
        deadline = time.monotonic() + timeout
        quiet = 0
        while quiet < 2:
            if time.monotonic() > deadline:
                raise TimeoutError("the ddir runtime did not settle")
            await self.engine.sync()
            quiet = 0 if self.busy() else quiet + 1
            await asyncio.sleep(0.02)
