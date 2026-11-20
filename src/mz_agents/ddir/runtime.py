"""The runtime on the ddir engine: the same loops as the Materialize runtime, over the engine's mirrors.

    due          -> Invoker  (run a case's body)
    open_calls   -> Caller   (answer a tool call)
    eligible     -> Effects  (admit and execute an effect)

Admission and sealing are decided in the dataflow. To admit an effect the runtime writes an admission
request and reads `admitted`, which holds, per (action, key), the first request whose effect is eligible
in the epoch it lands. The runtime then writes the effect's `attempting` row and withdraws the request in
one epoch, and calls the action. Nothing is reserved, rechecked or released, and two requests for one key
never both win. The program seals on its own: it grants every scope sealable at an epoch and holds the
seal from the next epoch on. The runtime journals each grant it sees, before it acts on anything of a
later epoch, so a restored log brings every seal back as it was.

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

from mz_agents.ddir.codec import NULL
from mz_agents.ddir.dispatch import DeltaQueue
from mz_agents.ddir.engine import CASE_SCOPE, Engine
from mz_agents.ddir.server import DdirServer
from mz_agents.ddir.store import Request, Run, Store, Wal
from mz_agents.protocol import (
    PROTOCOL_VERSION,
    ActRequest,
    InvokeRequest,
    InvokeResponse,
    Ok,
    Snapshot,
    verify_invoke,
    wire,
)
from mz_agents.protocol.keys import events_since_source
from mz_agents.protocol.models import Idempotent, ToolCallRequest
from mz_agents.runtime.caller import Caller
from mz_agents.runtime.endpoints import EndpointClient, Registry
from mz_agents.runtime.invoker import ProtocolViolation, _call_request, input_keys
from mz_agents.runtime.watch import WorkQueue

log = logging.getLogger("mz_agents.ddir")

REPLAY_CHUNK = 20_000  # Rows per feed when restoring a log.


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
            await self.run(workflow, case_id, reason)

    def _read(self, snapshot: dict[str, str | None], ids: dict[str, int], frontier: int, keys: list[str]) -> None:
        """Adds the keys `snapshot` does not know yet, as their text or None when absent, as of `frontier`, and
        to `ids` the integer `current` holds for each, which the run records as the value it read.
        An event stream's value in `current` is its count, so an `events:` or `events_since:` key, and a race
        an event won, is rendered from the payloads the store holds, at the stream's count as of `frontier`.
        `current` holds an `events_since:` key only once a run read it, so every tail is cut from its stream,
        and its integer is the count it will hold. A value the program derives is rendered from its parts."""
        names = self.engine.names
        current, parts = self.engine.current, self.engine.parts
        for k in keys:
            if k in snapshot:
                continue
            n = names.name(k)
            v = current.get(n, frontier)
            ids[k] = v
            if k.startswith("events:"):
                snapshot[k] = self.store.stream_text(k, 0, v)
            elif k.startswith("events_since:"):
                source, start = events_since_source(k)
                count = current.get(names.name(source), frontier)
                snapshot[k] = self.store.stream_text(source, start, count)
                ids[k] = NULL if snapshot[k] is None else count - start
            elif v == NULL:
                snapshot[k] = None
            elif (p := parts.get(n, frontier)) != NULL:
                snapshot[k] = wire.dumps(self.store.derived_value(k, p))
            elif not names.known(v) and self.store.refs.get(k, "").startswith("events:"):
                snapshot[k] = self.store.stream_text(self.store.refs[k], 0, v)
            else:
                snapshot[k] = names.wire(v)

    async def run(self, workflow: str, case_id: str, reason: str) -> InvokeResponse:
        """Runs the case to a recorded run and returns the run's response. Raises ProtocolViolation when the
        response fails verification, and lets endpoint errors propagate; nothing is recorded then."""
        wf = self.registry.workflow(workflow)
        endpoint = self.registry.endpoint_for(workflow, None)
        prev = self.store.newest(workflow, case_id)
        version = (prev.version if prev else 0) + 1
        prev_reads = [r["key"] for r in prev.reads] if prev else []
        prev_ready = {e["effect_id"]: e["ready_at"] for e in prev.effects} if prev else {}
        timers = self.store.timers(workflow, case_id)
        current = self.engine.current
        frontier = current.pin()
        self.engine.parts.pin()
        try:
            read_at = self.engine.ms(frontier - 1)
            snapshot: dict[str, str | None] = {}
            ids: dict[str, int] = {}
            keys = input_keys(wf, case_id)
            self._read(snapshot, ids, frontier, [*keys, *prev_reads])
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
                    code_version=endpoint.manifest.code_version,
                    workflow=workflow,
                    case_id=case_id,
                    reason=reason,
                    read_at=read_at,
                    snapshot=snap,
                    timers=timers,
                )
                res = await endpoint.invoke(req)
                if res.status != "needs":
                    break
                fresh = [k for k in res.missing if k not in snapshot]
                if not fresh:
                    raise RuntimeError(f"{workflow}/{case_id}: a round learned no new key")
                if len(snapshot) + len(fresh) > self.max_keys:
                    raise RuntimeError(f"{workflow}/{case_id}: read more than {self.max_keys} keys")
                self._read(snapshot, ids, frontier, fresh)
        finally:
            current.unpin(frontier)
            self.engine.parts.unpin(frontier)
        problems = verify_invoke(endpoint.manifest, req, res)
        if problems:
            raise ProtocolViolation(f"{workflow}/{case_id}: {problems}")
        await self._record(endpoint, req, res, snapshot, ids, version, prev_ready, timers, keys)
        for entry in res.logs:
            log.log(
                logging.getLevelName(entry.level.upper()), "%s/%s: %s %s", workflow, case_id, entry.msg, entry.fields
            )
        return res

    async def _record(
        self,
        endpoint: EndpointClient,
        req: InvokeRequest,
        res: InvokeResponse,
        snapshot: dict[str, str | None],
        ids: dict[str, int],
        version: int,
        prev_ready: dict[str, int],
        timers: dict[str, int],
        input_keys_: list[str],
    ) -> None:
        manifest = endpoint.manifest
        inputs = [wire.loads(snapshot[k]) if snapshot.get(k) is not None else None for k in input_keys_]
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
        )
        for r in res.reads:
            run.reads.append(
                {
                    "key": r.key,
                    "val": snapshot.get(r.key),
                    "id": ids.get(r.key, NULL),
                    "ref": r.ref,
                    "fire_at": r.fire_at,
                    "scope": r.scope,
                }
            )
        for e in res.effects:
            settle = manifest.action(e.action).settle_ms
            run.effects.append(
                {
                    "effect_id": e.effect_id,
                    "action": e.action,
                    "key": e.key,
                    "args": e.args,
                    "ready_at": prev_ready.get(e.effect_id, req.read_at + settle),
                    "value": e.value,
                    "compensates": e.compensates,
                    "scope": e.scope,
                    "workflow": req.workflow,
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
        await self.engine.write(self.store.record_run(run, requests, moved), wait=False)
        log.debug("%s/%s v%d: %s", req.workflow, req.case_id, version, res.status)


class DdirCaller(Caller):
    """Answers open tool calls and records their results in the engine."""

    def __init__(self, engine: Engine, store: Store, registry: Registry, *, error_retry: timedelta) -> None:
        super().__init__(None, registry, error_retry=error_retry)  # type: ignore[arg-type]
        self.engine = engine
        self.store = store

    async def _answer(self, row: tuple) -> None:
        workflow, fingerprint = row
        request = dict(self.store.requests[fingerprint].request)
        for f in ("case", "scope"):
            request.pop(f, None)
        result, error, expires = await self._tool(workflow, fingerprint, ToolCallRequest.model_validate(request))
        if error is not None:
            expires = self.error_retry_ms
        await self.engine.write(self.store.record_result(fingerprint, result, error, expires), wait=False)


class Effects:
    """Admits effects through the dataflow and executes them."""

    def __init__(self, engine: Engine, store: Store, registry: Registry) -> None:
        self.engine = engine
        self.store = store
        self.registry = registry

    async def handle(self, row: tuple) -> None:
        """Asks to admit the effect of an `eligible` row `(action, key, effect_id)`, and executes it if the
        dataflow admits this request."""
        action, key, effect_id = row
        names = self.store.names
        req = self.store.request_id()
        ask = ("admit_requests", (req,), (names.name(effect_id), names.name(action), names.name(key)), 1)
        await self.engine.write([ask])
        won = (req,) in self.engine.mirrors["admitted"].rows
        effect = self._effect(effect_id, action, key)
        withdraw = [(ask[0], ask[1], ask[2], -1)]
        if not won:
            await self.engine.write(withdraw, wait=False)
            return
        log.info("effect %s %s admitted", action, key)
        await self.engine.write([*withdraw, *self.store.record_outbox(effect, "attempting")])
        await self._execute(effect, attempt=1)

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
        target_id = eff.get("compensates")
        if target_id and self.store.outbox.get(target_id):
            last = self.store.outbox[target_id][-1]
            if last["state"] != "compensated":
                target = {k: last[k] for k in ("effect_id", "action", "key", "args", "workflow")}
                target["compensates"] = last.get("compensates")
                rows += self.store.record_outbox(target, "compensated", result=self.store.confirmed_result(target_id))
        return rows

    async def recover(self) -> list[asyncio.Task]:
        """Finishes the effects a previous runtime left `attempting`, as the Materialize runtime's recovery
        does: an idempotent one is sent again with the same key while its window from the first attempt is
        open and attempts remain; any other goes to `unknown`. Returns the tasks resuming effects."""
        tasks = []
        for effect_id, rows in list(self.store.outbox.items()):
            last = rows[-1]
            if last["state"] != "attempting":
                continue
            eff = {k: last.get(k) for k in ("effect_id", "action", "key", "args", "workflow", "compensates")}
            decl, _ = self.registry.action(eff["action"])
            attempts = [r["at"] for r in rows if r["state"] == "attempting"]
            if (
                isinstance(decl.idempotency, Idempotent)
                and len(attempts) < decl.retry.max_attempts
                and self.engine.now() - min(attempts) < decl.idempotency.ttl_ms
            ):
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
        its first attempt, and `uncertain` whether an earlier attempt may have run."""
        decl, client = self.registry.action(eff["action"])
        idempotent = isinstance(decl.idempotency, Idempotent)
        first = self.engine.now() if first is None else first
        while True:
            try:
                res = await client.act(
                    ActRequest(
                        protocol=PROTOCOL_VERSION,
                        workflow=eff["workflow"],
                        action=eff["action"],
                        effect_id=eff["effect_id"],
                        idempotency_key=eff["effect_id"],
                        args=eff["args"],
                        attempt=attempt,
                    )
                )
                if isinstance(res, Ok):
                    await self.engine.write(self._confirm(eff, res.result))
                    log.info("effect %s %s confirmed", eff["action"], eff["key"])
                    return
                last, error = res.error_class, f"{res.error.type}: {res.error.message}"
            except httpx.HTTPError as e:
                last, error = "unknown", f"{type(e).__name__}: {e}"
            uncertain = uncertain or last == "unknown"
            retry = last != "permanent" and attempt < decl.retry.max_attempts
            if retry and uncertain:
                retry = idempotent and self.engine.now() - first < decl.idempotency.ttl_ms
            if not retry:
                final = "unknown" if uncertain else "failed"
                await self.engine.write(self.store.record_outbox(eff, final, error=error))
                log.warning("effect %s %s %s: %s", eff["action"], eff["key"], final, error)
                return
            await asyncio.sleep(decl.retry.backoff_ms / 1000 * 2 ** (attempt - 1))
            attempt += 1
            await self.engine.write(self.store.record_outbox(eff, "attempting"))


class SealJournal:
    """Journals the seals the program grants. A grant is in `granted` for its epoch only, so the journal
    reads every update the mirror applies, and runs as a tick applies the program's outputs, before any
    queue sees them: each seal is in the log before anything the runtime does could depend on it."""

    def __init__(self, engine: Engine, store: Store) -> None:
        self.engine = engine
        self.store = store

    def updates(self, applied: list[tuple[int, int, tuple]]) -> None:
        journaled = False
        for _, diff, (workflow, case_id, scope, run_id, epoch) in applied:
            if diff <= 0 or (workflow, case_id, scope) in self.store.seals:
                continue
            run = self.store.runs[run_id]
            if scope == CASE_SCOPE:
                output, input = run.output, run.input
            else:
                done = next(d for d in run.scopes if d["scope"] == scope)
                output, input = done["output"], done["input"]
            self.store.record_seal(workflow, case_id, scope, run_id, output, input, self.engine.ms(epoch))
            journaled = True
            log.info("%s/%s %ssealed by run %s", workflow, case_id, f"{scope} " if scope else "", run_id)
        if journaled and self.store.wal is not None:
            self.store.wal.commit()


@dataclass
class DdirConfig:
    """What `RuntimeConfig` holds that applies to ddir, and `epoch_ms`, the logical time one epoch stands
    for. `server` is a running `DdirServer` to use, else the runtime starts one."""

    endpoints: list[EndpointClient]
    server: DdirServer | None = None
    epoch_ms: int = 10
    invoke_concurrency: int = 16
    call_concurrency: int = 128
    effect_concurrency: int = 32
    seal_concurrency: int = 16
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
                "eligible": lambda k, v: (text(k[0]), text(k[1]), text(v[0])),
                "approvals": lambda k, v: (text(k[0]), text(v[0]), text(v[1])),
                "case_results": lambda k, v: (text(k[0]), text(k[1]), v[0], text(v[1])),
                "admitted": lambda k, v: k,
                "granted": lambda k, v: (text(k[0]), text(k[1]), text(k[2]), text(v[0]), v[1]),
            },
            {"due": lambda r: r[:2]},
        )
        self.engine = engine
        self.store = store = Store(engine)
        manifest = store.manifest_rows(self.registry.manifests)  # Before replay: runs read its actions' names.
        wal = None if cfg.wal is None else Wal(cfg.wal, sync=cfg.wal_sync)
        journal = SealJournal(engine, store)
        engine.mirrors["granted"].update_listeners.append(journal.updates)
        if wal is not None:
            restored = store.replay(wal.read())
            # Journaled seals first, so no scope sealed before is granted again while the rest restores.
            # The log is attached before any is fed: what the program grants while restoring is journaled.
            restored.sort(key=lambda row: row[0] != "seals")
            store.wal = wal
            engine.before_send = wal.commit
            for i in range(0, len(restored), REPLAY_CHUNK):
                await engine.write(restored[i : i + REPLAY_CHUNK])
            log.info("replayed %d engine rows from %s", len(restored), cfg.wal)
        await engine.write([("workflows", (names.name(w),), (), 1) for w in self._workflows()] + manifest)
        invoker = Invoker(engine, store, self.registry, max_keys=cfg.max_keys)
        caller = DdirCaller(engine, store, self.registry, error_retry=cfg.error_retry)
        effects = Effects(engine, store, self.registry)

        async def now() -> int:
            # The open epoch: a handler's last write may not have been waited for, and lands in it.
            return engine.epoch

        m = engine.mirrors
        self.queues = [
            DeltaQueue(
                "invoke", m["due"], lambda r: r[:2], invoker.handle, now=now, concurrency=cfg.invoke_concurrency
            ),
            DeltaQueue(
                "call", m["open_calls"], lambda r: r[1], caller.handle, now=now, concurrency=cfg.call_concurrency
            ),
            DeltaQueue(
                "effect", m["eligible"], lambda r: r[:2], effects.handle, now=now, concurrency=cfg.effect_concurrency
            ),
        ]
        tasks = [asyncio.create_task(q.run(), name=f"queue:{q.name}") for q in self.queues]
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

    def busy(self) -> bool:
        return any(q.busy() for q in self.queues)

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
