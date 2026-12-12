"""The runtime: a listener workers connect to, seven subscription loops, an effect sweep and a maintenance
timer.

    due                -> Invoker        (run a case's body)
    open_calls         -> Caller         (answer an observation)
    eligible           -> Effects        (admit and execute an effect)
    sealing            -> Sealer         (seal a case, step or iteration whose run still holds, or accept a
                                          timed wait)
    stay_changes       -> StayWriter     (record a row of a case relation arriving, leaving, coming back or
                                          departing)
    unpublished_events -> EventPublisher (give sent events their positions in their stream)
    commit_due         -> CommitWriter   (record a conversion, or a maintained effect whose commit time passed)

The Invoker also answers, through the Caller, the new calls a run waits on, and
runs the case again without waiting for `open_calls` and `due`.

It decides nothing. Materialize's views decide, and the runtime moves rows between
them and the workers connected to it. Several runtimes may run against one engine: each has
its own `owner`, and effects and seals are reserved and rechecked so that each
is admitted or sealed once.

Which code versions exist comes from the deployed set in the engine (`runtime.deploy`), read once at
start. Which of them can run work now is which workers are connected (`runtime.dispatch`): work for a
version with no worker waits, and the engine goes on without it.
"""

from __future__ import annotations

import asyncio
import logging
import ssl as ssl_module
import uuid
from dataclasses import dataclass, field
from datetime import timedelta

import psycopg

from mz_workflows.runtime.caller import Caller
from mz_workflows.runtime.db import Database, Pool, logical_now
from mz_workflows.runtime.deploy import DEFAULT_SCHEMA, deployed
from mz_workflows.runtime.dispatch import MAX_MESSAGE_BYTES, Dispatcher, Kind
from mz_workflows.runtime.effects import Effects
from mz_workflows.runtime.events import EventPublisher
from mz_workflows.runtime.invoker import Invoker
from mz_workflows.runtime.listener import listen, port_of
from mz_workflows.runtime.registry import Registry
from mz_workflows.runtime.schema import DEFAULT_RETENTION, EngineSchema
from mz_workflows.runtime.sealer import Sealer
from mz_workflows.runtime.sqltext import statements
from mz_workflows.runtime.stays import CommitWriter, StayWriter
from mz_workflows.runtime.watch import Watcher, WorkQueue

log = logging.getLogger("mz_workflows.runtime")

# Connections beyond one per invocation, for the calls, effects and seals that each write briefly.
POOL_HEADROOM = 16


@dataclass
class RuntimeConfig:
    """`invoke_concurrency`, `call_concurrency`, `effect_concurrency` and `seal_concurrency` cap the handlers
    in flight on each work queue; `effect_concurrency` also caps the effects recovery and the sweep work on at
    once. An invocation holds a database connection throughout, so the pool has `invoke_concurrency` connections
    plus headroom for the short writes of the other queues. `max_fetches` and `max_hold` (seconds) bound one
    invocation's read transaction, and `max_keys` the distinct keys it may learn. `maintenance_every` of None
    disables the maintenance timer. Maintenance archives a sealed case `retention` after it sealed, or once
    its retained result expired (`ctx.child(retain=)`), when its effects are settled: keep `retention` longer
    than every budget window and every wait a reader of its result may have. Every `sweep`, effects in
    `stuck_effects` that no task of this runtime is working on are recovered. An observable error result
    expires after `error_retry`, and the call opens again while a run still awaits it. When a run waits only
    on observations it made for the first time, its invocation answers them inline and runs the case
    again at once, up to `eager_calls` calls and `eager_time` per invocation. `eager_calls=0` leaves every
    call to the `open_calls` loop.

    `listen` is the `(host, port)` workers connect to, port 0 for a free one; None accepts no network
    connection, for a process that hands the dispatcher its connections itself. `token` is the bearer token
    a worker must present, required unless the host is loopback, and `tls` serves `wss://`. The runtime
    keeps at most `invoke_concurrency` invocations in flight across all connections, and at most
    `call_concurrency` observations and `effect_concurrency` actions on one connection, fewer where the
    worker declared a lower ceiling. On each connection it adapts the invocations in flight to the share of
    their time bodies spend waiting on fetches, plus `invoke_headroom`. A worker is given
    `item_deadline` to answer an item, and an item with no answer after `item_timeout` is lost. No message
    larger than `max_message_bytes` is sent or accepted."""

    url: str
    listen: tuple[str, int] | None = None
    token: str | None = None
    tls: ssl_module.SSLContext | None = None
    schema: str = DEFAULT_SCHEMA
    invoke_concurrency: int = 16
    invoke_headroom: int = 2
    call_concurrency: int = 128
    effect_concurrency: int = 32
    seal_concurrency: int = 16
    max_fetches: int = 8
    max_hold: float = 5.0
    maintenance_every: timedelta | None = timedelta(minutes=5)
    retention: timedelta = DEFAULT_RETENTION
    sweep: timedelta = timedelta(seconds=60)
    error_retry: timedelta = timedelta(minutes=5)
    eager_calls: int = 4
    eager_time: timedelta = timedelta(seconds=30)
    max_keys: int = 10_000
    item_deadline: timedelta = timedelta(seconds=48)
    item_timeout: timedelta = timedelta(seconds=60)
    max_message_bytes: int = MAX_MESSAGE_BYTES
    extra: dict = field(default_factory=dict)


class Runtime:
    """Runs the loops until one of them fails. `listening` is set once the deployed set is loaded and
    workers can connect, with `port` the port they connect to, and `started` once every watcher has its
    first snapshot. `owner` is a fresh ID for this runtime, written on the outbox and seal rows it writes."""

    def __init__(self, config: RuntimeConfig) -> None:
        self.config = config
        self.owner = uuid.uuid4().hex
        self.db = Database(config.url, config.schema)
        self.registry = Registry()
        self.dispatcher = Dispatcher(
            lambda digest: self.registry.pool_of(digest),
            limits={
                Kind.INVOKE: config.invoke_concurrency,
                Kind.OBSERVE: config.call_concurrency,
                Kind.ACT: config.effect_concurrency,
            },
            max_message_bytes=config.max_message_bytes,
            deadline=config.item_deadline.total_seconds(),
            timeout=config.item_timeout.total_seconds(),
            max_fetches=config.max_fetches,
            max_keys=config.max_keys,
            max_hold=config.max_hold,
            headroom=config.invoke_headroom,
        )
        self.pool = Pool(self.db, config.invoke_concurrency + POOL_HEADROOM)
        self.listening = asyncio.Event()
        self.started = asyncio.Event()
        self.port: int | None = None
        self.queues: list[WorkQueue] = []
        self.watchers: tuple[Watcher, ...] = ()
        self.effects: Effects | None = None

    async def run(self) -> None:
        """Loads the deployed set, starts listening for workers, recovers mid-flight seals, runs the loops,
        and recovers mid-flight effects beside them.

        Raises NotDeployed when the schema holds no engine. When a loop raises, the others are cancelled,
        every worker connection is closed with code 1012, and its exception propagates. A deploy drops the
        views the loops subscribe to and may change the deployed set, so a runtime must be restarted after
        one."""
        cfg = self.config
        self.registry = Registry(await asyncio.to_thread(self._deployed))
        server = None
        if cfg.listen is not None:
            server = await listen(self.dispatcher, *cfg.listen, token=cfg.token, ssl=cfg.tls)
            self.port = port_of(server)
            log.info("listening for workers on %s:%d", cfg.listen[0], self.port)
        self.listening.set()
        tasks: list[asyncio.Task] = []
        caller: Caller | None = None
        effects: Effects | None = None
        try:
            await self._pin_single_versions()
            effects = self.effects = Effects(
                self.pool, self.registry, self.dispatcher, self.owner, concurrency=cfg.effect_concurrency
            )
            sealer = Sealer(self.pool, self.owner)
            await sealer.recover()

            caller = Caller(self.pool, self.registry, self.dispatcher, error_retry=cfg.error_retry)
            # The pool has more connections than invocations run at once, so inline calls can record results.
            invoker = Invoker(
                self.db,
                self.pool,
                self.registry,
                self.dispatcher,
                max_fetches=cfg.max_fetches,
                max_hold=cfg.max_hold,
                max_keys=cfg.max_keys,
                owner=self.owner,
                caller=caller,
                eager_calls=cfg.eager_calls,
                eager_seconds=cfg.eager_time.total_seconds(),
            )
            due = Watcher(
                self.db,
                "due",
                "SELECT d.workflow, d.case_id, d.reason, a.version FROM due d "
                "LEFT JOIN assigned_version a USING (workflow, case_id)",
            )
            calls = Watcher(
                self.db, "open_calls", "SELECT workflow, fingerprint, kind, request, code_version FROM open_calls"
            )
            eligible = Watcher(
                self.db,
                "eligible",
                "SELECT effect_id, action, key, args::text, workflow, compensates, refuse, code_version FROM eligible",
            )
            sealing = Watcher(self.db, "sealing", "SELECT DISTINCT workflow, case_id FROM sealing")
            stays = Watcher(self.db, "stay_changes", "SELECT workflow, row_key, n, event FROM stay_changes")
            stay_writer = StayWriter(self.pool)
            unpublished = Watcher(
                self.db, "unpublished_events", "SELECT workflow, case_id, name FROM unpublished_events"
            )
            publisher = EventPublisher(self.pool)
            commits = Watcher(self.db, "commit_due", "SELECT effect_id, action, key, obligation, issue FROM commit_due")
            commit_writer = CommitWriter(self.pool, effects.keys)
            queues = [
                # One task per case, whatever reasons `due` gives for it.
                WorkQueue(
                    "invoke",
                    due,
                    lambda r: r[:2],
                    invoker.handle,
                    db=self.db,
                    concurrency=cfg.invoke_concurrency,
                    capacity=self.dispatcher,
                ),
                WorkQueue(
                    "call",
                    calls,
                    lambda r: r[1],
                    caller.handle,
                    db=self.db,
                    concurrency=cfg.call_concurrency,
                    capacity=self.dispatcher,
                ),
                # One task per (action, key): versions of one key are never admitted concurrently.
                WorkQueue(
                    "effect",
                    eligible,
                    lambda r: (r[1], r[2]),
                    effects.handle,
                    db=self.db,
                    concurrency=cfg.effect_concurrency,
                    capacity=self.dispatcher,
                ),
                # One task per case: its seals and the acceptance of its timed wait are handled one at a time.
                WorkQueue(
                    "seal",
                    sealing,
                    lambda r: r,
                    sealer.handle_case,
                    db=self.db,
                    concurrency=cfg.seal_concurrency,
                ),
                # One task per row: its stay's events are written one at a time.
                WorkQueue(
                    "stay",
                    stays,
                    lambda r: (r[0], r[1]),
                    stay_writer.handle,
                    db=self.db,
                    concurrency=cfg.seal_concurrency,
                ),
                # One task per stream.
                WorkQueue(
                    "publish",
                    unpublished,
                    lambda r: r,
                    publisher.handle,
                    db=self.db,
                    concurrency=cfg.seal_concurrency,
                ),
                WorkQueue(
                    "commit",
                    commits,
                    lambda r: r[0],
                    commit_writer.handle,
                    db=self.db,
                    concurrency=cfg.seal_concurrency,
                ),
            ]
            watchers = (due, calls, eligible, sealing, stays, unpublished, commits)
            self.queues, self.watchers = queues, watchers
            tasks += [asyncio.create_task(w.run(), name=f"watch:{w.name}") for w in watchers]
            tasks += [asyncio.create_task(q.run(), name=f"queue:{q.name}") for q in queues]
            tasks.append(asyncio.create_task(self._sweep(effects), name="sweep"))
            if cfg.maintenance_every is not None:
                tasks.append(asyncio.create_task(self._maintain(), name="maintenance"))
            ready = asyncio.ensure_future(asyncio.gather(*(w.ready.wait() for w in watchers)))
            try:
                while not ready.done():
                    running = [t for t in tasks if not t.done()]
                    done, _ = await asyncio.wait([ready, *running], return_when=asyncio.FIRST_COMPLETED)
                    for t in done:
                        if t is not ready:
                            t.result()  # A watcher died before its first snapshot: surface why.
            finally:
                ready.cancel()
            # Recovery runs beside the loops: an effect that waits for a worker must not hold up the start.
            tasks.append(asyncio.create_task(effects.recover(), name="recover"))
            self.started.set()
            log.info("runtime started: code versions %s", self.registry.versions)
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            for t in done:
                t.result()  # A watcher or queue died: surface why.
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if caller is not None:
                await caller.close()
            if effects is not None:
                await effects.close()
            if server is not None:
                server.close(close_connections=False)
            await self.dispatcher.close()
            if server is not None:
                await server.wait_closed()
            await self.pool.close()

    def busy(self) -> bool:
        """Whether any work queue has work it will act on (a running handler, or a row that is neither
        parked nor waiting for a code version no worker of which is connected), or an effect is being
        executed that does not wait for such a worker."""
        return any(q.busy() for q in self.queues) or (self.effects is not None and self.effects.busy())

    def _deployed(self) -> list:
        conn = psycopg.connect(self.config.url, autocommit=True)
        try:
            return deployed(conn, self.config.schema)
        finally:
            conn.close()

    async def _pin_single_versions(self) -> None:
        """Moves the rollout row of each workflow deployed at exactly one code version to that version,
        when its newest row names another. A deploy that replaces the one version with a new one
        therefore re-runs every open case on it, as a rollout would."""
        single = self.registry.single_versions()
        if not single:
            return
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT DISTINCT ON (workflow) workflow, live, canary FROM rollout WHERE workflow = ANY(%s::text[]) "
                "ORDER BY workflow, at DESC",
                [list(single)],
            )
            rows = {w: (live, canary) for w, live, canary in await cur.fetchall()}
            stale = [w for w, v in sorted(single.items()) if rows.get(w) != (v, None)]
            if not stale:
                return
            at = str(await logical_now(conn))
            values = ", ".join(["(%s, %s, NULL, 0, false, %s::text::mz_timestamp)"] * len(stale))
            params: list = []
            for w in stale:
                params += [w, single[w], at]
            await conn.execute(
                f"INSERT INTO rollout (workflow, live, canary, canary_percent, drain, at) VALUES {values}", params
            )
            log.info("rollout moved to the one version served: %s", {w: single[w] for w in stale})

    async def _sweep(self, effects: Effects) -> None:
        while True:
            await asyncio.sleep(self.config.sweep.total_seconds())
            try:
                await effects.sweep()
            except Exception:  # the next sweep tries again
                log.exception("effect sweep failed")

    async def _maintain(self) -> None:
        sql = EngineSchema.from_manifests(self.registry.manifests).maintenance_sql(self.config.retention)
        every = self.config.maintenance_every
        assert every is not None  # `run` starts maintenance only when it has an interval.
        while True:
            await asyncio.sleep(every.total_seconds())
            try:
                async with self.pool.connection() as conn:
                    for stmt in statements(sql):
                        await conn.execute(stmt)
            except Exception:  # maintenance is best-effort
                log.exception("maintenance failed")
