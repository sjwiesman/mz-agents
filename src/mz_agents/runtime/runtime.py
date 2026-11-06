"""The runtime: four subscription loops and a maintenance timer.

    due          -> Invoker  (run a step for a case)
    open_calls   -> Caller   (answer a model or tool call)
    eligible     -> Effects  (admit and execute an effect)
    proven       -> Effects  (confirm an executed effect its check has proven)

It decides nothing. Materialize's views decide, and the runtime moves rows between
them and the endpoints. Only one runtime may run against an engine at a time.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import timedelta

from mz_agents.runtime.caller import Caller
from mz_agents.runtime.db import Database, Pool
from mz_agents.runtime.deploy import DEFAULT_SCHEMA
from mz_agents.runtime.effects import Effects
from mz_agents.runtime.endpoints import EndpointClient, Registry
from mz_agents.runtime.invoker import Invoker
from mz_agents.runtime.models import Model
from mz_agents.runtime.sqltext import statements
from mz_agents.runtime.watch import Watcher, WorkQueue

log = logging.getLogger("mz_agents.runtime")


@dataclass
class RuntimeConfig:
    """`concurrency` caps in-flight handlers per work queue. `max_rounds` and `max_hold` (seconds) bound one
    invocation's read transaction. `observe_window` is how long an admitted prediction stands in for the
    world. `maintenance_every` of None disables the maintenance timer."""

    url: str
    endpoints: Sequence[EndpointClient]
    models: Sequence[Model] = ()
    schema: str = DEFAULT_SCHEMA
    concurrency: int = 16
    max_rounds: int = 8
    max_hold: float = 5.0
    observe_window: timedelta = timedelta(minutes=10)
    maintenance_every: timedelta | None = timedelta(minutes=5)
    deploy: bool = False  # Deploy the engine from the endpoints' manifests on start.
    extra: dict = field(default_factory=dict)


class Runtime:
    """Runs the loops until one of them fails. `started` is set once every watcher has its first snapshot."""

    def __init__(self, config: RuntimeConfig) -> None:
        self.config = config
        self.db = Database(config.url, config.schema)
        self.registry = Registry(list(config.endpoints))
        self.models = {m.alias: m for m in config.models}
        self.pool = Pool(self.db, config.concurrency + 4)
        self.started = asyncio.Event()
        self.queues: list[WorkQueue] = []
        self.watchers: tuple[Watcher, ...] = ()

    async def run(self) -> None:
        """Loads the manifests, optionally deploys, recovers mid-flight effects, then runs the loops.

        When a loop raises, the others are cancelled, connections are closed and its exception propagates.
        A deploy drops the views the loops subscribe to, so a runtime must be restarted after an external
        deploy."""
        cfg = self.config
        await self.registry.load()
        if cfg.deploy:
            await self._deploy()
        effects = Effects(self.pool, self.registry, observe_window=cfg.observe_window)
        await effects.recover()

        invoker = Invoker(self.db, self.pool, self.registry, self.models, max_rounds=cfg.max_rounds,
                          max_hold=cfg.max_hold)
        caller = Caller(self.pool, self.registry, self.models)
        due = Watcher(self.db, "due", "SELECT workflow, case_id, step, reason FROM due")
        calls = Watcher(self.db, "open_calls",
                        "SELECT workflow, fingerprint, kind, request, code_version FROM open_calls")
        eligible = Watcher(self.db, "eligible", "SELECT effect_id, action, key, args::text, workflow FROM eligible")
        proven = Watcher(self.db, "proven", "SELECT effect_id, action, key, args, workflow FROM proven")
        queues = [
            WorkQueue("invoke", due, lambda r: r[:3], invoker.handle, db=self.db, concurrency=cfg.concurrency),
            WorkQueue("call", calls, lambda r: r[1], caller.handle, db=self.db, concurrency=cfg.concurrency),
            WorkQueue("effect", eligible, lambda r: r[0], effects.handle, db=self.db, concurrency=cfg.concurrency),
            WorkQueue("prove", proven, lambda r: r[0], effects.prove, db=self.db, concurrency=cfg.concurrency),
        ]
        watchers = (due, calls, eligible, proven)
        self.queues, self.watchers = queues, watchers
        tasks = [asyncio.create_task(w.run(), name=f"watch:{w.name}") for w in watchers]
        tasks += [asyncio.create_task(q.run(), name=f"queue:{q.name}") for q in queues]
        if cfg.maintenance_every is not None:
            tasks.append(asyncio.create_task(self._maintain(), name="maintenance"))
        await asyncio.gather(*(w.ready.wait() for w in watchers))
        self.started.set()
        log.info("runtime started: %d endpoints, %d models", len(self.registry.clients), len(self.models))
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            for t in done:
                t.result()  # A watcher or queue died: surface why.
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.pool.close()
            await self.registry.close()

    def busy(self) -> bool:
        """Whether any watched view has rows, or any work is in flight."""
        return any(w.rows for w in self.watchers) or any(q._in_flight for q in self.queues)

    async def _deploy(self) -> None:
        import psycopg

        from mz_agents.runtime.deploy import deploy
        from mz_agents.runtime.schema import EngineSchema

        engine = EngineSchema.from_manifests(self.registry.manifests)
        conn = psycopg.connect(self.config.url, autocommit=True)
        try:
            await asyncio.to_thread(deploy, conn, engine, self.config.schema)
        finally:
            conn.close()

    async def _maintain(self) -> None:
        from mz_agents.runtime.schema import EngineSchema

        sql = EngineSchema.from_manifests(self.registry.manifests).maintenance_sql()
        while True:
            await asyncio.sleep(self.config.maintenance_every.total_seconds())
            try:
                async with self.pool.connection() as conn:
                    for stmt in statements(sql):
                        await conn.execute(stmt)
            except Exception:  # noqa: BLE001 - maintenance is best-effort
                log.exception("maintenance failed")
