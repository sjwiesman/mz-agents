"""Shared scaffolding for the runnable examples.

Each example's demo gets a scratch database with its world tables, the engine
deployed from the example's manifest, and the runtime driving the example's
endpoint in-process. Demos narrate what happens and assert it as they go, so
they double as tests (tests/examples).

    MZ_URL=postgresql://materialize@localhost:6875/materialize python -m examples.workflows.refunds.demo
"""

from __future__ import annotations

import argparse
import asyncio
import os
import re
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, LiteralString

import httpx
import psycopg

from mz_workflows import Endpoint
from mz_workflows.client import Client
from mz_workflows.runtime.deploy import deploy
from mz_workflows.runtime.endpoints import EndpointClient
from mz_workflows.runtime.runtime import Runtime, RuntimeConfig
from mz_workflows.runtime.schema import EngineSchema
from mz_workflows.runtime.sqltext import ident, statements
from mz_workflows.sdk.timescale import scaled

MZ_URL = os.environ.get("MZ_URL", "postgresql://materialize@localhost:16875/materialize")


def _url_for(db: str) -> str:
    return re.sub(r"/[^/?]*(\?|$)", f"/{db}\\1", MZ_URL, count=1)


@dataclass
class Demo:
    """A running demo: a connection to its scratch database and a Client of its engine."""

    conn: psycopg.Connection  # Search path: the engine schema, then public.
    client: Client
    quiet: bool = False
    apps: dict[str, Endpoint] = field(default_factory=dict)  # By code version.
    _restart: Callable[[], Awaitable[None]] | None = None

    async def restart(self) -> None:
        """Stops the runtime and starts a new one on the same database, as after a crash or a deploy.
        Work in flight is abandoned and the new runtime recovers it."""
        assert self._restart is not None
        await self._restart()

    def endpoint(self, code_version: str) -> EndpointClient:
        """A client of the endpoint serving `code_version`, for `Client.rollout`."""
        return EndpointClient(
            f"http://{code_version}", transport=httpx.ASGITransport(app=self.apps[code_version].app())
        )

    def say(self, text: str) -> None:
        if not self.quiet:
            print(text, flush=True)

    def sql(self, stmt: LiteralString, params: Sequence[Any] | None = None) -> None:
        self.conn.execute(stmt, params)

    def query(self, stmt: LiteralString, params: Sequence[Any] | None = None) -> list[tuple]:
        return self.conn.execute(stmt, params).fetchall()

    def current(self, key: str) -> Any:
        rows = self.query("SELECT val FROM current WHERE key = %s", [key])
        return rows[0][0] if rows else None

    async def until(self, check: Callable[[], Any], what: str, timeout: float = 60.0) -> Any:
        """Waits until check() is truthy, polling Materialize."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            value = await asyncio.to_thread(check)
            if value:
                return value
            if loop.time() > deadline:
                raise AssertionError(f"timed out after {timeout}s waiting for {what}")
            await asyncio.sleep(0.2)


@asynccontextmanager
async def running_demo(
    name: str,
    endpoint: Endpoint | Sequence[Endpoint],
    setup_sql: str,
    *,
    keep: bool = False,
    quiet: bool = False,
    time_scale: float = 1.0,
) -> AsyncGenerator[Demo]:
    """Runs a demo in the database `demo_<name>`, dropped and recreated first:
    runs `setup_sql`, deploys the engine from the endpoints' manifests, and
    drives them with an in-process runtime.
    Yields a Demo once the runtime has started. The database is dropped
    afterwards unless `keep`.

    `endpoint` may be several endpoints, for example two code versions of a workflow. `time_scale` is how
    many times faster than real time every SDK duration passes (settle windows, timeouts, expire_after), as in
    Simulation: at 10, a ten-second settle window takes one second."""
    if time_scale <= 0:
        raise ValueError(f"time_scale must be positive, not {time_scale}")
    factor = 1 / time_scale
    endpoints = [endpoint] if isinstance(endpoint, Endpoint) else list(endpoint)
    db = f"demo_{name}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {ident(db)} CASCADE")
        admin.execute(f"CREATE DATABASE {ident(db)}")
    url = _url_for(db)
    conn = psycopg.connect(url, autocommit=True)
    try:
        for stmt in statements(setup_sql):
            conn.execute(stmt)
        with scaled(factor):
            deploy(conn, EngineSchema.from_manifests([e.manifest() for e in endpoints]))
        conn.execute("SET search_path = agents, public")
        tasks: list[asyncio.Task] = []

        async def start() -> None:
            runtime = Runtime(
                RuntimeConfig(
                    url=url,
                    endpoints=[
                        EndpointClient(f"http://{name}-{i}", transport=httpx.ASGITransport(app=e.app()))
                        for i, e in enumerate(endpoints)
                    ],
                    maintenance_every=None,
                )
            )
            with scaled(factor):  # The runtime's tasks, and the endpoint calls they make, inherit the scale.
                tasks.append(asyncio.create_task(runtime.run()))
            await asyncio.wait_for(asyncio.shield(runtime.started.wait()), 30)

        async def stop() -> None:
            while tasks:
                task = tasks.pop()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        async def restart() -> None:
            await stop()
            await start()

        try:
            await start()
            with Client(url) as client:
                yield Demo(conn, client, quiet, {e.code_version: e for e in endpoints}, restart)
        finally:
            await stop()
    finally:
        conn.close()
        if not keep:
            with psycopg.connect(MZ_URL, autocommit=True) as admin:
                admin.execute(f"DROP DATABASE IF EXISTS {ident(db)} CASCADE")
        elif not quiet:
            print(f"\nkept database {db}; inspect it with: psql {url}")


def main(run: Callable[..., Coroutine[Any, Any, None]]) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep", action="store_true", help="keep the scratch database afterwards")
    args = parser.parse_args()
    asyncio.run(run(keep=args.keep))
