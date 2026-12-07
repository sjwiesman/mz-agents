"""`mz-workflows dev`: a worker and a runtime in one process, for development.

    mz-workflows dev examples.workflows.refunds.app:ENDPOINT

deploys the engine from the endpoint's manifest, replacing whatever was deployed,
starts the runtime listening on a free local port, and connects one worker to it.
The two talk over a WebSocket, as they do in production when `mz-workflows serve`
and `mz-workflows run` are separate processes. Only the process boundary is gone.

World relations the workflows read must exist before the engine can deploy.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import psycopg

from mz_workflows.runtime.deploy import DEFAULT_SCHEMA, deploy
from mz_workflows.runtime.runtime import Runtime, RuntimeConfig
from mz_workflows.sdk import Endpoint, Worker

DEFAULT_URL = "postgresql://materialize@localhost:16875/materialize"
START_MATERIALIZE = "docker run -d --name mz-workflows-dev -p 16875:6875 materialize/materialized:v26.47.0"


class Unreachable(Exception):
    """Materialize did not accept a connection. The message is one line that says how to start one."""


def check_reachable(url: str) -> None:
    """Raises Unreachable unless `url` accepts a connection within three seconds."""
    try:
        psycopg.connect(url, connect_timeout=3).close()
    except psycopg.Error as e:
        reason = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
        raise Unreachable(
            f"Materialize is not reachable at {url} ({reason}). Start one with: {START_MATERIALIZE}"
        ) from e


async def run_dev(
    endpoint: Endpoint,
    *,
    url: str,
    schema: str = DEFAULT_SCHEMA,
    token: str | None = None,
    host: str = "127.0.0.1",
    port: int = 0,
    ready: Callable[[str], None] = print,
) -> None:
    """Deploys the engine from `endpoint` alone, runs a runtime listening on `host:port` (port 0 picks a
    free one), and connects a worker serving `endpoint` to it. Calls `ready(runtime_url)`, the URL workers
    connect to, once the runtime has started. Returns when cancelled (for example on Ctrl-C), and raises
    when the runtime fails. Either way the other is stopped."""

    def deploy_engine() -> None:
        with psycopg.connect(url, autocommit=True) as conn:
            deploy(conn, [endpoint.manifest()], schema, replace=True)

    await asyncio.to_thread(deploy_engine)
    runtime = Runtime(RuntimeConfig(url=url, schema=schema, listen=(host, port), token=token))
    running = asyncio.create_task(runtime.run())
    serving: asyncio.Task | None = None
    try:
        listening = asyncio.create_task(runtime.listening.wait())
        await asyncio.wait({listening, running}, return_when=asyncio.FIRST_COMPLETED)
        listening.cancel()
        if running.done():
            return running.result()  # The runtime only returns by raising.
        runtime_url = f"ws://{host}:{runtime.port}"
        worker = Worker(endpoint)
        serving = asyncio.create_task(worker.run(f"{runtime_url}/connect", token=token, backoff=0.1))
        started = asyncio.create_task(runtime.started.wait())
        done, _ = await asyncio.wait({started, running, serving}, return_when=asyncio.FIRST_COMPLETED)
        started.cancel()
        if started in done:
            ready(runtime_url)
            await asyncio.wait({running, serving}, return_when=asyncio.FIRST_COMPLETED)
        if running.done():
            running.result()
    finally:
        for task in (serving, running):
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
