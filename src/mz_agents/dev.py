"""`mz-agents dev`: an endpoint and a runtime in one process, for development.

    mz-agents dev examples.refunds.app:ENDPOINT

deploys the engine from the endpoint's manifest, serves the endpoint on a free
local port, and runs the runtime against it. The two still talk over HTTP, as
they do in production when `mz-agents serve` and `mz-agents run` are separate
processes. Only the process boundary is gone.

World relations the workflows read must exist before the engine can deploy.
"""

from __future__ import annotations

import asyncio
import socket
from collections.abc import Callable, Sequence

import psycopg

from mz_agents.runtime.deploy import DEFAULT_SCHEMA
from mz_agents.runtime.endpoints import EndpointClient
from mz_agents.runtime.models import Model
from mz_agents.runtime.runtime import Runtime, RuntimeConfig
from mz_agents.sdk import Endpoint

DEFAULT_URL = "postgresql://materialize@localhost:16875/materialize"
START_MATERIALIZE = "docker run -d --name mz-agents-dev -p 16875:6875 materialize/materialized:v26.47.0"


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
    models: Sequence[Model] = (),
    secret: str | None = None,
    host: str = "127.0.0.1",
    port: int = 0,
    ready: Callable[[str], None] = print,
) -> None:
    """Serves `endpoint` on `host:port` (port 0 picks a free one), then runs a
    runtime against it that deploys the engine first. Calls `ready(endpoint_url)`
    once the runtime has started. Returns when the server stops (for example on
    Ctrl-C), and raises when the runtime fails. Either way the other is stopped.
    """
    import uvicorn

    if secret:
        endpoint.secret = secret
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    endpoint_url = f"http://{host}:{sock.getsockname()[1]}"
    server = uvicorn.Server(uvicorn.Config(endpoint.app(), log_level="warning"))
    serving = asyncio.create_task(server.serve(sockets=[sock]))
    running: asyncio.Task | None = None
    try:
        while not server.started:
            if serving.done():
                return await serving
            await asyncio.sleep(0.02)
        runtime = Runtime(
            RuntimeConfig(
                url=url,
                schema=schema,
                deploy=True,
                models=list(models),
                endpoints=[EndpointClient(endpoint_url, secret=secret)],
            )
        )
        running = asyncio.create_task(runtime.run())
        started = asyncio.create_task(runtime.started.wait())
        done, _ = await asyncio.wait({started, running, serving}, return_when=asyncio.FIRST_COMPLETED)
        started.cancel()
        if started in done:
            ready(endpoint_url)
            await asyncio.wait({running, serving}, return_when=asyncio.FIRST_COMPLETED)
        if running.done():
            running.result()  # The runtime only returns by raising.
    finally:
        server.should_exit = True
        for task in (running, serving):
            if task is not None and not task.done():
                if task is running:
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        sock.close()
