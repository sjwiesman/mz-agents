"""A rolling restart of worker processes loses no case: `serve --workers 4` serves a real runtime, and each
worker in turn is told to stop while cases observe and act. Every case finishes, and every action is
applied once."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

from examples.harness import MZ_URL, _url_for
from mz_workflows.client import Client
from mz_workflows.runtime.deploy import deploy
from mz_workflows.runtime.runtime import Runtime, RuntimeConfig
from mz_workflows.runtime.sqltext import ident

pytestmark = pytest.mark.usefixtures("mz")

ROOT = Path(__file__).resolve().parents[2]
WORKERS = 4
PER_WAVE = 30


def live_workers(runtime: Runtime) -> dict[int, int]:
    """Worker index to pid, for each connection that is open and not draining."""
    out = {}
    for c in runtime.dispatcher.pools.get("rolling", ()):
        if not c.closed and not c.draining:
            pid, _, index = c.worker.rpartition(":")[2].partition("/")
            out[int(index)] = int(pid)
    return out


async def until(check, what: str, timeout: float = 120.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not (value := await asyncio.to_thread(check)):
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for {what}")
        await asyncio.sleep(0.2)
    return value


def test_a_rolling_restart_of_workers_loses_no_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    log = tmp_path / "applied.log"
    log.touch()
    monkeypatch.setenv("ROLLING_LOG", str(log))
    monkeypatch.setenv("MZ_WORKFLOWS_BUILD", "rolling-test")  # The same build here and in the workers.
    from tests.e2e.rolling_app import ENDPOINT

    db = "e2e_rolling"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {ident(db)} CASCADE")
        admin.execute(f"CREATE DATABASE {ident(db)}")
    url = _url_for(db)
    with psycopg.connect(url, autocommit=True) as conn:
        deploy(conn, [ENDPOINT.manifest()], replace=True)
    cases: list[str] = []

    async def scenario() -> None:
        runtime = Runtime(RuntimeConfig(url=url, listen=("127.0.0.1", 0), maintenance_every=None))
        task = asyncio.create_task(runtime.run())
        supervisor = None
        try:
            await asyncio.wait_for(runtime.listening.wait(), 60)
            supervisor = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "mz_workflows.cli",
                    "serve",
                    "tests.e2e.rolling_app:ENDPOINT",
                    "--runtime",
                    f"ws://127.0.0.1:{runtime.port}",
                    "--workers",
                    str(WORKERS),
                ],
                cwd=ROOT,
                env={**os.environ, "PYTHONPATH": str(ROOT)},
            )
            await until(lambda: len(live_workers(runtime)) == WORKERS, "every worker to connect")
            with Client(url) as client:

                def wave() -> None:
                    for _ in range(PER_WAVE):
                        case = f"c-{len(cases)}"
                        client.start("rolling", case, {"n": len(cases)})
                        cases.append(case)

                await asyncio.to_thread(wave)
                for index in range(WORKERS):
                    pid = live_workers(runtime)[index]
                    os.kill(pid, signal.SIGTERM)  # Drains: answers what it has, then exits.
                    await asyncio.to_thread(wave)
                    await until(
                        lambda index=index, pid=pid: (
                            live_workers(runtime).get(index, pid) != pid and len(live_workers(runtime)) == WORKERS
                        ),
                        f"worker {index} to be started again",
                    )

                def finished() -> bool:
                    return all(client.result("rolling", c) is not None for c in cases)

                await until(finished, "every case to finish", timeout=300)
                for i, c in enumerate(cases):
                    res = client.result("rolling", c)
                    assert res is not None and (res.status, res.output) == ("done", i * 2), (c, res)
        finally:
            if supervisor is not None:
                supervisor.send_signal(signal.SIGTERM)
                try:
                    supervisor.wait(60)
                except subprocess.TimeoutExpired:
                    supervisor.kill()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    try:
        asyncio.run(scenario())
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(f"DROP DATABASE IF EXISTS {ident(db)} CASCADE")
    applied = log.read_text().split()
    ids, keys = applied[0::2], applied[1::2]
    assert sorted(ids) == sorted(cases), "every case's action applied once"
    assert len(set(keys)) == len(keys), "no idempotency key applied twice"
