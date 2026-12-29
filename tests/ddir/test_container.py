"""The engine as a container of Materialize, on a real DDIR runtime.

    docker build -f packages/runtime/Dockerfile -t mz-workflows-engine .
    MZ_CONTAINERS=1 uv run pytest tests/ddir/test_container.py

This needs a Materialize that can create containers and runs them in the local Docker. It publishes port 8888 here.
"""

import asyncio
import os
import subprocess
import tempfile
from collections import Counter
from collections.abc import Generator
from contextlib import contextmanager, suppress
from pathlib import Path
from random import Random
from typing import LiteralString, cast
from uuid import uuid4

import pytest

from mz_workflows.sdk.worker import serve
from mz_workflows_runtime.deployment import create_runtime, install, publish
from tests.ddir.test_durable import ANSWERS, SETTLED, Demo, Shop, answer
from tests.reference.db import scratch

pytestmark = pytest.mark.skipif(os.environ.get("MZ_CONTAINERS") != "1", reason="needs containers of Materialize")
IMAGE = os.environ.get("MZ_ENGINE_IMAGE", "mz-workflows-engine")


def docker(*args: str) -> list[str]:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.split()


@contextmanager
def image(artifact: bytes) -> Generator[str]:
    """The engine with this application."""
    tag = f"mz-workflows-test:{uuid4().hex}"
    with tempfile.TemporaryDirectory() as folder:
        (Path(folder) / "shop.artifact").write_bytes(artifact)
        (Path(folder) / "Dockerfile").write_text(f"FROM {IMAGE}\nCOPY shop.artifact /application.artifact\n")
        docker("build", "-q", "-t", tag, folder)
    try:
        yield tag
    finally:
        docker("image", "rm", "-f", tag)


async def work(world: Shop):
    """A worker that connects again whenever its engine is gone."""
    while True:
        with suppress(Exception):
            await serve(world.app(), "ws://127.0.0.1:8888/connect")
        await asyncio.sleep(0.1)


def test_a_killed_container_repeats_nothing(mz):
    async def run():
        orders = {f"K{i}": i + 1 for i in range(8)}
        random, world = Random(1), Shop(slow=0.5)
        artifact = world.app().build_artifact()
        with scratch(mz) as db, image(artifact) as tag:
            db.execute("SET transaction_isolation='strict serializable'")
            db.execute("CREATE SCHEMA app")
            db.execute("CREATE TABLE app.orders (id text, boxes int)")
            install(db, artifact, durable=True)
            create_runtime(db, artifact, "public.engine", "scale=1,workers=1")
            create = f"CREATE CONTAINER engine_app IMAGE '{tag}' USING DDIR RUNTIME engine PORTS (8888)"
            db.execute(cast(LiteralString, create))
            workers: list[asyncio.Task] = []
            try:
                await asyncio.to_thread(publish, db, patience=60)
                workers = [asyncio.create_task(work(world)) for _ in range(2)]
                demo, killed = Demo(db, world), 0
                for id, boxes in orders.items():
                    db.execute("INSERT INTO app.orders VALUES (%s, %s)", (id, boxes))
                    for _ in range(20):
                        demo.person()
                        await asyncio.sleep(random.random() * 0.2)
                    if running := docker("ps", "-q", "--filter", f"ancestor={tag}"):
                        docker("kill", *running)
                        killed += 1
                assert killed > 4
                await demo.until(ANSWERS, [answer(id, n) for id, n in orders.items()], 90)
                await demo.until(SETTLED, [(0,)])
                assert Counter(key for _, key in world.told) == Counter(list(orders))
                assert set(Counter(world.booked.values()).values()) == {1}, world.booked
            finally:
                for task in workers:
                    task.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
                db.execute("DROP CONTAINER engine_app")
                db.execute("DROP DDIR RUNTIME engine CASCADE")

    asyncio.run(run())
