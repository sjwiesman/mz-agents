"""The runtime's WebSocket listener: what it checks before the upgrade, and a worker served through it."""

from __future__ import annotations

import asyncio
import json

import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus
from websockets.typing import Subprotocol

from mz_workflows.protocol import SUBPROTOCOL
from mz_workflows.protocol.v2 import pb
from mz_workflows.runtime.dispatch import Dispatcher, Kind
from mz_workflows.runtime.listener import listen, port_of
from mz_workflows.runtime.registry import Registry
from mz_workflows.sdk.worker import Worker, check_runtime_url
from tests.protocol.fixtures import OUT
from tests.sdk import blender_app


def _dispatcher() -> Dispatcher:
    return Dispatcher(Registry([blender_app.ENDPOINT.manifest()]).pool_of)


async def _status(url: str, **kw: object) -> int:
    with pytest.raises(InvalidStatus) as refused:
        async with connect(url, **kw):  # ty: ignore[invalid-argument-type]
            pass
    return refused.value.response.status_code


def test_the_path_subprotocol_and_token_are_checked_before_the_upgrade() -> None:
    async def scenario() -> None:
        d = _dispatcher()
        server = await listen(d, "127.0.0.1", 0, token="s3cret")
        base = f"ws://127.0.0.1:{port_of(server)}"
        good = {"Authorization": "Bearer s3cret"}
        try:
            assert await _status(f"{base}/", subprotocols=[SUBPROTOCOL], additional_headers=good) == 404
            assert await _status(f"{base}/connect", additional_headers=good) == 400
            assert await _status(f"{base}/connect", subprotocols=["mz-workflows.v1"], additional_headers=good) == 400
            assert await _status(f"{base}/connect", subprotocols=[SUBPROTOCOL]) == 401
            wrong = {"Authorization": "Bearer wrong"}
            assert await _status(f"{base}/connect", subprotocols=[SUBPROTOCOL], additional_headers=wrong) == 401
            assert not d.pools
            async with connect(
                f"{base}/connect", subprotocols=[Subprotocol(SUBPROTOCOL)], additional_headers=good
            ) as ws:
                assert ws.subprotocol == SUBPROTOCOL
        finally:
            server.close()
            await server.wait_closed()
            await d.close()

    asyncio.run(scenario())


def test_a_host_that_is_not_loopback_needs_a_token() -> None:
    async def scenario() -> None:
        with pytest.raises(ValueError, match="needs a token"):
            await listen(_dispatcher(), "0.0.0.0", 0)

    asyncio.run(scenario())


def test_a_worker_checks_the_runtime_url() -> None:
    assert check_runtime_url("ws://127.0.0.1:8766/connect") is None
    assert check_runtime_url("ws://localhost:8766/connect") is None
    assert check_runtime_url("wss://runtime.example/connect") is not None
    with pytest.raises(ValueError, match="wss"):
        check_runtime_url("ws://runtime.example/connect")
    assert check_runtime_url("ws://runtime.example/connect", insecure=True) is None
    with pytest.raises(ValueError):
        check_runtime_url("http://127.0.0.1/connect")


def test_a_worker_connects_serves_and_reconnects() -> None:
    """`Worker.run` dials the listener, serves items, and dials again after the runtime drops it."""
    fx = json.loads((OUT / "05-run3-r2-pending-approval.json").read_text())
    message = pb.Invoke.FromString(bytes.fromhex(fx["wire"]["request"]))
    pool = blender_app.CODE_VERSION

    async def connected(d: Dispatcher) -> None:
        while not d.connected(pool):
            await asyncio.sleep(0.01)

    async def scenario() -> None:
        d = _dispatcher()
        server = await listen(d, "127.0.0.1", 0, token="s3cret")
        url = f"ws://127.0.0.1:{port_of(server)}/connect"
        worker = Worker(blender_app.ENDPOINT)
        running = asyncio.create_task(worker.run(url, token="s3cret", backoff=0.05))
        try:
            await asyncio.wait_for(connected(d), 5)
            lease = d.try_lease(pool, Kind.INVOKE)
            assert lease is not None
            got = await asyncio.wait_for(d.send(lease, message), 5)
            assert got.SerializeToString(deterministic=True)[:8] == bytes.fromhex(fx["wire"]["response"])[:8]
            first = d.pools[pool][0]
            await first.channel.close(1012, "restarting")
            d._closed(first)
            await asyncio.wait_for(connected(d), 5)
            assert d.pools[pool][0] is not first
            worker.drain()
            await asyncio.wait_for(running, 5)
        finally:
            running.cancel()
            worker.close()
            server.close()
            await server.wait_closed()
            await d.close()

    asyncio.run(scenario())
