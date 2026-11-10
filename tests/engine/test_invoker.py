"""The runtime's handling of an endpoint response that fails verification."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from mz_agents.protocol import wire
from mz_agents.runtime.db import Database, Pool
from mz_agents.runtime.endpoints import EndpointClient, Registry
from mz_agents.runtime.invoker import Invoker, ProtocolViolation
from tests.engine.harness import Engine, manifest


def test_a_response_that_fails_verification_records_nothing(engine: Engine, ns: str) -> None:
    case = f"{ns}-bad"
    engine.execute("INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
                   [case])
    served = manifest().model_dump(mode="json", by_alias=True)

    def endpoint(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/manifest":
            return httpx.Response(200, content=wire.dumps(served))
        # A read of a key the runtime never sent: the response cannot be trusted.
        return httpx.Response(200, json={"protocol": 1, "status": "done", "reads": [{"key": "row:nowhere/x/y"}],
                                         "output": "ok"})

    async def run() -> None:
        registry = Registry([EndpointClient("http://endpoint", transport=httpx.MockTransport(endpoint))])
        db = Database(engine.url, engine.schema)
        pool = Pool(db, size=1)
        try:
            await registry.load()
            with pytest.raises(ProtocolViolation, match="not in the snapshot"):
                await Invoker(db, pool, registry, {}).handle(("price_check", case, "new case"))
        finally:
            await pool.close()
            await registry.close()

    asyncio.run(run())
    assert engine.query("SELECT count(*) FROM runs WHERE case_id = %s", [case]) == [(0,)]
    assert ("price_check", case) in {r[:2] for r in engine.query("SELECT * FROM due")}  # Still due.
