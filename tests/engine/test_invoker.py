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
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )
    served = manifest().model_dump(mode="json", by_alias=True)

    def endpoint(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/manifest":
            return httpx.Response(200, content=wire.dumps(served))
        # A read of a key the runtime never sent: the response cannot be trusted.
        response = {"protocol": 1, "status": "done", "reads": [{"key": "row:nowhere/x/y"}], "output": "ok"}
        return httpx.Response(200, json={"protocol": 1, "results": [{"response": response}]})

    async def run() -> None:
        registry = Registry([EndpointClient("http://endpoint", transport=httpx.MockTransport(endpoint))])
        db = Database(engine.url, engine.schema)
        pool = Pool(db, size=1)
        try:
            await registry.load()
            with pytest.raises(ProtocolViolation, match="not in the snapshot"):
                await Invoker(db, pool, registry).handle(("price_check", case, "new case"))
        finally:
            await pool.close()
            await registry.close()

    asyncio.run(run())
    assert engine.query("SELECT count(*) FROM runs WHERE case_id = %s", [case]) == [(0,)]
    assert ("price_check", case) in {r[:2] for r in engine.query("SELECT * FROM due")}  # Still due.


def test_a_batch_item_that_fails_verification_fails_alone(engine: Engine, ns: str) -> None:
    """Cases invoked in one batch are verified and recorded one by one: the case whose response fails
    verification records nothing, and the others record their runs."""
    cases = [f"{ns}-b{i}" for i in range(3)]
    bad = cases[1]
    for case in cases:
        engine.execute(
            "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
            [case],
        )
    served = manifest().model_dump(mode="json", by_alias=True)
    batches: list[int] = []

    async def endpoint(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/manifest":
            return httpx.Response(200, content=wire.dumps(served))
        items = wire.loads(req.content)["requests"]
        batches.append(len(items))
        await asyncio.sleep(0.3)  # The first request is in flight while the others queue behind it.
        results = []
        for item in items:
            case = item["case_id"]
            key = "row:nowhere/x/y" if case == bad else f"input:price_check/{case}"
            response = {"protocol": 1, "status": "done", "reads": [{"key": key}], "output": "ok"}
            results.append({"response": response})
        return httpx.Response(200, json={"protocol": 1, "results": results})

    async def run() -> list:
        client = EndpointClient("http://endpoint", transport=httpx.MockTransport(endpoint), max_in_flight=1)
        registry = Registry([client])
        db = Database(engine.url, engine.schema)
        pool = Pool(db, size=len(cases))
        try:
            await registry.load()
            invoker = Invoker(db, pool, registry)
            return await asyncio.gather(
                *(invoker.handle(("price_check", c, "new case")) for c in cases), return_exceptions=True
            )
        finally:
            await pool.close()
            await registry.close()

    outcomes = asyncio.run(run())
    assert max(batches) > 1, batches
    assert isinstance(outcomes[1], ProtocolViolation)
    assert outcomes[0] is None and outcomes[2] is None
    for case in cases:
        runs = engine.query("SELECT count(*) FROM runs WHERE case_id = %s", [case])
        assert runs == [(0,)] if case == bad else runs == [(1,)]
