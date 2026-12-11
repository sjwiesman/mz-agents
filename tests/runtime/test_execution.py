"""Control the engine clock and the order in which action replies arrive."""

from __future__ import annotations

import asyncio
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from mz_workflows.ddir.runtime import Effects
from mz_workflows.protocol.models import ActionDecl, Idempotent, RetryPolicy
from mz_workflows.protocol.v2 import pb
from mz_workflows.runtime.dispatch import Dispatcher, Kind
from mz_workflows.runtime.execution import Attempt, Executions
from mz_workflows.runtime.local import stub
from mz_workflows.runtime.registry import Registry
from mz_workflows.sdk.worker import Capacity
from tests.runtime.test_dispatch import MANIFEST, POOL, dispatcher, ok

DECL = ActionDecl(
    name="write",
    key=["id"],
    args_schema={},
    idempotency=Idempotent(kind="idempotent", ttl_ms=5000),
    retry=RetryPolicy(max_attempts=3),
)
EFFECT = dict(workflow="w", action="write", key='["x"]', effect_id="0" * 32, args={"id": "x"}, code_version=POOL)


class Log:
    def __init__(self, *, expire_on_write: bool = False) -> None:
        self.expire_on_write = expire_on_write
        self.now = 100
        self.states = ["attempting"]

    async def attempting_at(self, eff: dict) -> int | None:
        return self.now if self.states[-1] == "attempting" else None

    async def record(self, eff: dict, state: str, *, result: Any = None, error: str | None = None) -> None:
        assert self.states[-1] == "attempting"
        self.states.append(state)
        if self.expire_on_write:
            self.now = 5100


@pytest.mark.parametrize("expire", ["lease", "write", "throttle"])
def test_recovered_effect_stops_at_cutoff(expire: str) -> None:
    async def scenario() -> None:
        log = Log(expire_on_write=expire == "write")
        d = dispatcher()

        async def answer(kind: str, message: pb.Act) -> pb.ActResult:
            assert message.attempt == 2
            log.now = 5100
            return pb.ActResult(throttled=pb.Throttled(retry_after_ms=60000))

        await stub(d, MANIFEST, answer, capacity=Capacity(act=1))
        if expire == "lease":
            log.now = 5100
        await asyncio.wait_for(Executions(d, log).run(Attempt(EFFECT, DECL, 100, 1)), 1)
        assert d.sent[Kind.ACT] == int(expire == "throttle")
        assert log.states == ["attempting"] * (1 if expire == "lease" else 2) + ["unknown"]
        assert d.room(POOL, Kind.ACT) == 1
        await d.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("second_worker", [False, True])
def test_late_success_interrupts_a_lease_or_answer_wait(monkeypatch: pytest.MonkeyPatch, second_worker: bool) -> None:
    monkeypatch.setattr("mz_workflows.runtime.execution.LOST_BACKOFF", 0)

    async def scenario() -> None:
        log = Log()
        d = dispatcher()
        release, retry = asyncio.Event(), asyncio.Event()

        async def answer(kind: str, message: pb.Act) -> pb.ActResult:
            if message.attempt == 2:
                retry.set()
            await release.wait()
            return pb.ActResult(result=b"null")

        await stub(d, MANIFEST, answer, capacity=Capacity(act=1))
        lease = d.try_lease(POOL, Kind.ACT, target="write")
        assert lease is not None
        if second_worker:
            await stub(d, MANIFEST, answer, capacity=Capacity(act=1))
        task = asyncio.create_task(Executions(d, log).run(Attempt(EFFECT, DECL, 100, 1), lease))
        async with asyncio.timeout(2):
            while not lease.connection.items:
                await asyncio.sleep(0)
            (item,) = lease.connection.items.values()
            d._expire(lease.connection, item)
            if second_worker:
                await retry.wait()
            else:
                while not d.waiting():
                    await asyncio.sleep(0)
            release.set()
            await task
            while d.room(POOL, Kind.ACT) < 1 + int(second_worker):
                await asyncio.sleep(0)
        assert log.states == ["attempting"] * (1 + int(second_worker)) + ["confirmed"]
        assert d.sent[Kind.ACT] == 1 + int(second_worker)
        await d.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("revoke_first", [False, True])
def test_revocable_grant_is_never_attempted(revoke_first: bool) -> None:
    async def scenario() -> None:
        manifest = MANIFEST.model_copy(update={"actions": [DECL]})
        registry = Registry([manifest])
        d = Dispatcher(registry.pool_of)
        await stub(d, manifest, ok, capacity=Capacity(act=1))
        eid = EFFECT["effect_id"]
        row = (eid, "write", EFFECT["key"], None, None)
        admitted = {row}
        engine, store = Mock(), Mock()
        engine.mirrors = {
            "admitted": Mock(rows=admitted),
            "revocable": Mock(rows={(eid,)}),
            "admitted_ended": Mock(snapshot=lambda: []),
        }
        engine.write = AsyncMock(return_value=100)
        engine.sync = AsyncMock(side_effect=admitted.clear)
        store.declared.return_value = EFFECT
        store.outbox = {}
        effects = Effects(engine, store, registry, d)
        if revoke_first:
            await effects.revoke((eid,))
        await effects.handle(row)
        if not revoke_first:
            await effects.revoke((eid,))
        store.record_outbox.assert_not_called()
        assert d.sent[Kind.ACT] == 0 and d.room(POOL, Kind.ACT) == 1
        admitted.add(row)
        engine.mirrors["revocable"].rows.clear()
        await effects.handle(row)
        assert d.sent[Kind.ACT] == 1
        await effects.close()
        await d.close()

    asyncio.run(scenario())
