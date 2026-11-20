"""Admission and sealing decided in the ddir engine, driven directly through the Engine and Store.

Requests that land in one epoch are decided together: of the requests for one (action, key), only the
first whose effect is eligible is admitted, and once its `attempting` row is written no request for that
key is. A seal is granted only to a request whose run is still sealable."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable

import pytest

from mz_agents.ddir.engine import CASE_SCOPE, Engine
from mz_agents.ddir.server import DdirServer, server_binary
from mz_agents.ddir.store import Run, Store

pytestmark = pytest.mark.skipif(server_binary() is None, reason="set $MZ_AGENTS_DDIR_SERVER")

E1, E_OTHER = "e1".ljust(32, "0"), "e2".ljust(32, "0")


def with_engine(scenario: Callable[[Engine, Store], Awaitable[None]]) -> None:
    async def main() -> None:
        server = DdirServer()
        engine = Engine(server.port)
        try:
            await engine.start({"admitted": lambda k, v: k, "sealed": lambda k, v: k, "eligible": lambda k, v: (k, v)})
            await engine.write([("workflows", (engine.names.name("w"),), (), 1)])
            await scenario(engine, Store(engine))
        finally:
            await engine.close()
            server.stop()

    asyncio.run(main())


async def declare(
    engine: Engine, store: Store, case: str, effect_id: str, *, finished: bool = False, key: str = '["k"]'
) -> Run:
    """A case whose one done run declares the effect `effect_id` on `key` of action `a`, ready now."""
    await engine.write(store.record_start("w", case, {}))
    run = Run(
        run_id=uuid.uuid4().hex,
        workflow="w",
        case_id=case,
        version=1,
        status="done",
        finished=finished,
        output="ok",
        error=None,
        reason="new case",
        read_at=engine.now(),
        at=engine.write_time(),
        code_version="v",
        input={},
        effects=[
            {
                "effect_id": effect_id,
                "action": "a",
                "key": key,
                "args": {"id": case},
                "ready_at": engine.now(),
                "scope": None,
                "workflow": "w",
            }
        ],
    )
    await engine.write(store.record_run(run, [], {}))
    return run


def admitted(engine: Engine) -> set[int]:
    return {k[0] for k, _ in engine.mirrors["admitted"].raw}


def ask(engine: Engine, req: int, effect_id: str) -> tuple:
    n = engine.names
    return ("admit_requests", (req,), (n.name(effect_id), n.name("a"), n.name('["k"]')), 1)


def test_one_of_two_requests_in_one_epoch_is_admitted() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        await declare(engine, store, "c1", E1)
        assert len(engine.mirrors["eligible"].rows) == 1
        await engine.write([ask(engine, 2, E1), ask(engine, 1, E1)])
        assert admitted(engine) == {1}

    with_engine(scenario)


def test_no_request_is_admitted_once_the_key_is_claimed() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        await declare(engine, store, "c1", E1)
        first = ask(engine, 1, E1)
        await engine.write([first])
        assert admitted(engine) == {1}
        effect = {"effect_id": E1, "action": "a", "key": '["k"]', "args": {"id": "c1"}, "workflow": "w"}
        await engine.write([(*first[:3], -1), *store.record_outbox(effect, "attempting")])
        assert engine.mirrors["eligible"].rows == {}
        await engine.write([ask(engine, 2, E1)])
        assert admitted(engine) == set()

    with_engine(scenario)


def test_a_request_for_an_effect_no_run_wants_is_not_admitted() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        await declare(engine, store, "c1", E1)
        await engine.write([ask(engine, 1, E_OTHER)])
        assert admitted(engine) == set()

    with_engine(scenario)


def test_a_seal_is_granted_only_to_a_sealable_run() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        run = await declare(engine, store, "c1", E1, finished=True)
        n = engine.names
        stale = ("seal_requests", (1,), (n.name("w"), n.name("c1"), n.name(CASE_SCOPE), n.name("not-a-run")), 1)
        good = ("seal_requests", (2,), (n.name("w"), n.name("c1"), n.name(CASE_SCOPE), n.name(run.run_id)), 1)
        await engine.write([stale, good])
        assert {k[0] for k, _ in engine.mirrors["sealed"].raw} == {2}

    with_engine(scenario)


def test_a_budgeted_action_admits_one_request_per_tick_up_to_its_budget() -> None:
    """Three requests for keys of one action with a rate budget of two: one is admitted per tick, each as
    the one before is attempted, and the third waits once two are spent."""

    async def scenario(engine: Engine, store: Store) -> None:
        n = engine.names
        await engine.write([("budgets", (n.name("a"),), (2, 10**9, -1, 0), 1)])
        effects = [f"e{i}".ljust(32, "0") for i in range(3)]
        for i, effect_id in enumerate(effects):
            await declare(engine, store, f"c{i}", effect_id, key=f'["k{i}"]')
        asks = [
            ("admit_requests", (i + 1,), (n.name(e), n.name("a"), n.name(f'["k{i}"]')), 1)
            for i, e in enumerate(effects)
        ]
        await engine.write(asks)
        assert admitted(engine) == {1}
        for i in range(2):
            effect = {"effect_id": effects[i], "action": "a", "key": f'["k{i}"]', "args": {}, "workflow": "w"}
            await engine.write([(*asks[i][:3], -1), *store.record_outbox(effect, "attempting")])
            assert admitted(engine) == ({2} if i == 0 else set()), f"after attempt {i + 1}"
        assert not any(n.text(k[0]) == "a" for k, _ in engine.mirrors["eligible"].rows), "the budget is spent"

    with_engine(scenario)
