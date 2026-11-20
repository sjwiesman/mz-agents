"""Admission and sealing decided in the ddir engine, driven directly through the Engine and Store.

Requests that land in one epoch are decided together: of the requests for one (action, key), only the
first whose effect is eligible is admitted, and once its `attempting` row is written no request for that
key is. The program seals on its own: it grants each sealable scope once, with no request."""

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
            await engine.start(
                {"admitted": lambda k, v: k, "granted": lambda k, v: (k, v), "eligible": lambda k, v: (k, v)}
            )
            await engine.write([("workflows", (engine.names.name("w"),), (), 1)])
            await scenario(engine, Store(engine))
        finally:
            await engine.close()
            server.stop()

    asyncio.run(main())


async def declare(engine: Engine, store: Store, case: str, effect_id: str, *, finished: bool = False) -> Run:
    """A case whose one done run declares the effect `effect_id` on key ("k",) of action `a`, ready now."""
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
                "key": '["k"]',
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


def test_the_program_seals_a_finished_run_once_and_nothing_else() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        grants: list[tuple] = []
        engine.mirrors["granted"].update_listeners.append(
            lambda applied: grants.extend(r for _, d, r in applied if d > 0)
        )
        n = engine.names.name
        run = await declare(engine, store, "c1", E1, finished=True)
        await declare(engine, store, "c2", E_OTHER, finished=False)
        for _ in range(3):
            await engine.sync()
        assert [(k, v[0]) for k, v in grants] == [((n("w"), n("c1"), n(CASE_SCOPE)), n(run.run_id))]

    with_engine(scenario)
