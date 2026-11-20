"""Admission and sealing decided in the ddir engine, driven directly through the Engine and Store.

Requests that land in one epoch are decided together: of the requests for one (action, key), only the
first whose effect is eligible is admitted, and once its `attempting` row is written no request for that
key is. Seals need no request: the program grants each sealable scope and keeps it."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest

from mz_agents.ddir.engine import CASE_SCOPE, Engine
from mz_agents.ddir.server import DdirServer, server_binary
from mz_agents.ddir.store import Run, Store, Wal

pytestmark = pytest.mark.skipif(server_binary() is None, reason="set $MZ_AGENTS_DDIR_SERVER")

E1, E_OTHER = "e1".ljust(32, "0"), "e2".ljust(32, "0")


async def started(server: DdirServer) -> Engine:
    engine = Engine(server.port)
    await engine.start({"admitted": lambda k, v: k, "seals": lambda k, v: (k, v), "eligible": lambda k, v: (k, v)})
    await engine.write([("workflows", (engine.names.name("w"),), (), 1)])
    return engine


def with_engine(scenario: Callable[[Engine, Store], Awaitable[None]]) -> None:
    async def main() -> None:
        server = DdirServer()
        engine = await started(server)
        try:
            await scenario(engine, Store(engine))
        finally:
            await engine.close()
            server.stop()

    asyncio.run(main())


async def landed(engine: Engine) -> None:
    """Waits until no grant waits for its epoch to close."""
    await engine.sync()
    while engine.feedback.rows:
        await engine.next_tick()


def sealed(engine: Engine) -> dict[tuple[str, str, str], tuple[str, int]]:
    """Every seal the program granted: (workflow, case, scope) -> (run, epoch it appeared in)."""
    t = engine.names.text
    return {(t(k[0]), t(k[1]), t(k[2])): (t(v[0]), v[1]) for k, v in engine.mirrors["seals"].raw}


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


def test_a_finished_run_seals_its_case_with_no_request() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        open_run = await declare(engine, store, "c0", E_OTHER, key='["k0"]')
        run = await declare(engine, store, "c1", E1, finished=True)
        await landed(engine)
        assert {k: r for k, (r, _) in sealed(engine).items()} == {("w", "c1", CASE_SCOPE): run.run_id}
        assert open_run.run_id not in {r for r, _ in sealed(engine).values()}

    with_engine(scenario)


def test_a_loops_iterations_seal_in_order_with_no_write_between() -> None:
    """Each iteration seals once the one before it is sealed. The program grants them one epoch apart, on
    its own, after the one write of the run."""

    async def scenario(engine: Engine, store: Store) -> None:
        await engine.write(store.record_start("w", "c1", {}))
        scopes = [f"loop:x:{i}" for i in range(5)]
        run = Run(
            run_id=uuid.uuid4().hex,
            workflow="w",
            case_id="c1",
            version=1,
            status="done",
            finished=False,
            output=None,
            error=None,
            reason="new case",
            read_at=engine.now(),
            at=engine.write_time(),
            code_version="v",
            input={},
            scopes=[
                {"scope": sc, "output": i, "input": {"prev": scopes[i - 1] if i else None}}
                for i, sc in enumerate(scopes)
            ],
        )
        writes = engine.ticks
        await engine.write(store.record_run(run, [], {}))
        await landed(engine)
        got = sealed(engine)
        assert sorted(got) == [("w", "c1", sc) for sc in scopes]
        epochs = [got[("w", "c1", sc)][1] for sc in scopes]
        assert epochs == sorted(set(epochs)), "each iteration after the one before it"
        assert engine.ticks - writes <= 1 + len(scopes), "no runtime round trip per seal"

    with_engine(scenario)


def test_a_restart_restores_a_granted_seal_and_grants_it_no_more(tmp_path: Path) -> None:
    async def main() -> None:
        wal_path = tmp_path / "wal"
        server = DdirServer()
        engine = await started(server)
        store = Store(engine)
        store.wal = Wal(wal_path)
        engine.before_send = store.wal.commit
        engine.mirrors["seals"].listeners.append(lambda row, present: None)
        try:
            run = await declare(engine, store, "c1", E1, finished=True)
            await landed(engine)
            ((key, (run_id, epoch)),) = sealed(engine).items()
            store.granted_seal(*key, run_id, epoch)
            store.wal.close()
        finally:
            await engine.close()
            server.stop()

        server = DdirServer()
        engine = await started(server)
        try:
            fresh = Store(engine)
            await engine.write(fresh.replay(Wal(wal_path).read()))
            await landed(engine)
            assert sealed(engine) == {}, "restored, not granted again"
            assert fresh.seals[("w", "c1", CASE_SCOPE)]["run_id"] == run.run_id
            assert len(await engine.peek("case_results")) == 1
        finally:
            await engine.close()
            server.stop()

    asyncio.run(main())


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
