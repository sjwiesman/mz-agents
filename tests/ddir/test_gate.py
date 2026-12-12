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

from mz_workflows.ddir.engine import CASE_SCOPE, Engine
from mz_workflows.ddir.server import DdirServer, server_binary
from mz_workflows.ddir.store import Run, Store, Wal

pytestmark = pytest.mark.skipif(server_binary() is None, reason="set $MZ_WORKFLOWS_DDIR_SERVER")

E1, E_OTHER = "e1".ljust(32, "0"), "e2".ljust(32, "0")


async def started(server: DdirServer) -> Engine:
    engine = Engine(server.port)
    await engine.start({"admitted": lambda k, v: (k, v), "seals": lambda k, v: (k, v), "eligible": lambda k, v: (k, v)})
    name = engine.names.name
    await engine.write([("workflows", (name("w"),), (), 1), ("serving", (name("a"),), (), 1)])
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
                "spend": [{"budget": "budget", "part": "[]"}],
                "ready_at": engine.now(),
                "scope": None,
                "workflow": "w",
            }
        ],
    )
    await engine.write(store.record_run(run, [], {}))
    return run


def admitted(engine: Engine) -> set[str]:
    """The effects granted whose `attempting` row has not landed."""
    return {engine.names.text(k[0]) for k, _ in engine.mirrors["admitted"].raw}


def attempting(store: Store, effect_id: str, key: str = '["k"]') -> list:
    effect = {"effect_id": effect_id, "action": "a", "key": key, "args": {}, "workflow": "w"}
    return store.record_outbox(effect, "attempting")


def test_an_eligible_effect_is_admitted_with_no_request() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        await declare(engine, store, "c1", E1)
        await landed(engine)
        assert admitted(engine) == {E1}
        assert engine.mirrors["eligible"].rows == {}, "the grant holds the key"

    with_engine(scenario)


def test_a_grant_ends_with_its_attempt_and_the_key_stays_held() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        await declare(engine, store, "c1", E1)
        await landed(engine)
        assert admitted(engine) == {E1}
        await engine.write(attempting(store, E1))
        await landed(engine)
        assert admitted(engine) == set()
        assert engine.mirrors["eligible"].rows == {}

    with_engine(scenario)


def test_two_versions_of_one_key_are_never_both_admitted() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        await declare(engine, store, "c1", E1)
        await landed(engine)
        await declare(engine, store, "c2", E_OTHER)
        await landed(engine)
        assert admitted(engine) == {E1}

    with_engine(scenario)


def test_a_grant_not_attempted_before_a_restart_is_granted_again(tmp_path: Path) -> None:
    """A grant is never logged: the runtime had not acted on it, so after a restart the program grants the
    effect again, and only once its `attempting` row is logged is it past the gate."""

    async def main() -> None:
        wal_path = tmp_path / "wal"
        server = DdirServer()
        engine = await started(server)
        store = Store(engine)
        store.wal = Wal(wal_path)
        engine.before_send = store.wal.commit
        try:
            await declare(engine, store, "c1", E1)
            await landed(engine)
            assert admitted(engine) == {E1}
            store.wal.close()
        finally:
            await engine.close()
            server.stop()

        server = DdirServer()
        engine = await started(server)
        try:
            await engine.write(Store(engine).replay(Wal(wal_path).read()))
            await landed(engine)
            assert admitted(engine) == {E1}
        finally:
            await engine.close()
            server.stop()

    asyncio.run(main())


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


def test_a_budgeted_action_admits_one_effect_per_epoch_up_to_its_budget() -> None:
    """Three effects of one action with a rate budget of two: each is admitted as it becomes eligible, a
    grant counting as spend before its attempt, and the third waits once two are spent."""

    async def scenario(engine: Engine, store: Store) -> None:
        n = engine.names
        await engine.write([("budgets", (n.name("a"), n.name("budget")), (2, 10**9, -1, 0, 0, 0), 1)])
        effects = [f"e{i}".ljust(32, "0") for i in range(3)]
        for i, effect_id in enumerate(effects):
            await declare(engine, store, f"c{i}", effect_id, key=f'["k{i}"]')
            await landed(engine)
        assert admitted(engine) == set(effects[:2])
        for i in range(2):
            await engine.write(attempting(store, effects[i], f'["k{i}"]'))
        await landed(engine)
        assert admitted(engine) == set()
        assert not any(n.text(k[0]) == "a" for k, _ in engine.mirrors["eligible"].rows), "the budget is spent"

    with_engine(scenario)


def test_a_budgeted_action_admits_one_of_two_effects_eligible_together() -> None:
    async def scenario(engine: Engine, store: Store) -> None:
        n = engine.names
        await engine.write([("budgets", (n.name("a"), n.name("budget")), (1, 10**9, -1, 0, 0, 0), 1)])
        effects = [f"e{i}".ljust(32, "0") for i in range(2)]
        await engine.write(store.record_start("w", "c0", {}))
        await engine.write(store.record_start("w", "c1", {}))
        runs = []
        for i, effect_id in enumerate(effects):
            run = Run(
                run_id=uuid.uuid4().hex,
                workflow="w",
                case_id=f"c{i}",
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
                effects=[
                    {
                        "effect_id": effect_id,
                        "action": "a",
                        "key": f'["k{i}"]',
                        "args": {},
                        "spend": [{"budget": "budget", "part": "[]"}],
                        "ready_at": engine.now(),
                        "scope": None,
                        "workflow": "w",
                    }
                ],
            )
            runs += store.record_run(run, [], {})
        await engine.write(runs)
        await landed(engine)
        assert len(admitted(engine)) == 1, "one grant, and it spends the budget"

    with_engine(scenario)


def test_a_grant_whose_attempt_lands_counts_once_against_a_refusing_budget() -> None:
    """A rate budget of two that refuses past it: the first effect's `attempting` row lands in the same epoch
    as the second effect's declaration. The first counts once, so the second is admitted, not refused."""

    async def main() -> None:
        server = DdirServer()
        engine = Engine(server.port)
        await engine.start(
            {
                "admitted": lambda k, v: (k, v),
                "seals": lambda k, v: (k, v),
                "eligible": lambda k, v: (k, v),
                "refused": lambda k, v: (k, v),
            }
        )
        n = engine.names
        await engine.write([("workflows", (n.name("w"),), (), 1), ("serving", (n.name("a"),), (), 1)])
        store = Store(engine)
        try:
            await engine.write([("budgets", (n.name("a"), n.name("budget")), (2, 10**9, -1, 0, 1, 0), 1)])
            e0, e1 = (f"e{i}".ljust(32, "0") for i in range(2))
            await declare(engine, store, "c0", e0, key='["k0"]')
            await landed(engine)
            assert admitted(engine) == {e0}
            await engine.write(store.record_start("w", "c1", {}))
            run = Run(
                run_id=uuid.uuid4().hex,
                workflow="w",
                case_id="c1",
                version=1,
                status="done",
                finished=False,
                output="ok",
                error=None,
                reason="new case",
                read_at=engine.now(),
                at=engine.write_time(),
                code_version="v",
                input={},
                effects=[
                    {
                        "effect_id": e1,
                        "action": "a",
                        "key": '["k1"]',
                        "args": {"id": "c1"},
                        "spend": [{"budget": "budget", "part": "[]"}],
                        "ready_at": engine.now(),
                        "scope": None,
                        "workflow": "w",
                    }
                ],
            )
            await engine.write(attempting(store, e0, '["k0"]') + store.record_run(run, [], {}))
            await landed(engine)
            refused = {n.text(k[0]) for k, _ in engine.mirrors["refused"].raw}
            assert refused == set(), "the first effect is counted twice"
            assert admitted(engine) == {e1}
        finally:
            await engine.close()
            server.stop()

    asyncio.run(main())
