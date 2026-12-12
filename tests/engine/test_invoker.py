"""The runtime's handling of a worker's answer that fails verification, and of peeks."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from mz_workflows.protocol import InvokeResponse
from mz_workflows.protocol.v2 import codec, pb
from mz_workflows.runtime.invoker import Invoker, ProtocolViolation
from tests.engine.harness import Engine, serving


def _round(doc: dict) -> pb.RoundResult:
    return codec.round_result(InvokeResponse.model_validate(doc))


def _start(engine: Engine, case: str) -> None:
    engine.execute(
        "INSERT INTO facts (workflow, case_id, kind, payload, at) VALUES ('price_check', %s, 'start', '{}', now())",
        [case],
    )


def test_an_answer_that_fails_verification_records_nothing(engine: Engine, ns: str) -> None:
    case = f"{ns}-bad"
    _start(engine, case)

    def answer(kind: str, message: Any) -> pb.RoundResult:
        # A read of a key the runtime never sent: the answer cannot be trusted.
        return _round({"status": "done", "reads": [{"key": "row:nowhere/x/y"}], "output": "ok"})

    async def run() -> None:
        async with serving(engine, answer, size=1) as s:
            with pytest.raises(ProtocolViolation, match="not in the snapshot"):
                await Invoker(s.db, s.pool, s.registry, s.dispatcher).handle(("price_check", case, "new case", None))

    asyncio.run(run())
    assert engine.query("SELECT count(*) FROM runs WHERE case_id = %s", [case]) == [(0,)]
    assert ("price_check", case) in {r[:2] for r in engine.query("SELECT * FROM due")}  # Still due.


def test_an_invocation_that_fails_verification_fails_alone(engine: Engine, ns: str) -> None:
    """Cases invoked at once on one connection are verified and recorded one by one: the case whose answer
    fails verification records nothing, and the others record their runs."""
    cases = [f"{ns}-b{i}" for i in range(3)]
    bad = cases[1]
    for case in cases:
        _start(engine, case)
    together: list[int] = []
    running = 0

    async def answer(kind: str, message: pb.Invoke) -> pb.RoundResult:
        nonlocal running
        running += 1
        together.append(running)
        await asyncio.sleep(0.3)  # The others arrive while this one is in flight.
        running -= 1
        case = message.case_id
        key = "row:nowhere/x/y" if case == bad else f"input:price_check/{case}"
        return _round({"status": "done", "reads": [{"key": key}], "output": "ok"})

    async def run() -> list:
        async with serving(engine, answer, size=len(cases), headroom=len(cases)) as s:
            invoker = Invoker(s.db, s.pool, s.registry, s.dispatcher)
            return await asyncio.gather(
                *(invoker.handle(("price_check", c, "new case", None)) for c in cases), return_exceptions=True
            )

    outcomes = asyncio.run(run())
    assert max(together) > 1, together
    assert isinstance(outcomes[1], ProtocolViolation)
    assert outcomes[0] is None and outcomes[2] is None
    for case in cases:
        runs = engine.query("SELECT count(*) FROM runs WHERE case_id = %s", [case])
        assert runs == [(0,)] if case == bad else runs == [(1,)]


def test_a_peek_is_recorded_apart_and_warms_the_next_snapshot(engine: Engine, ns: str) -> None:
    """A peeked row is recorded with kind `peek`, and the next invocation of the case has it in its first
    snapshot, as a read would be."""
    case, order = f"{ns}-peek", f"{ns}-o"
    engine.execute("INSERT INTO support.orders VALUES (%s, 100, NULL, NULL)", [order])
    _start(engine, case)
    row = f"row:support.orders/{order}/total_cents"
    first_snapshots: list[set[str]] = []
    invocations: set[str] = set()

    def answer(kind: str, message: pb.Invoke) -> pb.RoundResult | pb.Fetch:
        present = {e.key for e in message.values}
        if message.invocation_id not in invocations:
            invocations.add(message.invocation_id)
            first_snapshots.append(present)
        if row not in present | set(message.absent):
            return pb.Fetch(keys=[row])
        reads = [{"key": f"input:price_check/{case}"}, {"key": row, "premise": False}]
        return _round({"status": "done", "reads": reads, "output": "ok"})

    async def run() -> None:
        async with serving(engine, answer, size=1) as s:
            invoker = Invoker(s.db, s.pool, s.registry, s.dispatcher)
            await invoker.handle(("price_check", case, "new case", None))
            await invoker.handle(("price_check", case, "again", None))

    asyncio.run(run())
    kinds = engine.query(
        "SELECT i.kind FROM intents i JOIN runs r USING (run_id) WHERE r.case_id = %s AND i.key = %s", [case, row]
    )
    assert kinds == [("peek",), ("peek",)]
    assert row not in first_snapshots[0] and row in first_snapshots[1]
