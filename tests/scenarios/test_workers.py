"""Work that waits for a worker, on both engines: with no worker connected nothing is reserved or sent,
and what stopped being wanted meanwhile is never sent when workers return."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, Workflow, action, view
from tests.scenarios.conftest import effect_states, simulate


class Row(BaseModel):
    state: str


class Order(BaseModel):
    id: str


rows = view("wk.rows", key="id", row=Row)


@action("wk.release", key=("id",))
async def release(args: Order, idempotency_key: str) -> None: ...


@action("wk.hold", key=("id",), undo=release)
async def hold(args: Order, idempotency_key: str) -> None: ...


@action("wk.slow", key=("id",), settle=timedelta(hours=1))
async def slow(args: Order, idempotency_key: str) -> None: ...


# Maintains a hold while the row is "on", and commits a slow action while it is "slow".
held = Workflow("wk.held", cases=rows, grace=timedelta(0))


@held.run
async def held_body(ctx: Ctx, row: Row) -> str:
    if row.state == "on":
        ctx.maintain(hold, Order(id=ctx.key))
    if row.state == "slow":
        ctx.commit(slow, Order(id=ctx.key))
    return row.state


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, held, actions=[hold, release, slow], views=[rows], time_scale=3600) as s:
        yield s


@pytest.fixture
def stopped(sim: Any) -> Iterator[Any]:
    """The simulation with every worker stopped. Workers are back when the test ends."""
    sim.settle()
    sim.stop_workers()
    try:
        yield sim
    finally:
        if not sim.workers:
            sim.start_workers()
        sim.settle()


def calls(sim: Any, a: Any, key: str) -> int:
    return len([1 for args, _, _ in sim.action(a).log if args.id == key])


def test_a_row_that_came_and_went_with_no_worker_sends_nothing(stopped: Any) -> None:
    sim = stopped
    before = [sim.sent(kind) for kind in ("invoke", "observe", "act")]
    sim.table(rows).insert({"id": "k1", "state": "on"})
    sim.settle()
    assert [sim.sent(kind) for kind in ("invoke", "observe", "act")] == before
    sim.table(rows).delete("k1")
    sim.settle()
    sim.start_workers()
    sim.settle()
    assert calls(sim, hold, "k1") == 0 and calls(sim, release, "k1") == 0
    assert sim.sent("act") == before[2]


def test_an_effect_that_became_due_with_no_worker_is_not_sent_once_its_row_left(sim: Any) -> None:
    """The effect passes its settle window while no worker serves its action: it is not reserved. Its
    row leaves, and the workers that return are sent nothing for it."""
    sim.table(rows).insert({"id": "k2", "state": "slow"})
    sim.settle()
    assert calls(sim, slow, "k2") == 0  # Declared, and waiting out its window.
    sim.stop_workers()
    try:
        sim.advance(timedelta(hours=2))
        assert calls(sim, slow, "k2") == 0 and effect_states(sim, "wk.slow") == []
        sim.table(rows).delete("k2")
        sim.settle()
    finally:
        sim.start_workers()
    sim.settle()
    assert calls(sim, slow, "k2") == 0
    assert [s for s in effect_states(sim, "wk.slow") if s in ("attempting", "confirmed", "unknown")] == []


def test_work_that_is_still_wanted_is_sent_once_when_workers_return(stopped: Any) -> None:
    sim = stopped
    sim.table(rows).insert({"id": "k3", "state": "on"})
    sim.settle()
    assert calls(sim, hold, "k3") == 0
    sim.start_workers()
    sim.settle()
    assert calls(sim, hold, "k3") == 1
    sim.table(rows).delete("k3")
    sim.settle()
    assert calls(sim, release, "k3") == 1
