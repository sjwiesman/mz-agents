"""A run reuses the transition records of the case's latest run, on both engines: a change to one row runs
only the transitions that read it and those whose incoming state changed, and the case decides as a run
that ran every transition decides."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from pydantic import BaseModel

from mz_workflows import Continue, Ctx, ReplayCtx, Stop, Workflow, view
from tests.scenarios.conftest import simulate


class Thing(BaseModel):
    a: int


things = view("incr.things", key="id", row=Thing)
IDS = [f"r{i}" for i in range(13)]
RAN: list[int] = []

count = Workflow("incr.count")


async def positives(r: ReplayCtx, i: int, state: int, ids: list[str]) -> Continue[int] | Stop[int]:
    RAN.append(i)
    if i == len(ids):
        return Stop(state)
    row = r.rows(things, fields=("a",)).get(ids[i])
    return Continue(state + (1 if row is not None and row.a > 0 else 0))


@count.run
async def count_body(ctx: Ctx, ids: list[str]) -> int:
    return await ctx.fold("count", init=0, inputs=ids, step=positives)


@pytest.fixture(scope="module")
def sim(engine: str) -> Iterator[Any]:
    with simulate(engine, count, views=[things]) as s:
        yield s


def ran_after(sim: Any, change: Any) -> list[int]:
    """The transitions the runs that follow `change` ran, in order."""
    RAN.clear()
    change()
    sim.settle()
    return list(RAN)


def test_a_changed_row_runs_only_the_transitions_it_reaches(sim: Any) -> None:
    for k in IDS:
        sim.table(things).insert({"id": k, "a": 1})
    sim.start(count, "c1", IDS)
    sim.settle()
    assert sim.outcome(count, "c1") == 13

    assert ran_after(sim, lambda: sim.table(things).update("r7", a=2)) == [7]
    assert sim.outcome(count, "c1") == 13

    assert ran_after(sim, lambda: sim.table(things).update("r7", a=0)) == list(range(7, 14))
    assert sim.outcome(count, "c1") == 12

    assert ran_after(sim, lambda: sim.table(things).delete("r2")) == list(range(2, 14))
    assert sim.outcome(count, "c1") == 11
