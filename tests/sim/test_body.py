"""One body per workflow through the real engine and runtime: returning seals the
case, steps are settled child cases, and each iteration of `ctx.each` is one.

One Simulation serves the module, and each test uses its own workflows and case
IDs.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, view
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=60)


class Flag(BaseModel):
    n: int


flags = view("body.flags", key="id", row=Flag)


sealer = Workflow("sealer")


@sealer.run
async def seal_body(ctx: Ctx, inp: dict) -> str:
    return f"done {ctx.get(flags, inp['flag']).n}"


WORKFLOWS = [sealer]


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(*WORKFLOWS, views=[flags], time_scale=1800) as s:
        yield s


def runs(sim: Simulation, workflow: str, case_id: str) -> int:
    return sim._query("SELECT count(*) FROM runs WHERE workflow = %s AND case_id = %s", [workflow, case_id])[0][0]


def test_return_seals_case(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "r1", "n": 1})
    h = sim.start(sealer, "r1", {"flag": "r1"})
    assert h.result(WAIT).output == "done 1"
    before = runs(sim, "sealer", "r1")
    sim.table(flags).update("r1", n=2)
    sim.settle()
    assert runs(sim, "sealer", "r1") == before
    assert sim.result(sealer, "r1").output == "done 1"
