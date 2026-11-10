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

from mz_agents.sdk import Ctx, Workflow, action, view
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAIT = timedelta(seconds=60)


class Flag(BaseModel):
    n: int


class Gate(BaseModel):
    open: bool


class Mark(BaseModel):
    id: str


flags = view("body.flags", key="id", row=Flag)
gates = view("body.gates", key="id", row=Gate)


@action("body.mark", key=("id",))
async def mark(args: Mark, idempotency_key: str) -> None: ...


sealer = Workflow("sealer")


@sealer.run
async def seal_body(ctx: Ctx, inp: dict) -> str:
    return f"done {ctx.get(flags, inp['flag']).n}"


# A step reads a flag and asks a model. The body then waits for its gate, so the
# case stays live while the test changes the flag.
fixed = Workflow("fixed")


@fixed.step
async def assess(ctx: Ctx, flag: str) -> str:
    n = ctx.get(flags, flag).n
    return await ctx.model(f"assess {n}")


@fixed.run
async def fixed_body(ctx: Ctx, inp: dict) -> str:
    verdict = await ctx.step(assess, inp["flag"])
    ctx.get(gates, inp["gate"])
    return verdict


# A step marks; the body calls it twice with the flag's value, and once more keyed
# when the input asks for it.
stepper = Workflow("stepper")


@stepper.step
async def pick(ctx: Ctx, n: int) -> int:
    await ctx.act(mark, Mark(id=ctx.key))
    return n


@stepper.run
async def stepper_body(ctx: Ctx, inp: dict) -> int:
    n = ctx.get(flags, inp["flag"]).n
    a = await ctx.step(pick, n)
    b = await ctx.step(pick, n)
    if inp.get("keyed"):
        await ctx.step(pick, n, key="k")
    ctx.get(gates, inp["gate"])
    return a + b


# A step marks unless the flag says skip.
shipper = Workflow("shipper")


@shipper.step
async def send(ctx: Ctx, order: str) -> str:
    await ctx.act(mark, Mark(id=f"ship-{order}"))
    return "sent"


@shipper.run
async def shipper_body(ctx: Ctx, inp: dict) -> str:
    skip = ctx.read(flags, inp["flag"])
    out = await ctx.step(send, inp["order"]) if skip is None or skip.n == 0 else "skipped"
    ctx.get(gates, inp["gate"])
    return out


WORKFLOWS = [sealer, fixed, stepper, shipper]


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(*WORKFLOWS, actions=[mark], views=[flags, gates], time_scale=1800) as s:
        s.model.on(str, lambda req: "verdict")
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


def cases_of(sim: Simulation, workflow: str, prefix: str) -> list[str]:
    return [r[0] for r in sim._query("SELECT case_id FROM cases WHERE workflow = %s AND case_id LIKE %s "
                                     "ORDER BY case_id", [workflow, prefix + "%"])]


def orphaned(sim: Simulation) -> set[str]:
    return {r[0] for r in sim._query("SELECT args ->> 'id' FROM orphans WHERE action = 'body.mark'")}


def test_step_fixed_once_returned(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "x1", "n": 1})
    sim.start(fixed, "x1", {"flag": "x1", "gate": "x1"})
    sim.settle()
    assert sim.output(fixed, "x1", assess, "x1") == "verdict"
    asked = [r for r in sim.model.calls() if "assess" in str(r.messages)]
    child = cases_of(sim, "fixed.assess", "x1/")
    assert len(asked) == 1 and len(child) == 1
    before = runs(sim, "fixed.assess", child[0])

    sim.table(flags).update("x1", n=2)  # A read inside the step changes after it returned.
    sim.settle()
    assert [r for r in sim.model.calls() if "assess" in str(r.messages)] == asked
    assert runs(sim, "fixed.assess", child[0]) == before
    sim.table(gates).insert({"id": "x1", "open": True})
    assert sim.case(fixed, "x1").result(WAIT).output == "verdict"


def test_step_identity(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "i1", "n": 1})
    sim.start(stepper, "i1", {"flag": "i1", "gate": "i1"})
    sim.settle()
    (first,) = cases_of(sim, "stepper.pick", "i1/")  # Equal args: one child case.

    sim.table(flags).update("i1", n=2)  # No key, new args: a second case.
    sim.settle()
    assert len(cases_of(sim, "stepper.pick", "i1/")) == 2
    assert first not in orphaned(sim)  # Held while the body is still deciding.
    sim.table(gates).insert({"id": "i1", "open": True})
    assert sim.case(stepper, "i1").result(WAIT).output == 4
    (second,) = cases_of(sim, "stepper.pick", "i1/")  # The first is unreached.
    assert second != first
    assert first in orphaned(sim) and second not in orphaned(sim)

    sim.table(flags).insert({"id": "i2", "n": 1})
    sim.start(stepper, "i2", {"flag": "i2", "gate": "i2", "keyed": True})
    sim.settle()
    sim.table(flags).update("i2", n=2)  # Key "k" with new args.
    res = sim.case(stepper, "i2").result(WAIT)
    assert res.status == "failed" and res.error.startswith("StepInputChangedError")


def test_unreached_sealed_step_orphans_its_effect(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "o1", "n": 0})
    sim.start(shipper, "o1", {"flag": "o1", "gate": "o1", "order": "o1"})
    sim.settle()
    assert sim.output(shipper, "o1", send, "o1") == "sent"
    assert len(sim.action(mark).applied()) >= 1

    sim.table(flags).update("o1", n=1)  # The body stops calling the step.
    sim.settle()
    assert "ship-o1" not in orphaned(sim)  # A pending run holds the step.
    sim.table(gates).insert({"id": "o1", "open": True})
    assert sim.case(shipper, "o1").result(WAIT).output == "skipped"
    sim.settle()
    assert sim._query("SELECT state FROM orphans WHERE args ->> 'id' = 'ship-o1'") == [("confirmed",)]


def test_two_runtimes_agree_on_each_latest_run(mz: str) -> None:
    """Two runtimes may record one version of one case twice. Every view picks the
    same newest run, so the case still has one latest run and one result."""
    with Simulation(stepper, actions=[mark], views=[flags, gates], runtimes=2, time_scale=1800) as two:
        for i in range(3):
            two.table(flags).insert({"id": f"d{i}", "n": i})
            two.table(gates).insert({"id": f"d{i}", "open": True})
            two.start(stepper, f"d{i}", {"flag": f"d{i}", "gate": f"d{i}"})
        assert [two.case(stepper, f"d{i}").result(WAIT).output for i in range(3)] == [0, 2, 4]
        assert two._query("SELECT workflow, case_id FROM latest GROUP BY workflow, case_id "
                          "HAVING count(*) > 1") == []
        assert two._query("SELECT count(*) FROM finished WHERE workflow = 'stepper.pick'") == [(3,)]
