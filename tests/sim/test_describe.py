"""describe and `mz-agents why`: where a case stands and what it, and its steps, wait for."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.cli import main
from mz_agents.protocol.keys import after_key
from mz_agents.sdk import Ctx, Workflow, action, view
from mz_agents.sdk._scopes import step_scope
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")


class Pay(BaseModel):
    order: str


class Flag(BaseModel):
    n: int


flags = view("why.flags", key="id", row=Flag)


@action("why.recall", key=("order",))
async def recall(args: Pay, idempotency_key: str) -> None: ...


@action("why.pay", key=("order",), undo=recall)
async def pay(args: Pay, idempotency_key: str) -> str: ...


asker = Workflow("why_asker")


@asker.run
async def asker_body(ctx: Ctx, inp: dict) -> str:
    return (await ctx.approval("refund", show={"amount_cents": 4000}, queue="refunds")).outcome


stepped = Workflow("why_stepped")


@stepped.step
async def decide(ctx: Ctx, order: str) -> str:
    return (await ctx.approval("ok", show={"order": order})).outcome


@stepped.run
async def stepped_body(ctx: Ctx, inp: dict) -> str:
    return await ctx.step(decide, ctx.key)


# Pays while its flag is 1. Otherwise it asks, and the waiting run holds the payment it no longer makes.
holder = Workflow("why_holder")


@holder.run
async def holder_body(ctx: Ctx, inp: dict) -> str:
    ctx.keep_open(timedelta(days=1))
    n = ctx.get(flags, ctx.key).n
    if n == 1:
        await ctx.act(pay, Pay(order=ctx.key))
        return "paid"
    return (await ctx.approval("again", show={"n": n})).outcome


@pytest.fixture(scope="module")
def sim() -> Iterator[Simulation]:
    with Simulation(asker, stepped, holder, actions=[pay, recall], views=[flags], time_scale=1800) as s:
        s.action(pay).runs(lambda p, key: f"PAY-{p.order}")
        yield s


def test_describe_waiting_on_approval(sim: Simulation) -> None:
    h = sim.start(asker, "a1")
    sim.settle()
    (req,) = [a for a in sim.approvals() if a.case_id == "a1"]
    d = h.describe()
    assert (d.status, d.sealed) == ("waiting", False)
    assert d.waiting_on == [f"result:{req.fingerprint}"]
    assert d.pending_requests == ["refund"]
    assert d.notes[d.waiting_on[0]] == "approval 'refund' in queue refunds"
    assert d.last_rerun_reason == "new case"

    sim.respond(req, "approved")
    assert h.result(timedelta(seconds=30)).output == "approved"
    d = h.describe()
    assert (d.status, d.sealed, d.output, d.waiting_on, d.pending_requests) == ("done", True, "approved", [], [])
    assert sim.describe(asker, "nobody").status == "absent"


def test_describe_summarizes_steps(sim: Simulation, capsys: pytest.CaptureFixture[str]) -> None:
    """A step runs in its case, so the case waits on what the step waits on. The
    step is described under the case, by its scope."""
    h = sim.start(stepped, "s1")
    sim.settle()
    scope = step_scope(decide, ["s1"])
    (req,) = [a for a in sim.approvals() if a.workflow == "why_stepped"]
    assert (req.case_id, req.scope) == (f"s1/{scope}", scope)
    d = h.describe()
    assert d.status == "waiting"
    assert d.waiting_on == [f"result:{req.fingerprint}"]
    assert d.notes[d.waiting_on[0]] == "approval 'ok' in queue default, in step decide"
    assert d.pending_requests == ["ok"]  # Asked inside the step, listed on the root.
    (child,) = d.children
    assert (child.workflow, child.case_id, child.status, child.pending_requests) == (
        "why_stepped",
        f"s1/{scope}",
        "waiting",
        ["ok"],
    )
    assert child.waiting_on == d.waiting_on

    main(["why", "--url", sim.url, "--schema", "agents", "why_stepped", "s1"])
    out = capsys.readouterr().out
    assert out.startswith("why_stepped/s1: waiting, run 1 on sim (new case)")
    assert "waits on approval 'ok' in queue default, in step decide" in out
    assert "asks a person: ok" in out
    assert f"  why_stepped/s1/{scope}: waiting" in out

    sim.respond(req, "approved")
    assert h.result(timedelta(seconds=30)).output == "approved"
    d = h.describe()
    assert (d.status, d.children, d.pending_requests) == ("done", [], [])


def test_describe_open_held_and_cancelled(sim: Simulation) -> None:
    sim.table(flags).insert({"id": "h1", "n": 1})
    h = sim.start(holder, "h1")
    sim.advance(timedelta(minutes=2))
    d = h.describe()
    assert (d.status, d.sealed) == ("open", False)
    assert d.waiting_on == [after_key("why_holder", "h1", "keep_open:watch")]
    assert d.notes[d.waiting_on[0]].startswith("timer keep_open:watch at ")

    sim.table(flags).update("h1", n=2)
    sim.settle()
    ((eid, key),) = sim._query(
        "SELECT effect_id, key FROM effect_state WHERE action = 'why.pay' AND args ->> 'order' = 'h1'"
    )
    d = h.describe()
    assert d.status == "waiting" and d.pending_requests == ["again"]
    assert d.held_effects == [("why.pay", key, "held by a waiting run")]
    assert "effect why.pay " in str(d) and ": held by a waiting run" in str(d)

    h.cancel()
    sim.settle()
    d = h.describe()
    assert d.status == "cancelled"
    assert d.undos == [("why.pay", eid, "confirmed")]
    assert d.pending_requests == [] and d.held_effects == []
