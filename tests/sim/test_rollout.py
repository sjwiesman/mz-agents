"""Moving open cases to new code: redeploys, rollout plans and guarded applies."""

from __future__ import annotations

import time
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, action, view
from mz_agents.runtime.rollout import RolloutRefused
from mz_agents.testing import Simulation

pytestmark = pytest.mark.usefixtures("mz")

WAITING = 100  # The scenario has 1,000. At the emulator 300 take three minutes.


class Notice(BaseModel):
    case: str


class NoticeV2(BaseModel):
    case: str
    note: str = ""


@action("rollout.notify", key=("case",))
async def notify(n: Notice, idempotency_key: str) -> None: ...


@action("rollout.notify", key=("case",))
async def notify_v2(n: NoticeV2, idempotency_key: str) -> None: ...


def waiter(code: str) -> Workflow:
    """Notifies, then waits on an approval. Version 2's notice model gains a
    field with a default."""
    wf = Workflow("waiter")

    @wf.run
    async def body(ctx: Ctx, inp: dict) -> str:
        if code == "v2":
            ctx.act(notify_v2, NoticeV2(case=ctx.key))
        else:
            ctx.act(notify, Notice(case=ctx.key))
        await ctx.approval("go", show={"case": ctx.key})
        return code

    return wf


def latest_versions(sim: Simulation, workflow: str) -> dict[str, str]:
    return dict(sim._query("SELECT case_id, code_version FROM latest WHERE workflow = %s", [workflow]))


def until(sim: Simulation, check, what: str, timeout: float = 120) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        sim.settle(timedelta(seconds=timeout))


def test_single_endpoint_redeploy_reruns() -> None:
    """Redeploying the one endpoint with a new code version re-runs every
    waiting case on it. The defaulted field changes no effect ID, so nothing is
    notified twice and no approval is asked again."""
    with Simulation(waiter("v1"), actions=[notify], time_scale=600) as sim:
        sim._sql("INSERT INTO facts (workflow, case_id, kind, payload, at) SELECT 'waiter', 'c-' || g::text, "
                 "'start', NULL::jsonb, %s::text::mz_timestamp FROM generate_series(1, %s) g", [str(sim._now()), WAITING])
        until(sim, lambda: len(sim.approvals()) == WAITING, "every case to ask")
        effects = {e["effect_id"] for e in sim.effects(notify)}
        asked = {a.fingerprint for a in sim.approvals()}
        assert len(effects) == WAITING

        sim.deploy(waiter("v2"), code_version="v2", actions=[notify_v2], replace=True)
        until(sim, lambda: set(latest_versions(sim, "waiter").values()) == {"v2"}, "every case on v2")
        assert len(latest_versions(sim, "waiter")) == WAITING
        assert {e["effect_id"] for e in sim.effects(notify)} == effects
        assert {a.fingerprint for a in sim.approvals()} == asked
        sim.advance(timedelta(minutes=1))
        assert len(sim.action(notify).calls()) == WAITING


class Charge(BaseModel):
    order: str
    cents: int


class Mail(BaseModel):
    order: str
    text: str


@action("rollout.refund", key=("order",))
async def refund(c: Charge, idempotency_key: str) -> None: ...


@action("rollout.charge", key=("order",), undo=refund)
async def charge(c: Charge, idempotency_key: str) -> None: ...


@action("rollout.mail", key=("order",))
async def mail(m: Mail, idempotency_key: str) -> None: ...


@action("rollout.payout", key=("order",))
async def payout(c: Charge, idempotency_key: str) -> None: ...


@payout.hold_while
def payouts_held(ctx: Ctx, c: Charge) -> bool:
    return True


revisited: list[str] = []
ACTIONS = [charge, refund, mail, payout]


def billing(code: str) -> Workflow:
    """Charges and mails in the body, and stays open. Version 2 charges twice as
    much, mails other text and pays out instead, so a case moved to it orphans
    its committed charge and mail."""
    wf = Workflow("billing")

    @wf.run
    async def body(ctx: Ctx, inp: dict) -> str:
        ctx.keep_open(timedelta(days=1))
        cents = 200 if code == "v2" else 100
        ctx.act(charge, Charge(order=ctx.key, cents=cents))
        if code == "v1":
            ctx.act(mail, Mail(order=ctx.key, text="charged"))
        else:
            ctx.act(payout, Charge(order=ctx.key, cents=cents))
        return code

    @wf.revisit
    async def reconsider(ctx: Ctx, change) -> None:
        revisited.extend(f"{code} {e.action} {e.args.order}" for e in change.effects)

    return wf


def assigned(sim: Simulation, workflow_like: str) -> dict[str, str]:
    return dict(sim._query("SELECT case_id, version FROM assigned_version WHERE workflow LIKE %s", [workflow_like]))


def test_apply_refuses_undo() -> None:
    """A rollout whose new code would orphan confirmed effects is refused unless
    forced. Forced, the orphan with an undo is undone and the other goes to the
    revisit handler, both on the version the rollout made live, and the new
    code's held payout gets its check, without a routing failure."""
    revisited.clear()
    with Simulation(billing("v1"), actions=ACTIONS, time_scale=600) as sim:
        for c in ("b1", "b2"):
            sim.start("billing", c)
        sim.advance(timedelta(minutes=1))
        assert len(sim.action(charge).calls()) == 2 and len(sim.action(mail).calls()) == 2
        sim.deploy(billing("v2"), code_version="v2", actions=ACTIONS)

        plan = sim.rollout("billing", "v2", plan=True)
        assert (plan.open_cases, plan.unchanged) == (2, 0)
        assert (plan.committed_effects_undone, plan.committed_effects_revisited) == (2, 2)
        assert plan.effects_declared == 4 and plan.failed == 0
        with pytest.raises(RolloutRefused) as refused:
            sim.rollout("billing", "v2")
        assert refused.value.plan.committed_effects_undone == 2
        sim.settle()
        assert set(latest_versions(sim, "billing").values()) == {"sim"}  # Nothing moved.

        assert sim.rollout("billing", "v2", force=True) is None
        sim.advance(timedelta(minutes=1))
        sim.settle()
        assert set(latest_versions(sim, "billing").values()) == {"v2"}
        assert sorted(r.order for r in sim.action(refund).calls()) == ["b1", "b2"]
        assert sorted(revisited) == ["v2 rollout.mail b1", "v2 rollout.mail b2"]
        for service in ("undo:%", "revisit:%", "hold:%"):
            assert ran_on(sim, service) == {"v2"}, service


def ran_on(sim: Simulation, workflow_like: str) -> set[str]:
    return {v for (v,) in sim._query("SELECT DISTINCT code_version FROM runs WHERE workflow LIKE %s",
                                      [workflow_like])}


def split(code: str) -> Workflow:
    """A body whose step and iteration ask approvals that show the version
    running them."""
    wf = Workflow("split")

    @wf.step
    async def ask(ctx: Ctx, n: int) -> str:
        await ctx.approval("go", show={"version": code})
        return code

    @wf.run
    async def body(ctx: Ctx, inp: dict) -> str:
        await ctx.step(ask, 1)
        return code

    return wf


def test_canary_steps_follow_their_root() -> None:
    """With a canary, a step case runs the version of the case it derives from,
    whatever its own case ID hashes to."""
    cases = [f"s-{i}" for i in range(16)]
    with Simulation(split("v1"), time_scale=600) as sim:
        for c in cases:
            sim.start("split", c)
        until(sim, lambda: len(sim.approvals()) == len(cases), "every step to ask")
        sim.deploy(split("v2"), code_version="v2")
        plan = sim.rollout("split", "v2", plan=True, canary_percent=50)
        sim.rollout("split", "v2", canary_percent=50)
        roots = assigned(sim, "split")
        assert set(roots.values()) == {"sim", "v2"}  # Both arms are exercised.
        assert plan.open_cases == sum(v == "v2" for v in roots.values())
        assert plan.requests_withdrawn == plan.requests_asked == plan.open_cases

        def shown() -> dict[str, str]:
            return {a.case_id.split("/")[0]: a.show["version"] for a in sim.approvals()}

        until(sim, lambda: shown() == {c: "v1" if v == "sim" else "v2" for c, v in roots.items()},
              "steps to follow their roots")
        steps = assigned(sim, "split.%")
        assert {s: v for s, v in steps.items()} == {s: roots[s.split("/")[0]] for s in steps}


class Parcel(BaseModel):
    order: str


class Flag(BaseModel):
    n: int


flags = view("rollout.flags", key="id", row=Flag)


@action("rollout.recall", key=("order",))
async def recall(p: Parcel, idempotency_key: str) -> None: ...


@action("rollout.ship", key=("order",), undo=recall)
async def ship(p: Parcel, idempotency_key: str) -> None: ...


@action("rollout.note", key=("order",))
async def note(p: Parcel, idempotency_key: str) -> None: ...


def shipper(code: str) -> Workflow:
    """Notes and ships in a step while the flag is 1. Version 2 ships whatever
    the flag says."""
    wf = Workflow("shipper")

    @wf.step
    async def send(ctx: Ctx, order: str) -> str:
        ctx.act(note, Parcel(order=order))
        await ctx.act(ship, Parcel(order=order))
        return "sent"

    @wf.run
    async def body(ctx: Ctx, inp: dict) -> str:
        ctx.keep_open(timedelta(days=1))
        if code == "v1" and ctx.get(flags, ctx.key).n != 1:
            return "idle"
        return await ctx.step(send, ctx.key)

    return wf


def test_plan_runs_a_voided_step_again() -> None:
    """A step whose shipment was undone is voided. New code that reaches it again
    runs its next case, which ships under the next issue: the plan counts that
    shipment as declared, and the note, which was never undone, as nothing new."""
    with Simulation(shipper("v1"), actions=[ship, recall, note], views=[flags], time_scale=600) as sim:
        sim.table(flags).insert({"id": "p1", "n": 1})
        sim.start("shipper", "p1")
        sim.advance(timedelta(minutes=1))
        sim.table(flags).update("p1", n=0)
        sim.advance(timedelta(minutes=1))
        assert len(sim.action(recall).calls()) == 1
        assert sim._query("SELECT count(*) FROM voided WHERE workflow = 'shipper.send'") == [(1,)]
        sim.deploy(shipper("v2"), code_version="v2", actions=[ship, recall, note], views=[flags])

        plan = sim.rollout("shipper", "v2", plan=True)
        assert (plan.open_cases, plan.unchanged, plan.effects_declared) == (1, 0, 1)
        assert (plan.sealed_steps_kept, plan.committed_effects_undone, plan.failed) == (0, 0, 0)
        shipped = {e["effect_id"] for e in sim.effects(ship)}
        assert not shipped & set(plan.cases[0].effects_declared)

        sim.rollout("shipper", "v2")
        sim.advance(timedelta(minutes=1))
        assert {e["effect_id"] for e in sim.effects(ship)} - shipped == set(plan.cases[0].effects_declared)
        assert len(sim.action(note).calls()) == 1
