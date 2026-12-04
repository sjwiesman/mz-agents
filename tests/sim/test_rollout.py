"""Moving live cases to new code: redeploys, rollout plans and guarded applies."""

from __future__ import annotations

import time
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_workflows import Ctx, Workflow, action
from mz_workflows.runtime.rollout import RolloutRefused
from mz_workflows.testing import Simulation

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
            ctx.commit(notify_v2, NoticeV2(case=ctx.key))
        else:
            ctx.commit(notify, Notice(case=ctx.key))
        await ctx.approval("go", show={"case": ctx.key})
        return ctx.end(code)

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
        sim._sql(
            "INSERT INTO facts (workflow, case_id, kind, payload, at) SELECT 'waiter', 'c-' || g::text, "
            "'start', NULL::jsonb, %s::text::mz_timestamp FROM generate_series(1, %s) g",
            [str(sim._now()), WAITING],
        )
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


ACTIONS = [charge, refund, mail, payout]


def billing(code: str) -> Workflow:
    """Maintains a charge and commits a mail in the body, and stays live.
    Version 2 charges twice as much and pays out instead of mailing, so a case
    moved to it undoes its confirmed charge and keeps its mail."""
    wf = Workflow("billing")

    @wf.run
    async def body(ctx: Ctx, inp: dict) -> str:
        cents = 200 if code == "v2" else 100
        ctx.maintain(charge, Charge(order=ctx.key, cents=cents))
        if code == "v1":
            ctx.commit(mail, Mail(order=ctx.key, text="charged"))
        else:
            ctx.commit(payout, Charge(order=ctx.key, cents=cents))
        return code

    return wf


def assigned(sim: Simulation, workflow_like: str) -> dict[str, str]:
    return dict(sim._query("SELECT case_id, version FROM assigned_version WHERE workflow LIKE %s", [workflow_like]))


def test_apply_refuses_undo() -> None:
    """A rollout whose new code would undo confirmed effects is refused unless
    forced. Forced, the maintained charge is undone on the version the rollout
    made live, the committed mail stays, and the new code's held payout gets its
    check, without a routing failure."""
    with Simulation(billing("v1"), actions=ACTIONS, time_scale=600) as sim:
        for c in ("b1", "b2"):
            sim.start("billing", c)
        sim.advance(timedelta(minutes=1))
        assert len(sim.action(charge).calls()) == 2 and len(sim.action(mail).calls()) == 2
        sim.deploy(billing("v2"), code_version="v2", actions=ACTIONS)

        plan = sim.rollout("billing", "v2", plan=True)
        assert (plan.open_cases, plan.unchanged) == (2, 0)
        assert plan.confirmed_effects_undone == 2
        assert plan.effects_declared == 4 and plan.failed == 0
        with pytest.raises(RolloutRefused) as refused:
            sim.rollout("billing", "v2")
        assert refused.value.plan.confirmed_effects_undone == 2
        sim.settle()
        assert set(latest_versions(sim, "billing").values()) == {"sim"}  # Nothing moved.

        assert sim.rollout("billing", "v2", force=True) is None
        sim.advance(timedelta(minutes=1))
        sim.settle()
        assert set(latest_versions(sim, "billing").values()) == {"v2"}
        assert sorted(r.order for r in sim.action(refund).calls()) == ["b1", "b2"]
        assert len(sim.action(mail).calls()) == 2
        for service in ("undo:%", "hold:%"):
            assert ran_on(sim, service) == {"v2"}, service


def ran_on(sim: Simulation, workflow_like: str) -> set[str]:
    return {v for (v,) in sim._query("SELECT DISTINCT code_version FROM runs WHERE workflow LIKE %s", [workflow_like])}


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
        return ctx.end(code)

    return wf


def test_canary_steps_follow_their_root() -> None:
    """With a canary, a step runs the version of its case: it runs inline in the
    case's runs."""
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

        until(
            sim,
            lambda: shown() == {c: "v1" if v == "sim" else "v2" for c, v in roots.items()},
            "steps to follow their roots",
        )
        assert assigned(sim, "split%") == roots  # No case but the roots has a version of its own.
