"""Moving open cases to new code."""

from __future__ import annotations

import time
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.sdk import Ctx, Workflow, action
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
        sim._sql("INSERT INTO started SELECT 'waiter', 'c-' || g::text, NULL::jsonb, %s::text::mz_timestamp "
                 "FROM generate_series(1, %s) g", [str(sim._now()), WAITING])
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

