"""Rollout and canary routing between two code versions behind one runtime."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from examples.harness import Demo, running_demo
from mz_agents.sdk import Ctx, Endpoint, Workflow

pytestmark = pytest.mark.usefixtures("mz")


def flip(version: str) -> Endpoint:
    """Each case returns the version that ran it, and stays open, so a rollout
    re-runs it on the version it is assigned."""
    wf = Workflow("flip")

    @wf.run
    def run(ctx: Ctx, inp: dict) -> dict:
        ctx.keep_open(timedelta(days=1))
        return {"version": version}

    return Endpoint([wf], code_version=version)


def output(demo: Demo, case: str) -> object:
    rows = demo.query("SELECT output FROM latest WHERE workflow = 'flip' AND case_id = %s AND status = 'done'", [case])
    return rows[0][0] if rows else None


def test_rollout_and_canary() -> None:
    cases = [f"c-{i}" for i in range(8)]

    async def scenario() -> None:
        async with running_demo("rollout", [flip("v1"), flip("v2")], "", [], quiet=True) as demo:

            def versions() -> dict:
                return {c: (output(demo, c) or {}).get("version") for c in cases}

            demo.client.rollout("flip", "v1", endpoint=demo.endpoint("v1"))
            for c in cases:
                demo.client.start("flip", c, {})
            await demo.until(lambda: set(versions().values()) == {"v1"}, "every case on v1")

            # Moving live to v2 re-runs exactly the cases it moves: all of them.
            demo.client.rollout("flip", "v2", endpoint=demo.endpoint("v2"))
            await demo.until(lambda: set(versions().values()) == {"v2"}, "every case on v2")

            # A 50% canary: each case runs the version assigned_version gives it.
            demo.client.rollout("flip", "v1", endpoint=demo.endpoint("v1"))
            await demo.until(lambda: set(versions().values()) == {"v1"}, "every case back on v1")
            demo.client.rollout("flip", "v2", canary_percent=50, endpoint=demo.endpoint("v2"))
            assigned = dict(demo.query("SELECT case_id, version FROM assigned_version WHERE workflow = 'flip'"))
            assert set(assigned.values()) == {"v1", "v2"}, assigned  # Both arms are exercised.
            await demo.until(lambda: versions() == assigned, "cases to follow the canary split")

    asyncio.run(scenario())


def stepped(version: str) -> Endpoint:
    """A body whose step waits on an approval that shows the version running it."""
    wf = Workflow("stepped")

    @wf.step
    async def ask(ctx: Ctx, n: int) -> str:
        await ctx.approval("go", show={"version": version})
        return version

    @wf.run
    async def run(ctx: Ctx, inp: dict) -> str:
        return await ctx.step(ask, 1)

    return Endpoint([wf], code_version=version)


def test_rollout_moves_steps_with_their_case() -> None:
    """A rollout moves a case and the steps it runs inline together."""
    cases = [f"s-{i}" for i in range(4)]

    async def scenario() -> None:
        async with running_demo("rollout_steps", [stepped("v1"), stepped("v2")], "", [], quiet=True) as demo:

            def shown() -> list:
                return sorted(a.show["version"] for a in demo.client.approvals())

            demo.client.rollout("stepped", "v1", endpoint=demo.endpoint("v1"))
            for c in cases:
                demo.client.start("stepped", c, {})
            await demo.until(lambda: shown() == ["v1"] * 4, "every step asking on v1")

            demo.client.rollout("stepped", "v2", endpoint=demo.endpoint("v2"))
            await demo.until(lambda: shown() == ["v2"] * 4, "every step asking on v2")

    asyncio.run(scenario())
