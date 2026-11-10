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

            demo.client.rollout("flip", "v1")
            for c in cases:
                demo.client.start("flip", c, {})
            await demo.until(lambda: set(versions().values()) == {"v1"}, "every case on v1")

            # Moving live to v2 re-runs exactly the cases it moves: all of them.
            demo.client.rollout("flip", "v2")
            await demo.until(lambda: set(versions().values()) == {"v2"}, "every case on v2")

            # A 50% canary: each case runs the version assigned_version gives it.
            demo.client.rollout("flip", "v1", canary="v2", canary_percent=50)
            assigned = dict(demo.query("SELECT case_id, version FROM assigned_version WHERE workflow = 'flip'"))
            assert set(assigned.values()) == {"v1", "v2"}, assigned  # Both arms are exercised.
            await demo.until(lambda: versions() == assigned, "cases to follow the canary split")

    asyncio.run(scenario())
