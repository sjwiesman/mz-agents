"""fresh_for refreshes, rollout and canary routing, and ctx.log rows, end to end."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import psycopg
import pytest

from examples.harness import MZ_URL, Demo, running_demo
from mz_agents.sdk import Ctx, Endpoint, Workflow, tool

STATUS = {"T1": "in_transit"}
TRACK_CALLS: list[str] = []


@tool("carrier.track", version="1")
async def track(tracking_no: str) -> str:
    TRACK_CALLS.append(tracking_no)
    return STATUS[tracking_no]


watch = Workflow("watch")


@watch.step
async def poll(ctx: Ctx[str], inp: dict) -> str:
    status = await ctx.tool(track, inp["tracking_no"], fresh_for=timedelta(seconds=2))
    ctx.log("tracked", status=status)
    return status


WATCH = Endpoint([watch], tools=[track], code_version="watch-1")


def flip(version: str) -> Endpoint:
    wf = Workflow("flip")

    @wf.step
    def run(ctx: Ctx[str], inp: dict) -> dict:
        return {"version": version}

    return Endpoint([wf], code_version=version)


@pytest.fixture(autouse=True)
def materialize() -> None:
    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip(f"Materialize not reachable at {MZ_URL}")


def output(demo: Demo, workflow: str, case: str) -> object:
    rows = demo.query("SELECT output FROM latest WHERE workflow = %s AND case_id = %s AND status = 'done'",
                      [workflow, case])
    return rows[0][0] if rows else None


def test_fresh_for_refreshes_and_logs() -> None:
    TRACK_CALLS.clear()
    STATUS["T1"] = "in_transit"

    async def scenario() -> None:
        async with running_demo("fresh", WATCH, "", [], quiet=True) as demo:
            demo.client.start("watch", "w-1", {"tracking_no": "T1"})
            await demo.until(lambda: output(demo, "watch", "w-1") == "in_transit", "the first answer")
            runs = demo.query("SELECT count(*) FROM runs WHERE case_id = 'w-1'")[0][0]

            # The answer expires and is fetched again. The same answer re-runs nothing.
            await demo.until(lambda: len(TRACK_CALLS) >= 2, "a refresh", timeout=20)
            await asyncio.sleep(1)
            assert demo.query("SELECT count(*) FROM runs WHERE case_id = 'w-1'")[0][0] == runs

            # A different answer on the next refresh re-runs the step.
            STATUS["T1"] = "delivered"
            await demo.until(lambda: output(demo, "watch", "w-1") == "delivered", "the new answer", timeout=20)
            logged = [r[0] for r in demo.query("SELECT fields ->> 'status' FROM logs WHERE case_id = 'w-1' "
                                               "AND msg = 'tracked' ORDER BY at")]
            assert logged == ["in_transit", "delivered"]

    asyncio.run(scenario())


def test_rollout_and_canary() -> None:
    cases = [f"c-{i}" for i in range(8)]

    async def scenario() -> None:
        async with running_demo("rollout", [flip("v1"), flip("v2")], "", [], quiet=True) as demo:
            def outputs() -> dict:
                return {c: (output(demo, "flip", c) or {}).get("version") for c in cases}

            def rollout(live: str, canary: str | None = None, percent: int = 0) -> None:
                demo.sql("INSERT INTO rollout VALUES ('flip', %s, %s, %s, false, now())", [live, canary, percent])

            rollout("v1")
            for c in cases:
                demo.client.start("flip", c, {})
            await demo.until(lambda: set(outputs().values()) == {"v1"}, "every case on v1")

            # Moving live to v2 re-runs exactly the cases it moves: all of them.
            rollout("v2")
            await demo.until(lambda: set(outputs().values()) == {"v2"}, "every case on v2")

            # A 50% canary: each case runs the version assigned_version gives it.
            rollout("v1", "v2", 50)
            assigned = dict(demo.query("SELECT case_id, version FROM assigned_version WHERE workflow = 'flip'"))
            assert set(assigned.values()) == {"v1", "v2"}, assigned  # both arms are exercised
            await demo.until(lambda: outputs() == assigned, "cases to follow the canary split")
            versions = dict(demo.query("SELECT case_id, code_version FROM latest WHERE workflow = 'flip'"))
            assert versions == assigned

    asyncio.run(scenario())
