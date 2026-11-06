"""Action budgets: rate and value limits shared across cases, end to end."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta

import psycopg
import pytest
from pydantic import BaseModel

from examples.harness import MZ_URL, running_demo
from mz_agents.sdk import Budget, Ctx, Endpoint, Rate, Workflow, action

SETUP = """
CREATE SCHEMA g;
CREATE TABLE g.requests (id text, kind text, amount int);
"""


class Req(BaseModel):
    kind: str
    amount: int


class Grant(BaseModel):
    id: str
    amount: int


SENT: list[tuple[str, str, float]] = []  # (action, id, when)
wf = Workflow("grants")
wf.cases("g.requests", key="id", columns=("kind", "amount"))


@action("g.ping", key=("id",), budget=Budget(rate=Rate(2, per=timedelta(seconds=4))))
async def ping(args: Grant, idempotency_key: str) -> None:
    SENT.append(("ping", args.id, time.monotonic()))


@action("g.pay", key=("id",), budget=Budget(value=lambda g: g.amount, value_limit=250, window=timedelta(hours=1)))
async def pay(args: Grant, idempotency_key: str) -> None:
    SENT.append(("pay", args.id, time.monotonic()))


@wf.step
def go(ctx: Ctx[str], req: Req) -> None:
    ctx.act(ping if req.kind == "ping" else pay, Grant(id=ctx.key, amount=req.amount))


ENDPOINT = Endpoint([wf], actions=[ping, pay], code_version="budgets-1")


@pytest.fixture(autouse=True)
def materialize() -> None:
    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error:
        pytest.skip(f"Materialize not reachable at {MZ_URL}")


def test_budgets_in_the_manifest() -> None:
    budgets = {a.name: a.budget for a in ENDPOINT.manifest().actions}
    assert (budgets["g.ping"].rate_count, budgets["g.ping"].rate_ms) == (2, 4000)
    assert (budgets["g.pay"].value_limit, budgets["g.pay"].value_ms) == (250, 3_600_000)


def test_rate_and_value_budgets() -> None:
    SENT.clear()

    async def scenario() -> None:
        async with running_demo("budgets", ENDPOINT, SETUP, [], quiet=True) as demo:
            def sent(kind: str) -> list[tuple[str, str, float]]:
                return [s for s in SENT if s[0] == kind]

            demo.sql("INSERT INTO g.requests VALUES ('p1', 'ping', 0), ('p2', 'ping', 0), ('p3', 'ping', 0), "
                     "('v1', 'pay', 100), ('v2', 'pay', 100), ('v3', 'pay', 100)")

            # Rate: two now, the third once the first two leave the 4 s window.
            await demo.until(lambda: len(sent("ping")) >= 2, "two pings")
            assert ("over budget",) in demo.query("SELECT why FROM held WHERE action = 'g.ping'")
            await demo.until(lambda: len(sent("ping")) == 3, "the third ping", timeout=20)
            times = sorted(t for _, _, t in sent("ping"))
            assert times[2] - times[1] >= 2.5, times

            # Value: 100 + 100 fit under 250; a third 100 does not, for the whole hour.
            await demo.until(lambda: len(sent("pay")) == 2, "two payments")
            await asyncio.sleep(2)
            assert len(sent("pay")) == 2
            assert demo.query("SELECT why FROM held WHERE action = 'g.pay'") == [("over budget",)]

    asyncio.run(scenario())
