"""What declarations put in the manifest, and the virtual workflows the endpoint derives."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from pydantic import BaseModel

from mz_agents.protocol import InvokeRequest, InvokeResponse, Snapshot
from mz_agents.protocol.keys import input_key
from mz_agents.sdk import Action, Budget, Ctx, Endpoint, Rate, UsageError, Workflow, action, tool
from mz_agents.sdk.invoke import handle_invoke


class Args(BaseModel):
    id: str
    amount: int = 0


wf = Workflow("w")


@action("g.ping", key=("id",), budget=Budget(rate=Rate(2, per=timedelta(seconds=4))))
def ping(args: Args, idempotency_key: str) -> None: ...


@action("g.pay", key=("id",), budget=Budget(value=lambda a: a.amount, value_limit=250, window=timedelta(hours=1)))
def pay(args: Args, idempotency_key: str) -> None: ...


@pay.hold_while
def bank_down(ctx: Ctx, args: Args) -> bool:
    return False


@wf.run
def go(ctx: Ctx, inp: dict) -> object:
    ctx.commit(ping, Args(id=ctx.key))
    return ctx.end(None)


live = Workflow("live")


@live.run
def stay(ctx: Ctx, inp: dict) -> str:
    return "watching"


ENDPOINT = Endpoint([wf, live], actions=[ping, pay], code_version="v")


def test_budgets_in_the_manifest() -> None:
    budgets = {a.name: a.budget for a in ENDPOINT.manifest().actions}
    assert (budgets["g.ping"].rate_count, budgets["g.ping"].rate_ms) == (2, 4000)
    assert (budgets["g.pay"].value_limit, budgets["g.pay"].value_ms) == (250, 3_600_000)


def test_checks_are_virtual_workflows() -> None:
    workflows = {w.name: w for w in ENDPOINT.manifest().workflows}
    assert workflows["hold:g.pay"].check.kind == "hold"


def test_a_check_may_only_read() -> None:
    @action("x.do", key=("id",))
    def do(args: dict, key: str) -> None: ...

    @tool("x.judge", version="1")
    async def judge(question: str) -> bool: ...

    @do.hold_while
    async def sneaky(ctx: Ctx, args: dict) -> bool:
        await ctx.tool(judge, "is it safe?")
        return False

    w = Workflow("w")
    w.run(lambda ctx, inp: None)
    ep = Endpoint([w], actions=[do], tools=[judge], code_version="v")
    req = InvokeRequest(
        protocol=1,
        invocation_id=str(uuid.uuid4()),
        round=1,
        code_version="v",
        workflow="hold:x.do",
        case_id="e1",
        reason="t",
        read_at=0,
        snapshot=Snapshot(values={input_key("hold:x.do", "e1"): {"effect_id": "e1", "args": {"id": 1}}}),
    )
    res = handle_invoke(ep, req)
    assert res.status == "failed" and "may only read" in res.error.message


def test_removed_surface() -> None:
    assert not hasattr(Action, "confirm_when") and not hasattr(Workflow, "on_effect_failed")
    assert not any(hasattr(Workflow, n) for n in ("view", "step_named", "root"))
    assert not any(hasattr(Ctx, n) for n in ("finish", "case"))


def test_two_bodies_rejected() -> None:
    w = Workflow("twice")
    w.run(lambda ctx, inp: None)
    w.run(lambda ctx, inp: None)
    with pytest.raises(UsageError, match="exactly one"):
        Endpoint([w], code_version="v")
    with pytest.raises(UsageError, match="exactly one"):
        Endpoint([Workflow("none")], code_version="v")


def test_only_end_finishes_the_case() -> None:
    def invoke(ep: Endpoint, workflow: str) -> InvokeResponse:
        absent: list[str] = []
        while True:
            req = InvokeRequest(
                protocol=1,
                invocation_id=str(uuid.uuid4()),
                round=1,
                code_version="v",
                workflow=workflow,
                case_id="c",
                reason="t",
                read_at=0,
                snapshot=Snapshot(
                    values={
                        input_key(workflow, "c"): {"effect_id": "e", "args": {"id": "c"}},
                        "outcome:" + "0" * 32: None,
                    },
                    absent=absent,
                ),
            )
            res = handle_invoke(ep, req)
            if res.status != "needs":
                return res
            absent += res.missing

    res = invoke(ENDPOINT, "w")
    assert res.status == "done" and res.finished
    returned = invoke(ENDPOINT, "live")
    assert (returned.status, returned.output, returned.finished) == ("done", "watching", False)
    assert invoke(ENDPOINT, "hold:g.pay").finished is False  # A check re-runs for as long as its case exists.
