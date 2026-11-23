from __future__ import annotations

import copy
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from mz_agents_v2 import Ctx, Endpoint, Idempotent, Workflow, action
from mz_agents_v2._core import Invocation, protocol
from mz_agents_v2.values import dumps, loads
from pydantic import BaseModel

ROOT = Path(__file__).resolve().parents[2]


def request(**updates):
    result = {
        "protocol": 1,
        "invocation_id": "00000000-0000-0000-0000-000000000001",
        "round": 1,
        "code_version": "v1",
        "workflow": "w",
        "case_id": "c",
        "reason": "test",
        "read_at": 1000,
        "snapshot": {"values": {"input:w/c": None}, "absent": []},
        "models": {"default": "m1"},
        "timers": {},
    }
    result.update(updates)
    return result


def subset(actual, expected):
    if isinstance(expected, dict):
        for key, value in expected.items():
            subset(actual[key], value)
    elif isinstance(expected, list):
        assert len(actual) == len(expected)
        for left, right in zip(actual, expected, strict=True):
            subset(left, right)
    else:
        assert actual == expected


@pytest.mark.parametrize("trace", loads((ROOT / "tests/traces.json").read_text()), ids=lambda t: t["name"])
def test_shared_trace(trace):
    core = Invocation(dumps(trace["request"]), dumps(trace["manifest"]))
    for step in trace["steps"]:
        subset(loads(core.dispatch(dumps(step["command"]))), step["expected"])


def test_rounds_and_exact_output():
    wf = Workflow("w")

    @wf.run
    async def body(ctx: Ctx, inp: Any):
        return await ctx.model("hello")

    ep = Endpoint([wf], code_version="v1")
    req = request()
    needs = ep.invoke(req)
    key = needs["missing"][0]
    req["snapshot"]["absent"] = [key]
    pending = ep.invoke(req)
    assert pending["status"] == "pending" and len(pending["calls"]) == 1
    req["snapshot"] = {"values": {"input:w/c": None, key: {"result": Decimal("0.10000000000000000001")}}}
    done = ep.invoke(dumps(req))
    assert done["output"] == Decimal("0.10000000000000000001")
    assert done["calls"] == [] and done["finished"]


@pytest.mark.parametrize("kind", ["all", "first"])
def test_composed_steps_preserve_scope_and_native_types(kind):
    wf = Workflow("w")

    @wf.step
    async def choose(ctx: Ctx, n: int) -> int:
        return n + 1

    @wf.run
    async def body(ctx: Ctx, inp: Any):
        waits = [ctx.step(choose, 1, key="a"), ctx.step(choose, 2, key="b")]
        return await (ctx.all(*waits) if kind == "all" else ctx.first(*waits, name="pick"))

    ep = Endpoint([wf], code_version="v1")
    req = request()
    for _ in range(8):
        res = ep.invoke(req)
        if res["status"] != "needs":
            break
        req["snapshot"]["absent"].extend(res["missing"])
    assert res["status"] == "done", res
    assert res["output"] == ([2, 3] if kind == "all" else [0, 2])
    assert res["scopes_done"]


def test_each_loop_and_replay():
    wf = Workflow("w")

    @wf.run
    async def body(ctx: Ctx, inp: Any):
        items = ctx.each("items", [1, 2], init=0)
        async for it in items:
            it.state += it.item
        loop = ctx.loop("count", init=items.state)
        async for it in loop:
            it.state += 1
            if it.state >= 5:
                it.stop()
        return loop.state

    ep = Endpoint([wf], code_version="v1")
    req = request()
    for _ in range(8):
        res = ep.invoke(req)
        if res["status"] != "needs":
            break
        req["snapshot"]["absent"].extend(res["missing"])
    assert res["status"] == "done" and res["output"] == 5
    assert len(res["scopes_done"]) == 4
    assert len({s["scope"] for s in res["scopes_done"]}) == 4


def test_caught_control_signal_cannot_finish_a_round():
    wf = Workflow("w")

    @wf.run
    async def body(ctx: Ctx, inp: Any):
        try:
            await ctx.model("hello")
        except BaseException:  # noqa: BLE001 - deliberately attempt to swallow round control
            return "incorrectly finished"

    res = Endpoint([wf], code_version="v1").invoke(request())
    assert res["status"] == "needs" and res["output"] is None


class Args(BaseModel):
    id: str
    mode: str = "normal"


@action("refund", key=["id"], idempotency=Idempotent(ttl=timedelta(hours=1)))
async def refund(args: Args, idempotency_key: str) -> str:
    return "receipt"


def test_action_default_identity_and_runtime_verification():
    from mz_agents.protocol import InvokeRequest, InvokeResponse, Manifest, verify_invoke

    wf = Workflow("w")

    @wf.run
    async def body(ctx: Ctx, inp: Any):
        ctx.act(refund, Args(id="order"))
        return "declared"

    ep = Endpoint([wf], actions=[refund], code_version="v1")
    req, res = request(), ep.invoke(request())
    assert res["status"] == "done" and res["effects"][0]["args"] == {"id": "order"}
    assert (
        verify_invoke(
            Manifest.model_validate(ep.manifest()),
            InvokeRequest.model_validate(req),
            InvokeResponse.model_validate(res),
        )
        == []
    )


def test_protocol_normalization_and_failure_classification():
    for error, expected in [("PermanentError", "permanent"), ("RetryableError", "retryable"), ("Error", "unknown")]:
        result = loads(
            protocol(
                dumps(
                    {"op": "classify_failure", "kind": "act", "stage": "body", "error_kind": error, "idempotent": False}
                )
            )
        )
        assert result["value"] == expected


def test_v1_and_v2_emit_the_same_invocation_response():
    from mz_agents.protocol import InvokeRequest
    from mz_agents.sdk import Endpoint as V1Endpoint, Workflow as V1Workflow
    from mz_agents.sdk.invoke import handle_invoke

    async def body(ctx, inp):
        return await ctx.all(ctx.model("a"), ctx.model("b"))

    old, new = V1Workflow("w"), Workflow("w")
    old.run(body)
    new.run(body)
    v1, v2 = V1Endpoint([old], code_version="v1"), Endpoint([new], code_version="v1")
    req = request()
    for _ in range(2):
        want = handle_invoke(v1, InvokeRequest.model_validate(req)).model_dump()
        got = v2.invoke(req)
        assert got == want
        req = copy.deepcopy(req)
        req["snapshot"]["absent"] = got["missing"]


def test_check_workflow_is_derived_by_core_and_is_read_only():
    @action("guarded", key=["id"], idempotency=Idempotent(ttl=timedelta(hours=1)))
    async def guarded(args: Args, idempotency_key: str) -> None:
        pass

    @guarded.hold_while
    async def hold(ctx: Ctx, args: Args) -> bool:
        return True

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    ep = Endpoint([wf], actions=[guarded], code_version="v1")
    req = request(workflow="hold:guarded", snapshot={"values": {"input:hold:guarded/c": {"args": {"id": "o"}}}})
    res = ep.invoke(req)
    assert res["status"] == "done" and res["output"] is True and res["finished"] is False


def test_undo_workflow_declares_compensation():
    @action("cancel", key=["id"], idempotency=Idempotent(ttl=timedelta(hours=1)))
    async def cancel(args: Args, idempotency_key: str) -> None:
        pass

    @action("book", key=["id"], idempotency=Idempotent(ttl=timedelta(hours=1)), undo=cancel)
    async def book(args: Args, idempotency_key: str) -> None:
        pass

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    ep = Endpoint([wf], actions=[book, cancel], code_version="v1")
    req = request(
        workflow="undo:book",
        snapshot={
            "values": {"input:undo:book/c": {"effect_id": "a" * 32, "args": {"id": "o"}, "result": None}},
            "absent": [],
        },
    )
    needs = ep.invoke(req)
    assert needs["status"] == "needs"
    req["snapshot"]["absent"] = needs["missing"]
    res = ep.invoke(req)
    assert res["status"] == "pending"
    assert res["effects"][0]["compensates"] == "a" * 32
    assert res["effects"][0]["action"] == "cancel"


def test_http_headers_version_errors_and_invalid_requests():
    from starlette.testclient import TestClient

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    client = TestClient(Endpoint([wf], code_version="v1", secret="secret").app())
    assert client.get("/healthz").status_code == 200
    assert client.get("/manifest").status_code == 426
    headers = {"Mz-Agents-Protocol": "1"}
    assert client.get("/manifest", headers=headers).status_code == 401
    headers["Authorization"] = "Bearer secret"
    assert client.post("/invoke", headers=headers, content=dumps(request())).status_code == 200
    assert client.post("/invoke", headers=headers, content=dumps(request(code_version="wrong"))).status_code == 409
    assert client.post("/invoke", headers=headers, content=dumps(request(workflow="unknown"))).status_code == 404
    assert client.post("/invoke", headers=headers, content="invalid JSON").status_code == 400


def test_rust_verifier_accepts_existing_golden_responses():
    from tests.protocol.fixtures import OUT

    for fixture in OUT.glob("*.json"):
        value = loads(fixture.read_text())
        if value["kind"] != "invoke":
            continue
        from tests.sdk.blender_app import ENDPOINT

        checked = loads(
            protocol(
                dumps(
                    {
                        "op": "verify",
                        "manifest": ENDPOINT.manifest().model_dump(),
                        "request": value["request"],
                        "response": value["response"],
                    }
                )
            )
        )
        assert checked["status"] == "ready", checked
        assert checked["value"] == [], (fixture, checked)
