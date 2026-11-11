"""The SDK endpoint over HTTP."""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest
from pydantic import BaseModel
from starlette.testclient import TestClient

from mz_agents.protocol import ACT_RESPONSE, TOOL_RESPONSE, InvokeResponse, wire
from mz_agents.protocol.keys import row_key
from mz_agents.sdk import (
    Endpoint,
    Idempotent,
    NotIdempotent,
    OutcomeUnknownError,
    PermanentError,
    RetryableError,
    Workflow,
    action,
    tool,
    view,
)
from tests.protocol.fixtures import OUT
from tests.sdk import blender_app

H = {"Mz-Agents-Protocol": "1"}


@pytest.fixture
def client() -> TestClient:
    return TestClient(blender_app.ENDPOINT.app())


def fixture(name: str) -> dict:
    return json.loads((OUT / name).read_text())


def test_requires_protocol_header(client: TestClient) -> None:
    r = client.get("/manifest")
    assert r.status_code == 426 and r.json()["error"]["supported"] == [1]
    assert client.get("/manifest", headers={"Mz-Agents-Protocol": "0"}).status_code == 426
    assert client.get("/manifest", headers={"Mz-Agents-Protocol": "7"}).status_code == 426
    assert client.get("/healthz").status_code == 200


def test_manifest(client: TestClient) -> None:
    r = client.get("/manifest", headers=H)
    assert r.status_code == 200 and r.json()["code_version"] == blender_app.CODE_VERSION


def test_secret() -> None:
    ep = Endpoint(blender_app.ENDPOINT.workflows, code_version="v", secret="s3cret")
    c = TestClient(ep.app())
    assert c.get("/manifest", headers=H).status_code == 401
    assert c.get("/manifest", headers={**H, "Authorization": "Bearer wrong"}).status_code == 401
    assert c.get("/manifest", headers={**H, "Authorization": "Bearer s3cret"}).status_code == 200


def test_invoke_round_trip(client: TestClient) -> None:
    fx = fixture("05-run3-r2-pending-approval.json")
    r = client.post("/invoke", headers=H, json=fx["request"])
    assert r.status_code == 200
    assert InvokeResponse.model_validate(r.json()) == InvokeResponse.model_validate(fx["response"])


def test_invoke_errors(client: TestClient) -> None:
    req = fixture("01-run1-r1-needs.json")["request"]
    assert client.post("/invoke", headers=H, json={**req, "workflow": "nope"}).status_code == 404
    assert client.post("/invoke", headers=H, json={**req, "step": "run"}).status_code == 400  # No such field.
    r = client.post("/invoke", headers=H, json={**req, "code_version": "other"})
    assert r.status_code == 409 and r.json()["error"]["type"] == "code_version"
    assert client.post("/invoke", headers=H, json={"protocol": 1}).status_code == 400
    assert client.post("/invoke", headers=H, content=b"not json").status_code == 400


def test_tool(client: TestClient) -> None:
    fx = fixture("10-tool-track-ok.json")
    r = client.post("/tool", headers=H, json=fx["request"])
    assert r.json() == fx["response"]
    assert client.post("/tool", headers=H, json={**fx["request"], "version": "1"}).status_code == 404


def test_act(client: TestClient) -> None:
    blender_app.SENT.clear()
    fx = fixture("08-act-email-ok.json")
    r = client.post("/act", headers=H, json=fx["request"])
    assert r.json() == fx["response"]
    assert [("email.send", fx["request"]["args"], fx["request"]["idempotency_key"])] == blender_app.SENT


# --- failure classification ---------------------------------------------------------


def _failing_endpoint(exc: Exception) -> TestClient:
    @action("a.idem", key=("id",), idempotency=Idempotent(ttl=timedelta(hours=1)))
    def idem(args: dict, idempotency_key: str) -> None:
        raise exc

    @action("a.once", key=("id",), idempotency=NotIdempotent())
    def once(args: dict, idempotency_key: str) -> None:
        raise exc

    @tool("t.flaky")
    def flaky(x: str) -> str:
        raise exc

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    return TestClient(Endpoint([wf], actions=[idem, once], tools=[flaky], code_version="v").app())


def _act(c: TestClient, name: str) -> str:
    eid = "0" * 32
    body = {
        "protocol": 1,
        "workflow": "w",
        "action": name,
        "effect_id": eid,
        "idempotency_key": eid,
        "args": {"id": "1"},
        "attempt": 1,
    }
    res = ACT_RESPONSE.validate_python(c.post("/act", headers=H, json=body).json())
    return res.error_class


def _tool(c: TestClient) -> str:
    body = {
        "protocol": 1,
        "workflow": "w",
        "tool": "t.flaky",
        "version": "1",
        "args": ["x"],
        "fingerprint": "0" * 32,
        "attempt": 1,
    }
    return TOOL_RESPONSE.validate_python(c.post("/tool", headers=H, json=body).json()).error_class


@pytest.mark.parametrize(
    "exc, idempotent, not_idempotent, tool_class",
    [
        (RetryableError("x"), "retryable", "retryable", "retryable"),
        (PermanentError("x"), "permanent", "permanent", "permanent"),
        (OutcomeUnknownError("x"), "unknown", "unknown", "retryable"),
        (ConnectionResetError("x"), "retryable", "unknown", "retryable"),
    ],
)
def test_failure_classes(exc: Exception, idempotent: str, not_idempotent: str, tool_class: str) -> None:
    c = _failing_endpoint(exc)
    assert _act(c, "a.idem") == idempotent
    assert _act(c, "a.once") == not_idempotent
    assert _tool(c) == tool_class


# --- review issue 4: classification before the body runs, and threading ---------------


class Amount(BaseModel):
    id: str
    n: int


def _classifying_endpoint(calls: list) -> TestClient:
    @action("a.once", key=("id",), idempotency=NotIdempotent())
    def once(args: Amount, idempotency_key: str) -> object:
        calls.append(args)
        return object()  # No JSON form.

    @tool("t.add")
    def add(a: int, b: int) -> int:
        calls.append((a, b))
        return a + b

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    return TestClient(Endpoint([wf], actions=[once], tools=[add], code_version="v").app())


def test_undecodable_action_args_are_permanent_and_never_run() -> None:
    calls: list = []
    c = _classifying_endpoint(calls)
    body = {
        "protocol": 1,
        "workflow": "w",
        "action": "a.once",
        "effect_id": "0" * 32,
        "idempotency_key": "0" * 32,
        "args": {"id": "1", "n": "not a number"},
        "attempt": 1,
    }
    res = ACT_RESPONSE.validate_python(c.post("/act", headers=H, json=body).json())
    assert res.status == "error" and res.error_class == "permanent" and calls == []


def test_an_action_that_ran_is_ok_even_if_its_result_has_no_json_form() -> None:
    calls: list = []
    c = _classifying_endpoint(calls)
    body = {
        "protocol": 1,
        "workflow": "w",
        "action": "a.once",
        "effect_id": "0" * 32,
        "idempotency_key": "0" * 32,
        "args": {"id": "1", "n": 2},
        "attempt": 1,
    }
    res = ACT_RESPONSE.validate_python(c.post("/act", headers=H, json=body).json())
    assert res.status == "ok" and res.result is None and len(calls) == 1


@pytest.mark.parametrize("args", [[1], [1, 2, 3], [1, "x"]])
def test_bad_tool_arguments_are_permanent_and_never_run(args: list) -> None:
    calls: list = []
    c = _classifying_endpoint(calls)
    body = {
        "protocol": 1,
        "workflow": "w",
        "tool": "t.add",
        "version": "1",
        "args": args,
        "fingerprint": "0" * 32,
        "attempt": 1,
    }
    res = TOOL_RESPONSE.validate_python(c.post("/tool", headers=H, json=body).json())
    assert res.status == "error" and res.error_class == "permanent" and calls == []


def test_sync_bodies_do_not_block_the_event_loop() -> None:
    """A sync tool sleeping in one request must not delay another request."""
    started, release = threading.Event(), threading.Event()

    @tool("t.block")
    def block(x: str) -> str:
        started.set()
        release.wait(5)
        return x

    @tool("t.quick")
    async def quick(x: str) -> str:
        return x

    wf = Workflow("w")
    wf.run(lambda ctx, inp: None)
    app = Endpoint([wf], tools=[block, quick], code_version="v").app()

    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://e") as http:

            def body(name: str) -> dict:
                return {
                    "protocol": 1,
                    "workflow": "w",
                    "tool": name,
                    "version": "1",
                    "args": ["x"],
                    "fingerprint": "0" * 32,
                    "attempt": 1,
                }

            slow = asyncio.create_task(http.post("/tool", headers=H, json=body("t.block")))
            await asyncio.to_thread(started.wait, 5)
            fast = await asyncio.wait_for(http.post("/tool", headers=H, json=body("t.quick")), timeout=2)
            assert fast.json()["status"] == "ok" and not slow.done()
            release.set()
            assert (await slow).json()["result"] == "x"

    asyncio.run(scenario())


# --- review issue 5: numeric values keep their exact digits ---------------------------


class Debit(BaseModel):
    id: str
    amount: Decimal


def test_numerics_round_trip_exactly_through_the_endpoint() -> None:
    """A numeric read from Materialize reaches user code as a Decimal. The output
    goes back as an exact JSON number, and effect args built from it keep every
    digit."""

    class Ledger(BaseModel):
        balance: Decimal

    ledger = view("s.ledger", key="id", row=Ledger)

    @action("ledger.debit", key=("id",))
    def debit(args: Debit, idempotency_key: str) -> None: ...

    seen: list = []
    wf = Workflow("w")

    @wf.run
    def go(ctx, inp) -> object:
        row = ctx.read(ledger, "acct", fields=("balance",))
        seen.append(row.balance)
        ctx.act(debit, {"id": "acct", "amount": row.balance - Decimal("0.10")})
        return {"balance": row.balance}

    c = TestClient(Endpoint([wf], actions=[debit], views=[ledger], code_version="v").app())
    balance = row_key("s.ledger", "acct", "balance")
    # 12345678901234567.01 has more digits than a double carries.
    raw = (
        '{"protocol": 1, "invocation_id": "00000000-0000-0000-0000-000000000000", "round": 1, '
        '"code_version": "v", "workflow": "w", "case_id": "c", "reason": "t", '
        '"read_at": 1793905200000, "models": {}, "timers": {}, '
        f'"snapshot": {{"values": {{"input:w/c": {{}}, "{balance}": 12345678901234567.01}}, "absent": []}}}}'
    )
    r = c.post("/invoke", headers={**H, "content-type": "application/json"}, content=raw)
    assert seen == [Decimal("12345678901234567.01")]
    assert '"balance":12345678901234567.01' in r.text  # the output, as an exact number
    assert '"amount":"12345678901234566.91"' in r.text  # the effect's args, every digit kept
    res = wire.loads(r.content)
    assert res["status"] == "done" and res["output"]["balance"] == Decimal("12345678901234567.01")
