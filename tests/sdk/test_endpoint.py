"""The SDK endpoint over HTTP (protocol §2, §8)."""

from __future__ import annotations

import json
from datetime import timedelta

import pytest
from starlette.testclient import TestClient

from mz_agents.protocol import ACT_RESPONSE, TOOL_RESPONSE, InvokeResponse
from mz_agents.sdk import (
    Endpoint,
    Idempotent,
    NotIdempotent,
    PermanentError,
    RetryableError,
    UnknownOutcome,
    Workflow,
    action,
    tool,
)
from tests.protocol.fixtures import OUT
from tests.sdk import blender_app

H = {"Mz-Agents-Protocol": "0"}


@pytest.fixture
def client() -> TestClient:
    return TestClient(blender_app.ENDPOINT.app())


def fixture(name: str) -> dict:
    return json.loads((OUT / name).read_text())


def test_requires_protocol_header(client: TestClient) -> None:
    r = client.get("/manifest")
    assert r.status_code == 426 and r.json()["error"]["supported"] == [0]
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
    fx = fixture("05-resolve-r2-pending-approval.json")
    r = client.post("/invoke", headers=H, json=fx["request"])
    assert r.status_code == 200
    assert InvokeResponse.model_validate(r.json()) == InvokeResponse.model_validate(fx["response"])


def test_invoke_errors(client: TestClient) -> None:
    req = fixture("01-triage-r1-needs.json")["request"]
    assert client.post("/invoke", headers=H, json={**req, "workflow": "nope"}).status_code == 404
    assert client.post("/invoke", headers=H, json={**req, "step": "nope"}).status_code == 404
    r = client.post("/invoke", headers=H, json={**req, "code_version": "other"})
    assert r.status_code == 409 and r.json()["error"]["type"] == "code_version"
    assert client.post("/invoke", headers=H, json={"protocol": 0}).status_code == 400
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
    assert blender_app.SENT == [("email.send", fx["request"]["args"], fx["request"]["idempotency_key"])]


# --- failure classification (§8.2, §8.3) ---------------------------------------------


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
    wf.step(lambda ctx, inp: None)
    return TestClient(Endpoint([wf], actions=[idem, once], tools=[flaky], code_version="v").app())


def _act(c: TestClient, name: str) -> str:
    eid = "0" * 32
    body = {"protocol": 0, "workflow": "w", "action": name, "effect_id": eid, "idempotency_key": eid,
            "args": {"id": "1"}, "attempt": 1}
    res = ACT_RESPONSE.validate_python(c.post("/act", headers=H, json=body).json())
    return res.error_class


def _tool(c: TestClient) -> str:
    body = {"protocol": 0, "workflow": "w", "tool": "t.flaky", "version": "1", "args": ["x"],
            "fingerprint": "0" * 32, "attempt": 1}
    return TOOL_RESPONSE.validate_python(c.post("/tool", headers=H, json=body).json()).error_class


@pytest.mark.parametrize(
    "exc, idempotent, not_idempotent, tool_class",
    [
        (RetryableError("x"), "retryable", "retryable", "retryable"),
        (PermanentError("x"), "permanent", "permanent", "permanent"),
        (UnknownOutcome("x"), "unknown", "unknown", "retryable"),
        (ConnectionResetError("x"), "retryable", "unknown", "retryable"),
    ],
)
def test_failure_classes(exc: Exception, idempotent: str, not_idempotent: str, tool_class: str) -> None:
    c = _failing_endpoint(exc)
    assert _act(c, "a.idem") == idempotent
    assert _act(c, "a.once") == not_idempotent
    assert _tool(c) == tool_class
