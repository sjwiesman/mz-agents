"""The golden fixtures validate, verify, agree with the builder, and form a coherent trace."""

import json
from pathlib import Path

import pytest

from mz_agents.protocol import (
    ACT_RESPONSE,
    TOOL_RESPONSE,
    ActRequest,
    InvokeRequest,
    InvokeResponse,
    Manifest,
    ToolRequest,
    call_fingerprint,
    verify_invoke,
)
from mz_agents.protocol.models import ToolCallRequest
from tests.protocol import fixtures as builder

FILES = sorted(builder.OUT.glob("*.json"))


def load(path: Path) -> dict:
    return json.loads(path.read_text())


def test_fixtures_match_builder() -> None:
    built = builder.build()
    assert sorted(built) == [p.name for p in FILES], "run: uv run python -m tests.protocol.fixtures"
    for name, fixture in built.items():
        assert (builder.OUT / name).read_text() == builder.render(fixture), f"{name} is stale"


@pytest.fixture(scope="module")
def manifest() -> Manifest:
    return Manifest.model_validate(load(builder.OUT / "00-manifest.json")["response"])


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_fixture_validates_and_verifies(path: Path, manifest: Manifest) -> None:
    fx = load(path)
    kind = fx["kind"]
    if kind == "manifest":
        Manifest.model_validate(fx["response"])
    elif kind == "invoke":
        req = InvokeRequest.model_validate(fx["request"])
        res = InvokeResponse.model_validate(fx["response"])
        assert verify_invoke(manifest, req, res) == []
    elif kind == "tool":
        req = ToolRequest.model_validate(fx["request"])
        TOOL_RESPONSE.validate_python(fx["response"])
        tool = manifest.tool(req.tool)
        assert tool is not None and tool.version == req.version
    elif kind == "act":
        req = ActRequest.model_validate(fx["request"])
        ACT_RESPONSE.validate_python(fx["response"])
        assert manifest.action(req.action) is not None
    else:
        pytest.fail(f"unknown fixture kind {kind}")


def test_rounds_extend_the_snapshot() -> None:
    """Round n+1 of an invocation keeps read_at and adds exactly round n's missing keys."""
    invokes = [load(p) for p in FILES if load(p)["kind"] == "invoke"]
    by_inv: dict[str, list[dict]] = {}
    for fx in invokes:
        by_inv.setdefault(fx["request"]["invocation_id"], []).append(fx)
    for rounds in by_inv.values():
        rounds.sort(key=lambda fx: fx["request"]["round"])
        for prev, nxt in zip(rounds, rounds[1:]):
            assert nxt["request"]["round"] == prev["request"]["round"] + 1
            assert nxt["request"]["read_at"] == prev["request"]["read_at"]
            known = lambda fx: set(fx["request"]["snapshot"].get("values", {})) | set(  # noqa: E731
                fx["request"]["snapshot"].get("absent", []))
            assert known(nxt) == known(prev) | set(prev["response"]["missing"])


def test_tool_fingerprint_ignores_fresh_for() -> None:
    a = ToolCallRequest(kind="tool", tool="t", version="1", args=[1], fresh_for_ms=10)
    b = ToolCallRequest(kind="tool", tool="t", version="1", args=[1])
    assert call_fingerprint("w", "c", a) == call_fingerprint("w", "c", b)


def test_verify_catches_tampering(manifest: Manifest) -> None:
    fx = load(builder.OUT / "07-reply-r2-pending-effect.json")
    req = InvokeRequest.model_validate(fx["request"])
    res = fx["response"]
    res["effects"][0]["args"]["body"] = "something else"
    problems = verify_invoke(manifest, req, InvokeResponse.model_validate(res))
    assert any("effect id" in p for p in problems)


def test_verify_requires_write_base_read(manifest: Manifest) -> None:
    fx = load(builder.OUT / "12-resolve-refund-with-write.json")
    req = InvokeRequest.model_validate(fx["request"])
    res = fx["response"]
    res["reads"] = [r for r in res["reads"] if "refunded_cents" not in r["key"]]
    problems = verify_invoke(manifest, req, InvokeResponse.model_validate(res))
    assert any("was not read first" in p for p in problems)
