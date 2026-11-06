"""The golden fixtures validate, verify and agree with the builder, and verify_invoke reports each check."""

import json
from collections.abc import Callable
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
from mz_agents.protocol.keys import result_key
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


def put(doc: str, *path: str | int, value: object) -> Callable[[dict], None]:
    """A mutation setting `path` inside one of the fixture's manifest, request or response."""
    def mutate(docs: dict) -> None:
        *parents, last = path
        target = docs[doc]
        for p in parents:
            target = target[p]
        target[last] = value
    return mutate


def tool_call(tool: str, version: str) -> Callable[[dict], None]:
    """Replaces the model call with a correctly fingerprinted and awaited tool call."""
    def mutate(docs: dict) -> None:
        req, res = docs["request"], docs["response"]
        call = {"kind": "tool", "tool": tool, "version": version, "args": ["TRK-1"]}
        fp = call_fingerprint(req["workflow"], req["case_id"], ToolCallRequest.model_validate(call))
        res["calls"] = [{"fingerprint": fp, "kind": "tool", "request": call}]
        res["reads"][-1] = {"key": result_key(fp)}
        req["snapshot"]["absent"] = [result_key(fp)]
    return mutate


def without_refunded_read(docs: dict) -> None:
    docs["response"]["reads"] = [r for r in docs["response"]["reads"] if "refunded_cents" not in r["key"]]


def value_budget(docs: dict) -> None:
    (refund,) = [a for a in docs["manifest"]["actions"] if a["name"] == "payments.refund"]
    refund["budget"] = {"value_limit": 100, "value_ms": 60_000}


TRIAGE, APPROVAL, EMAIL, REFUND = "03-triage-r3-pending", "05-resolve-r2-pending-approval", \
    "07-reply-r2-pending-effect", "12-resolve-refund-with-write"


# One row per check in verify_invoke.
CHECKS = [
    (TRIAGE, put("request", "workflow", value="nope"), "is not in the manifest"),
    (TRIAGE, put("request", "step", value="nope"), "is not a step of"),
    (TRIAGE, put("request", "code_version", value="old"), "code_version"),
    ("01-triage-r1-needs", put("response", "missing", 0, value="row:support.open_tickets/case-3/body"),
     "already in the snapshot"),
    (TRIAGE, put("response", "reads", 0, value={"key": "row:support.orders/o-9/total_cents"}), "not in the snapshot"),
    (TRIAGE, put("request", "models", value={}), "not in request.models"),
    (TRIAGE, put("request", "models", "default", value="fake-2"), "model_version"),
    (TRIAGE, tool_call("other.tool", "1"), "does not use tool"),
    (TRIAGE, tool_call("carrier.track", "999"), "tool version"),
    (TRIAGE, put("response", "calls", 0, "request", "messages", value=[]), "call fingerprint"),
    (APPROVAL, put("response", "approvals", 0, "material", value={"amount": 1}), "approval"),
    (EMAIL, put("response", "effects", 0, "action", value="other.action"), "does not use action"),
    (EMAIL, put("response", "effects", 0, "args", value=["case-3"]), "args must be an object"),
    (EMAIL, lambda docs: docs["response"]["effects"][0]["args"].pop("purpose"), "lack key fields"),
    (EMAIL, put("response", "effects", 0, "key", value='["case-3","other"]'), ": key"),
    (EMAIL, put("response", "effects", 0, "args", "body", value="changed"), "effect id"),
    (REFUND, value_budget, "value budget"),
    (REFUND, put("response", "writes", value=[]), "!= declared"),
    (REFUND, without_refunded_read, "was not read first"),
    (TRIAGE, put("response", "children", value=[{"workflow": "stranger", "case_id": "k"}]), "does not use child"),
]


@pytest.mark.parametrize("name, mutate, problem", CHECKS, ids=[c[2] for c in CHECKS])
def test_verify_reports_each_check(name: str, mutate: Callable[[dict], None], problem: str) -> None:
    """One mutation of a valid fixture per check: exactly that problem, and no other."""
    fx = load(builder.OUT / f"{name}.json")
    docs = {"manifest": load(builder.OUT / "00-manifest.json")["response"], **fx}
    mutate(docs)
    problems = verify_invoke(Manifest.model_validate(docs["manifest"]), InvokeRequest.model_validate(docs["request"]),
                             InvokeResponse.model_validate(docs["response"]))
    assert len(problems) == 1 and problem in problems[0], problems
