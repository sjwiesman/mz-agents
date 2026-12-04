"""The golden fixtures validate, verify and agree with the builder, and verify_invoke reports each check."""

import json
from collections.abc import Callable
from pathlib import Path

import pytest

from mz_workflows.protocol import (
    ACT_RESPONSE,
    OBSERVE_RESPONSE,
    ActRequest,
    BatchResults,
    InvokeBatch,
    InvokeRequest,
    InvokeResponse,
    Manifest,
    ObserveBatch,
    ObserveRequest,
    call_fingerprint,
    verify_invoke,
)
from mz_workflows.protocol.keys import result_key
from mz_workflows.protocol.models import ObserveCall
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
    elif kind == "observe":
        req = ObserveRequest.model_validate(fx["request"])
        OBSERVE_RESPONSE.validate_python(fx["response"])
        observable = manifest.observable(req.observable)
        assert observable is not None and observable.version == req.version
    elif kind == "act":
        req = ActRequest.model_validate(fx["request"])
        ACT_RESPONSE.validate_python(fx["response"])
        assert manifest.action(req.action) is not None
    elif kind == "invoke_batch":
        batch = InvokeBatch.model_validate(fx["request"])
        results = BatchResults.model_validate(fx["response"]).results
        assert len(results) == len(batch.requests)
        for req, item in zip(batch.requests, results, strict=True):
            if item.response is not None:
                assert verify_invoke(manifest, req, InvokeResponse.model_validate(item.response)) == []
    elif kind == "observe_batch":
        batch = ObserveBatch.model_validate(fx["request"])
        results = BatchResults.model_validate(fx["response"]).results
        assert len(results) == len(batch.requests)
        for item in results:
            assert item.response is not None
            OBSERVE_RESPONSE.validate_python(item.response)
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


def tool_call(observable: str, version: str) -> Callable[[dict], None]:
    """Replaces the classify call with a correctly fingerprinted and awaited call of `observable`."""

    def mutate(docs: dict) -> None:
        req, res = docs["request"], docs["response"]
        call = {"kind": "observe", "observable": observable, "version": version, "args": ["TRK-1"]}
        fp = call_fingerprint(req["workflow"], req["case_id"], ObserveCall.model_validate(call))
        res["calls"] = [{"fingerprint": fp, "kind": "observe", "request": call}]
        res["reads"][-1] = {"key": result_key(fp)}
        res["suspended_on"] = [result_key(fp)]
        req["snapshot"]["absent"] = [result_key(fp)]

    return mutate


def value_budget(docs: dict) -> None:
    (refund,) = [a for a in docs["manifest"]["actions"] if a["name"] == "payments.refund"]
    refund["budget"] = {"value_limit": 100, "value_ms": 60_000}


TRIAGE, APPROVAL, EMAIL, REFUND = (
    "03-run1-r3-pending",
    "05-run3-r2-pending-approval",
    "07-run5-r2-pending-effect",
    "12-refund-pending-effect",
)


# One row per check in verify_invoke.
CHECKS = [
    (TRIAGE, put("request", "workflow", value="nope"), "is not in the manifest"),
    (TRIAGE, put("request", "code_version", value="old"), "code_version"),
    (
        "01-run1-r1-needs",
        put("response", "missing", 0, value="row:support.open_tickets/case-3/body"),
        "already in the snapshot",
    ),
    (TRIAGE, put("response", "reads", 0, value={"key": "row:support.orders/o-9/total_cents"}), "not in the snapshot"),
    (TRIAGE, tool_call("other.observable", "1"), "does not use observable"),
    (TRIAGE, tool_call("carrier.track", "999"), "observable version"),
    (TRIAGE, put("response", "calls", 0, "request", "args", value=[]), "call fingerprint"),
    (APPROVAL, put("response", "approvals", 0, "material", value={"amount": 1}), "approval"),
    (EMAIL, put("response", "effects", 0, "action", value="other.action"), "does not use action"),
    (EMAIL, put("response", "effects", 0, "args", value=["case-3"]), "args must be an object"),
    (EMAIL, lambda docs: docs["response"]["effects"][0]["args"].pop("purpose"), "lack key fields"),
    (EMAIL, put("response", "effects", 0, "key", value='["case-3","other"]'), ": key"),
    (EMAIL, put("response", "effects", 0, "mode", value="maintain"), "effect id"),
    (REFUND, value_budget, "value budget"),
    (TRIAGE, put("response", "children", value=[{"workflow": "stranger", "case_id": "k"}]), "does not use child"),
    (TRIAGE, put("response", "sleeps_until", value=5), "sleeps_until"),
]


@pytest.mark.parametrize("name, mutate, problem", CHECKS, ids=[c[2] for c in CHECKS])
def test_verify_reports_each_check(name: str, mutate: Callable[[dict], None], problem: str) -> None:
    """One mutation of a valid fixture per check: exactly that problem, and no other."""
    fx = load(builder.OUT / f"{name}.json")
    docs = {"manifest": load(builder.OUT / "00-manifest.json")["response"], **fx}
    mutate(docs)
    problems = verify_invoke(
        Manifest.model_validate(docs["manifest"]),
        InvokeRequest.model_validate(docs["request"]),
        InvokeResponse.model_validate(docs["response"]),
    )
    assert len(problems) == 1 and problem in problems[0], problems
