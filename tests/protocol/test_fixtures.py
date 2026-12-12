"""The golden fixtures validate, verify and agree with the builder, and verify_invoke reports each check."""

import json
from collections.abc import Callable
from pathlib import Path

import pytest

from mz_workflows.protocol import (
    ActRequest,
    InvokeRequest,
    InvokeResponse,
    Manifest,
    ObserveRequest,
    call_fingerprint,
    verify_invoke,
)
from mz_workflows.protocol.keys import result_key
from mz_workflows.protocol.models import ACT_RESPONSE, OBSERVE_RESPONSE, ObserveCall
from mz_workflows.protocol.v2 import codec, pb
from tests.protocol import fixtures as builder

FILES = sorted(builder.OUT.glob("*.json"))


def load(path: Path) -> dict:
    return json.loads(path.read_text())


def test_fetching_changes_no_answer() -> None:
    """The same invocation answers the same whether its keys came with the Invoke or by fetches."""
    fetched, warm = load(builder.OUT / "01-run1-pending.json"), load(builder.OUT / "02-run1-pending-warm.json")
    assert fetched["fetches"] and "fetches" not in warm
    assert fetched["response"] == warm["response"]
    assert fetched["wire"]["response"] == warm["wire"]["response"]


def test_fixtures_match_builder() -> None:
    built = builder.build()
    assert sorted(built) == [p.name for p in FILES], "run: uv run python -m tests.protocol.fixtures"
    for name, fixture in built.items():
        assert (builder.OUT / name).read_text() == builder.render(fixture), f"{name} is stale"


@pytest.fixture(scope="module")
def manifest() -> Manifest:
    return Manifest.model_validate(load(builder.OUT / "00-manifest.json")["manifest"])


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.name)
def test_fixture_validates_and_verifies(path: Path, manifest: Manifest) -> None:
    fx = load(path)
    kind = fx["kind"]
    if kind == "manifest":
        Manifest.model_validate(fx["manifest"])
        return
    sent, answer = bytes.fromhex(fx["wire"]["request"]), bytes.fromhex(fx["wire"]["response"])
    if kind == "invoke":
        req = InvokeRequest.model_validate(fx["request"])
        res = InvokeResponse.model_validate(fx["response"])
        got = codec.invoke_request(pb.Invoke.FromString(sent))
        assert dict(got.snapshot.values) == req.snapshot.values
        assert set(got.snapshot.absent) == set(req.snapshot.absent)
        assert (got.invocation_id, got.code_version, got.workflow, got.case_id, got.reason) == (
            req.invocation_id,
            req.code_version,
            req.workflow,
            req.case_id,
            req.reason,
        )
        assert (got.read_at, dict(got.timers), list(got.held)) == (req.read_at, dict(req.timers), list(req.held))
        assert codec.invoke_response(pb.RoundResult.FromString(answer)) == res
        # The answer verifies against the Invoke with what its fetches were answered with, and each Fetch
        # names only keys not sent before it.
        grown = codec.sent_invoke(req)
        fetches = fx.get("fetches", [])
        assert len(fx["wire"].get("fetches", [])) == len(fetches)
        for fetch, messages in zip(fetches, fx["wire"].get("fetches", []), strict=True):
            asked = pb.Fetch.FromString(bytes.fromhex(messages["fetch"]))
            values = pb.Values.FromString(bytes.fromhex(messages["values"]))
            assert list(asked.keys) == fetch["keys"] and not any(grown.knows(k) for k in asked.keys)
            assert values.read_at == req.read_at and not values.more
            assert {e.key: codec.loads(e.value) for e in values.present} == codec.loads(codec.dumps(fetch["values"]))
            assert list(values.absent) == fetch["absent"]
            assert sorted([*fetch["values"], *fetch["absent"]]) == sorted(fetch["keys"])
            grown = grown.with_values({e.key: e.value.decode() for e in values.present}, values.absent)
        if fetches:
            assert verify_invoke(manifest, codec.sent_invoke(req), res) != [], "a read the Invoke did not carry"
        assert verify_invoke(manifest, grown, res) == []
    elif kind == "refused":
        InvokeRequest.model_validate(fx["request"])
        error = pb.RoundResult.FromString(answer).error
        assert pb.ItemError.Type.Name(error.type).lower() == fx["response"]["error"]["type"]
        assert error.message == fx["response"]["error"]["message"]
    elif kind == "observe":
        req = ObserveRequest.model_validate(fx["request"])
        res = OBSERVE_RESPONSE.validate_python(fx["response"])
        observable = manifest.observable(req.observable)
        assert observable is not None and observable.version == req.version
        assert codec.observe_request(pb.Observe.FromString(sent)).model_dump(mode="json") == req.model_dump(mode="json")
        assert codec.observe_response(pb.ObserveResult.FromString(answer)) == res
    elif kind == "act":
        req = ActRequest.model_validate(fx["request"])
        res = ACT_RESPONSE.validate_python(fx["response"])
        assert manifest.action(req.action) is not None
        assert codec.act_request(pb.Act.FromString(sent)).model_dump(mode="json") == req.model_dump(mode="json")
        assert codec.act_response(pb.ActResult.FromString(answer)) == res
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
    "02-run1-pending-warm",
    "04-run3-pending-approval",
    "06-run5-pending-effect",
    "11-refund-pending-effect",
)


# One row per check in verify_invoke.
def foreign_timer(docs: dict) -> None:
    """A read of another case's timer, which the snapshot holds."""
    key = "after:order_exception/case-9/nap"
    docs["request"]["snapshot"].setdefault("absent", []).append(key)
    docs["response"]["reads"].append({"key": key, "fire_at": docs["request"]["read_at"] + 1000})


CHECKS = [
    (TRIAGE, put("request", "workflow", value="nope"), "is not in the manifest"),
    (TRIAGE, put("request", "code_version", value="old"), "code_version"),
    (TRIAGE, put("response", "reads", 0, value={"key": "row:support.orders/o-9/total_cents"}), "not in the snapshot"),
    (TRIAGE, tool_call("other.observable", "1"), "does not use observable"),
    (TRIAGE, foreign_timer, "a timer of another case"),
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
    for fetch in fx.get("fetches", []):  # Checked against everything the invocation was sent.
        fx["request"]["snapshot"]["values"].update(fetch["values"])
        fx["request"]["snapshot"].setdefault("absent", []).extend(fetch["absent"])
    docs = {**fx, "manifest": load(builder.OUT / "00-manifest.json")["manifest"]}
    mutate(docs)
    problems = verify_invoke(
        Manifest.model_validate(docs["manifest"]),
        InvokeRequest.model_validate(docs["request"]),
        InvokeResponse.model_validate(docs["response"]),
    )
    assert len(problems) == 1 and problem in problems[0], problems
