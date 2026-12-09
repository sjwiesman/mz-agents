"""The SDK reproduces every golden fixture exactly, item by item, from the messages a worker receives."""

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from mz_workflows.protocol import InvokeRequest, InvokeResponse, verify_invoke
from mz_workflows.protocol.v2 import codec, pb
from mz_workflows.sdk.invoke import Invocation, Miss, VersionMismatch, act_item, item_error, observe_item
from tests.protocol.fixtures import OUT
from tests.sdk.blender_app import ENDPOINT

FILES = sorted(OUT.glob("*.json"))


def _of(*kinds: str) -> list[Path]:
    return [p for p in FILES if json.loads(p.read_text())["kind"] in kinds]


@pytest.mark.parametrize("path", _of("invoke"), ids=lambda p: p.name)
def test_an_invocation_matches_its_fixture(path: Path) -> None:
    """Each attempt misses the keys of the fixture's next fetch, and the last one gives its response."""
    fx = json.loads(path.read_text())
    invocation = Invocation(ENDPOINT, InvokeRequest.model_validate(fx["request"]))
    expected = InvokeResponse.model_validate(fx["response"])
    for fetch in fx.get("fetches", []):
        assert invocation.attempt() == Miss(fetch["keys"])
        invocation.add(fetch["values"], fetch["absent"])
    got = invocation.attempt()
    assert isinstance(got, InvokeResponse)
    assert got.model_dump(mode="json") == expected.model_dump(mode="json")
    assert verify_invoke(ENDPOINT.manifest(), invocation.request, got) == []
    assert invocation.attempts == len(fx.get("fetches", [])) + 1


def _answer(wire: dict[str, Any]) -> pb.RoundResult:
    """What a worker answers the fixture's `Invoke` with, sending each of its `Fetch` messages on the way."""
    try:
        invocation = Invocation(ENDPOINT, codec.invoke_request(pb.Invoke.FromString(bytes.fromhex(wire["request"]))))
        for fetch in wire.get("fetches", []):
            missed = invocation.attempt()
            assert isinstance(missed, Miss)
            assert pb.Fetch(keys=missed.keys) == pb.Fetch.FromString(bytes.fromhex(fetch["fetch"]))
            values = pb.Values.FromString(bytes.fromhex(fetch["values"]))
            invocation.add({e.key: e.value for e in values.present}, values.absent)
        got = invocation.attempt()
        assert isinstance(got, InvokeResponse)
        return codec.round_result(got)
    except (LookupError, VersionMismatch) as e:  # A refusal is the item's answer.
        return pb.RoundResult(error=item_error(e))


@pytest.mark.parametrize("path", _of("invoke", "refused"), ids=lambda p: p.name)
def test_an_invocation_matches_the_wire(path: Path) -> None:
    fx = json.loads(path.read_text())
    assert _answer(fx["wire"]) == pb.RoundResult.FromString(bytes.fromhex(fx["wire"]["response"]))


@pytest.mark.parametrize("path", _of("observe"), ids=lambda p: p.name)
def test_observe_item_matches_fixture(path: Path) -> None:
    """A stand-in observable's answer is its own, so only a failure, which runs no body, is compared whole."""
    fx = json.loads(path.read_text())
    got = asyncio.run(observe_item(ENDPOINT, pb.Observe.FromString(bytes.fromhex(fx["wire"]["request"]))))
    expected = pb.ObserveResult.FromString(bytes.fromhex(fx["wire"]["response"]))
    assert got.WhichOneof("outcome") == expected.WhichOneof("outcome")
    if expected.WhichOneof("outcome") == "failure":
        res = codec.observe_response(got).model_dump(mode="json", by_alias=True)
        res["error"].pop("traceback", None)
        want = codec.observe_response(expected).model_dump(mode="json", by_alias=True)
        want["error"].pop("traceback", None)
        assert res == want


def test_an_act_for_another_code_version_is_refused() -> None:
    fx = json.loads((OUT / "07-act-email-ok.json").read_text())
    message = pb.Act.FromString(bytes.fromhex(fx["wire"]["request"]))
    message.code_version = "v0"
    got = asyncio.run(act_item(ENDPOINT, message))
    assert got.WhichOneof("outcome") == "error" and got.error.type == pb.ItemError.CODE_VERSION
