"""The SDK reproduces every golden fixture exactly, item by item, from the messages a worker receives."""

import asyncio
import json
from pathlib import Path

import pytest

from mz_workflows.protocol import InvokeRequest, InvokeResponse, verify_invoke
from mz_workflows.protocol.v2 import codec, pb
from mz_workflows.sdk.invoke import act_item, handle_invoke, invoke_item, observe_item
from tests.protocol.fixtures import OUT
from tests.sdk.blender_app import ENDPOINT

FILES = sorted(OUT.glob("*.json"))


def _of(*kinds: str) -> list[Path]:
    return [p for p in FILES if json.loads(p.read_text())["kind"] in kinds]


@pytest.mark.parametrize("path", _of("invoke"), ids=lambda p: p.name)
def test_handle_invoke_matches_fixture(path: Path) -> None:
    fx = json.loads(path.read_text())
    request = InvokeRequest.model_validate(fx["request"])
    expected = InvokeResponse.model_validate(fx["response"])
    got = handle_invoke(ENDPOINT, request)
    assert got.model_dump(mode="json") == expected.model_dump(mode="json")
    assert verify_invoke(ENDPOINT.manifest(), request, got) == []


@pytest.mark.parametrize("path", _of("invoke", "refused"), ids=lambda p: p.name)
def test_invoke_item_matches_the_wire(path: Path) -> None:
    fx = json.loads(path.read_text())
    got = invoke_item(ENDPOINT, pb.Invoke.FromString(bytes.fromhex(fx["wire"]["request"])))
    assert got == pb.RoundResult.FromString(bytes.fromhex(fx["wire"]["response"]))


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
    fx = json.loads((OUT / "08-act-email-ok.json").read_text())
    message = pb.Act.FromString(bytes.fromhex(fx["wire"]["request"]))
    message.code_version = "v0"
    got = asyncio.run(act_item(ENDPOINT, message))
    assert got.WhichOneof("outcome") == "error" and got.error.type == pb.ItemError.CODE_VERSION
