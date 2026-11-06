"""The SDK reproduces every golden invoke fixture exactly."""

import json
from pathlib import Path

import pytest

from mz_agents.protocol import InvokeRequest, InvokeResponse, verify_invoke
from mz_agents.sdk.invoke import handle_invoke
from tests.protocol.fixtures import OUT
from tests.sdk.blender_app import ENDPOINT

INVOKES = [p for p in sorted(OUT.glob("*.json")) if json.loads(p.read_text())["kind"] == "invoke"]


@pytest.mark.parametrize("path", INVOKES, ids=lambda p: p.name)
def test_handle_invoke_matches_fixture(path: Path) -> None:
    fx = json.loads(path.read_text())
    request = InvokeRequest.model_validate(fx["request"])
    expected = InvokeResponse.model_validate(fx["response"])
    got = handle_invoke(ENDPOINT, request)
    assert got.model_dump(mode="json") == expected.model_dump(mode="json")
    assert verify_invoke(ENDPOINT.manifest(), request, got) == []


def test_manifest_matches_fixture() -> None:
    fx = json.loads((OUT / "00-manifest.json").read_text())
    assert ENDPOINT.manifest().model_dump(mode="json", by_alias=True, exclude_defaults=True) == fx["response"]
