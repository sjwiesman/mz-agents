"""The SDK reproduces every golden invoke and batch fixture exactly."""

import asyncio
import json
from collections.abc import Callable
from pathlib import Path

import pytest
from pydantic import BaseModel

from mz_workflows.protocol import OBSERVE_RESPONSE, BatchItem, InvokeRequest, InvokeResponse, verify_invoke
from mz_workflows.sdk.invoke import handle_invoke, invoke_batch, observe_batch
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


def _items(results: list[dict], parse: Callable[[dict], BaseModel]) -> list:
    """Each item as its parsed response, without the traceback a failure carries, or as its error."""
    out = []
    for r in results:
        item = BatchItem.model_validate(r)
        if item.error is not None:
            out.append(item.error)
            continue
        assert item.response is not None
        res = parse(item.response).model_dump(mode="json", by_alias=True)
        if isinstance(res.get("error"), dict):
            res["error"].pop("traceback", None)
        out.append(res)
    return out


def test_invoke_batch_matches_fixture() -> None:
    fx = json.loads((OUT / "13-invoke-batch.json").read_text())
    got = invoke_batch(ENDPOINT, fx["request"]["requests"])
    parse = InvokeResponse.model_validate
    assert _items(got, parse) == _items(fx["response"]["results"], parse)


def test_observe_batch_matches_fixture() -> None:
    fx = json.loads((OUT / "14-observable-batch.json").read_text())
    got = asyncio.run(observe_batch(ENDPOINT, fx["request"]["requests"]))
    parse = OBSERVE_RESPONSE.validate_python
    assert _items(got, parse) == _items(fx["response"]["results"], parse)
