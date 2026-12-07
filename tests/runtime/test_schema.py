"""The engine generator and CLI, without a database."""

from __future__ import annotations

import json

import pytest

from mz_workflows.cli import main
from mz_workflows.protocol import Manifest, manifest_hash
from mz_workflows.runtime.schema import EngineSchema, SchemaError
from tests.protocol.fixtures import OUT as FIXTURES

BLENDER = FIXTURES / "00-manifest.json"


def blender() -> dict:
    return json.loads(BLENDER.read_text())["manifest"]


def manifest(doc: dict | None = None) -> Manifest:
    return Manifest.model_validate(doc or blender())


def test_versions_merge_columns() -> None:
    b = blender()
    b["code_version"] = "v2"
    b["views"][0]["columns"] = ["total_cents", "currency"]
    schema = EngineSchema.from_manifests([manifest(), manifest(b)])
    assert schema.relations["support.orders"].columns == ["total_cents", "tracking_no", "currency"]


def test_versions_must_agree_on_case_sources_and_keys() -> None:
    b = blender()
    b["workflows"][0]["cases"]["columns"] = ["order_id"]
    with pytest.raises(SchemaError, match="case sources"):
        EngineSchema.from_manifests([manifest(), manifest(b)])
    c = blender()
    c["views"][0]["key"] = "id"
    with pytest.raises(SchemaError, match="key"):
        EngineSchema.from_manifests([manifest(), manifest(c)])


def test_versions_must_agree_on_what_the_engine_reads_of_an_action() -> None:
    """The views are generated from one declaration per action. What only a worker reads may differ."""
    b = blender()
    b["code_version"] = "v2"
    b["actions"][0]["retry"] = {"max_attempts": 9, "backoff_ms": 1}
    b["actions"][0]["args_schema"] = {"description": "other"}
    EngineSchema.from_manifests([manifest(), manifest(b)])
    c = blender()
    c["code_version"] = "v3"
    c["actions"][0]["settle_ms"] = (c["actions"][0].get("settle_ms") or 0) + 1000
    with pytest.raises(SchemaError, match="settle_ms"):
        EngineSchema.from_manifests([manifest(), manifest(c)])


def test_the_manifest_hash_covers_the_build() -> None:
    b = blender()
    b["build"] = "another build"
    assert manifest_hash(manifest()) != manifest_hash(manifest(b))
    assert manifest_hash(manifest()) == manifest_hash(manifest(blender()))


def test_cli_reset_requires_yes() -> None:
    with pytest.raises(SystemExit, match="--yes"):
        main(["reset", "--url", "postgresql://nowhere/x"])
