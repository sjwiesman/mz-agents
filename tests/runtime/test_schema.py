"""The engine generator and CLI, without a database."""

from __future__ import annotations

import json

import pytest

from mz_agents.cli import main
from mz_agents.protocol import Manifest
from mz_agents.runtime.schema import EngineSchema, SchemaError
from tests.protocol.fixtures import OUT as FIXTURES

BLENDER = FIXTURES / "00-manifest.json"


def blender() -> dict:
    return json.loads(BLENDER.read_text())["response"]


def manifest(doc: dict | None = None) -> Manifest:
    return Manifest.model_validate(doc or blender())


def test_versions_merge_columns() -> None:
    b = blender()
    b["code_version"] = "v2"
    b["workflows"][0]["views"][0]["columns"] = ["total_cents", "currency"]
    schema = EngineSchema.from_manifests([manifest(), manifest(b)])
    assert schema.relations["support.orders"].columns == ["total_cents", "tracking_no", "currency"]


def test_versions_must_agree_on_steps_and_keys() -> None:
    b = blender()
    b["workflows"][0]["steps"] = [{"name": "triage"}, {"name": "reply", "after": "triage"}]
    with pytest.raises(SchemaError, match="steps"):
        EngineSchema.from_manifests([manifest(), manifest(b)])
    c = blender()
    c["workflows"][0]["views"][0]["key"] = "id"
    with pytest.raises(SchemaError, match="key"):
        EngineSchema.from_manifests([manifest(), manifest(c)])


def test_cli_reset_requires_yes() -> None:
    with pytest.raises(SystemExit, match="--yes"):
        main(["reset", "--url", "postgresql://nowhere/x"])
