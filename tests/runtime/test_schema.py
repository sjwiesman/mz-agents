"""The engine generator, without a database."""

from __future__ import annotations

import json

import pytest

from mz_agents.cli import load_manifest, main
from mz_agents.protocol import Manifest
from mz_agents.runtime.schema import EngineSchema, SchemaError
from mz_agents.runtime.sqltext import statements
from tests.protocol.fixtures import OUT as FIXTURES

BLENDER = FIXTURES / "00-manifest.json"


def blender() -> dict:
    return json.loads(BLENDER.read_text())["response"]


def manifest(**overrides) -> Manifest:
    return Manifest.model_validate({**blender(), **overrides})


def test_markers_are_all_filled() -> None:
    sql = EngineSchema.from_manifests([manifest()]).views_sql()
    assert "/*@" not in sql and "ESC(" not in sql


def test_world_arms_cover_views_and_case_columns() -> None:
    sql = EngineSchema.from_manifests([manifest()]).views_sql()
    assert "'row:support.orders/' || replace(" in sql
    assert "'/tracking_no' AS key" in sql
    assert "'row:support.refund_policy/' || '_' || '/auto_limit_cents'" in sql
    assert "'row:support.open_tickets/'" in sql  # case columns are readable keys too


def test_step_ancestors_are_transitive() -> None:
    sql = EngineSchema.from_manifests([manifest()]).views_sql()
    assert "('order_exception'::text, 'reply'::text, 'triage'::text, 2)" in sql


def test_empty_manifest_generates_valid_shapes() -> None:
    sql = EngineSchema.from_manifests([]).views_sql()
    assert "WHERE false" in sql
    assert len(statements(sql)) > 40


def test_versions_merge_columns() -> None:
    a = blender()
    b = blender()
    b["code_version"] = "v2"
    b["workflows"][0]["views"][0]["columns"] = ["total_cents", "currency"]
    schema = EngineSchema.from_manifests([Manifest.model_validate(a), Manifest.model_validate(b)])
    assert schema.relations["support.orders"].columns == ["total_cents", "tracking_no", "currency"]


def test_versions_must_agree_on_steps_and_keys() -> None:
    b = blender()
    b["workflows"][0]["steps"] = [{"name": "triage"}, {"name": "reply", "after": "triage"}]
    with pytest.raises(SchemaError, match="different steps"):
        EngineSchema.from_manifests([manifest(), Manifest.model_validate(b)])
    c = blender()
    c["workflows"][0]["views"][0]["key"] = "id"
    with pytest.raises(SchemaError, match="key"):
        EngineSchema.from_manifests([manifest(), Manifest.model_validate(c)])


def test_quoting() -> None:
    doc = blender()
    doc["workflows"][0]["views"].append({"relation": "Weird.Table", "key": "Id", "columns": ["it's"]})
    sql = EngineSchema.from_manifests([Manifest.model_validate(doc)]).views_sql()
    assert 'FROM "Weird"."Table"' in sql
    assert "to_jsonb(\"it's\")" in sql
    assert "'/it''s' AS key" in sql


def test_cli_sql(capsys: pytest.CaptureFixture[str]) -> None:
    main(["sql", "--part", "views", str(BLENDER)])
    out = capsys.readouterr().out
    assert "CREATE VIEW due AS" in out and "CREATE TABLE" not in out
    assert load_manifest(str(BLENDER)).code_version == "2026-11-05.1"


def test_cli_reset_requires_yes() -> None:
    with pytest.raises(SystemExit, match="--yes"):
        main(["reset", "--url", "postgresql://nowhere/x"])
