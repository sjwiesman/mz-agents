"""The deployed set: what `deploy`, `retire` and maintenance write, and what a runtime routes by."""

from __future__ import annotations

import io
from datetime import timedelta

import pytest

from mz_workflows.protocol import Manifest, manifest_hash
from mz_workflows.runtime.audit import export
from mz_workflows.runtime.deploy import (
    ENGINE_FORMAT,
    EngineFormatError,
    RetireRefused,
    check_format,
    deploy,
    deployed,
    maintain,
    retire,
)
from mz_workflows.runtime.schema import SchemaError
from tests.engine.harness import (
    SETUP,
    Engine,
    admissible,
    eligible_row,
    fresh_deployed,
    manifest,
    payment,
    refund,
    ticket,
)


def version(code_version: str, **changes: object) -> Manifest:
    return manifest().model_copy(update={"code_version": code_version, **changes})


def versions(e: Engine) -> list[str]:
    return [r[0] for r in e.query("SELECT code_version FROM deployed ORDER BY 1")]


def test_a_deploy_adds_to_the_set_and_replace_sets_it(mz: str) -> None:
    v1, v2 = version("v1"), version("v2")
    with fresh_deployed([v1], SETUP) as e:
        assert versions(e) == ["v1"]
        deploy(e.conn, [v2], e.schema)
        assert versions(e) == ["v1", "v2"]
        assert [d.manifest.code_version for d in deployed(e.conn, e.schema)] == ["v1", "v2"]  # Oldest first.

        # A manifest takes the place of the one deployed for its code version.
        rebuilt = version("v1", build="another build")
        deploy(e.conn, [rebuilt], e.schema)
        assert versions(e) == ["v1", "v2"]
        assert manifest_hash(rebuilt) in {r[0] for r in e.query("SELECT hash FROM deployed")}
        assert manifest_hash(v1) not in {r[0] for r in e.query("SELECT hash FROM deployed")}

        # Deploying what is deployed writes no new set.
        sets = e.query("SELECT count(*) FROM deployed_sets")
        deploy(e.conn, [v2], e.schema)
        assert e.query("SELECT count(*) FROM deployed_sets") == sets

        deploy(e.conn, [version("v3")], e.schema, replace=True)
        assert versions(e) == ["v3"]


def test_a_set_that_cannot_be_deployed_together_changes_nothing(mz: str) -> None:
    with fresh_deployed([version("v1")], SETUP) as e:
        actions = list(manifest().actions)
        actions[0] = actions[0].model_copy(update={"settle_ms": (actions[0].settle_ms or 0) + 5000})
        before = e.query("SELECT count(*) FROM deployed_sets"), e.query("SELECT count(*) FROM deployed_manifests")
        with pytest.raises(SchemaError, match="settle_ms"):
            deploy(e.conn, [version("v2", actions=actions)], e.schema)
        assert (e.query("SELECT count(*) FROM deployed_sets"), e.query("SELECT count(*) FROM deployed_manifests")) == (
            before
        )
        assert versions(e) == ["v1"]


def test_retire_is_refused_while_the_version_is_named(mz: str) -> None:
    with fresh_deployed([version("v1"), version("v2")], SETUP) as e:
        with pytest.raises(LookupError, match="not deployed"):
            retire(e.conn, "v9", e.schema)
        e.execute(
            "INSERT INTO rollout (workflow, live, canary, canary_percent, drain, at) "
            "VALUES ('order_exception', 'v1', NULL, 0, false, now())"
        )
        ticket(e, "r-1", "ro-1")
        with pytest.raises(RetireRefused) as refused:
            retire(e.conn, "v1", e.schema)
        assert refused.value.uses == {"rollout": 1, "case": 1}
        assert versions(e) == ["v1", "v2"]
        assert retire(e.conn, "v2", e.schema) == {}
        assert versions(e) == ["v1"]
        assert retire(e.conn, "v1", e.schema, force=True) == {"rollout": 1, "case": 1}
        assert versions(e) == []


def test_maintenance_deletes_what_the_newest_set_no_longer_names(mz: str) -> None:
    v1, v2 = version("v1"), version("v2")
    with fresh_deployed([v1], SETUP) as e:
        deploy(e.conn, [v2], e.schema, replace=True)
        assert e.query("SELECT count(*) FROM deployed_sets") == [(2,)]
        assert e.query("SELECT count(*) FROM deployed_manifests") == [(2,)]
        maintain(e.conn, e.schema)  # Within the retention: nothing goes.
        assert e.query("SELECT count(*) FROM deployed_sets") == [(2,)]
        maintain(e.conn, e.schema, retention=timedelta(0))
        assert e.query("SELECT count(*) FROM deployed_sets") == [(1,)]
        assert [r[0] for r in e.query("SELECT code_version FROM deployed_manifests")] == ["v2"]
        assert versions(e) == ["v2"]


def test_eligible_carries_the_code_version_of_the_declaring_run(engine: Engine, ns: str) -> None:
    case, order, eid = f"{ns}-c", f"{ns}-o", f"{ns}-e"
    ticket(engine, case, order)
    payment(engine, order)
    served = manifest().code_version
    engine.record_run(f"{ns}-r1", case, status="pending", effects=[refund(order, eid)], code_version=served)
    engine.wait_for(lambda: admissible(engine, eid))
    assert engine.query("SELECT code_version FROM eligible WHERE effect_id = %s", [eid]) == [(served,)]
    assert eligible_row(engine, eid)[-1] == served


def test_an_engine_in_another_format_is_refused(mz: str) -> None:
    """The first deploy records the tables' format. Deploy, the deployed set (which run, maintain and retire
    read) and export refuse an engine in another format, and an engine with a set but no format is format
    1, deployed before formats were recorded."""
    with fresh_deployed([version("v1")], SETUP) as e:
        assert e.query("SELECT format FROM engine_format") == [(ENGINE_FORMAT,)]
        deploy(e.conn, [version("v2")], e.schema)
        assert e.query("SELECT count(*) FROM engine_format") == [(1,)]
        check_format(e.conn, e.schema)

        e.execute("INSERT INTO engine_format (format, at) VALUES (%s, now())", [ENGINE_FORMAT + 1])
        for refused in (
            lambda: deploy(e.conn, [version("v3")], e.schema),
            lambda: deployed(e.conn, e.schema),
            lambda: maintain(e.conn, e.schema),
            lambda: export(e.conn, io.StringIO(), 0, e.schema),
        ):
            with pytest.raises(EngineFormatError, match=f"format {ENGINE_FORMAT + 1}"):
                refused()
        assert "v3" not in versions(e)

        e.execute("DELETE FROM engine_format")
        with pytest.raises(EngineFormatError, match="format 1"):
            deployed(e.conn, e.schema)
