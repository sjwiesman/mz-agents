"""`mz-agents deploy` and `mz-agents maintain` against a scratch database."""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import psycopg
import pytest

from mz_agents.cli import main
from mz_agents.sdk import Ctx, Endpoint, Workflow
from mz_agents.testing import _url_for
from tests.conftest import MZ_URL

pytestmark = pytest.mark.usefixtures("mz")


def test_deploy_then_maintain(tmp_path: Path) -> None:
    wf = Workflow("w")

    @wf.step
    def go(ctx: Ctx, inp: dict) -> str:
        return "ok"

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(Endpoint([wf], code_version="v").manifest().model_dump(mode="json", by_alias=True)))
    db = f"cli_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {db}")
    url = _url_for(MZ_URL, db)
    try:
        main(["deploy", "--url", url, str(manifest)])
        main(["deploy", "--url", url, str(manifest)])  # Deploying again is a no-op for state.
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute("INSERT INTO agents.started (workflow, case_id, input, at) VALUES ('w', 'c', '{}', now())")
            assert conn.execute("SELECT workflow, case_id, step FROM agents.due").fetchall() == [("w", "c", "go")]
        main(["maintain", "--url", url, str(manifest)])
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(f"DROP DATABASE IF EXISTS {db} CASCADE")
