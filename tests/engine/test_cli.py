"""`mz-workflows deploy`, `maintain`, `stop`, `decide`, `rollout` and `dev` against a scratch database."""

from __future__ import annotations

import json
import os
import queue
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
from datetime import timedelta
from pathlib import Path

import psycopg
import pytest

from mz_workflows import Ctx, Endpoint, Workflow
from mz_workflows.cli import main
from mz_workflows.client import CaseResult, Client
from mz_workflows.runtime.sqltext import trusted
from mz_workflows.testing import _url_for
from tests.conftest import MZ_URL

pytestmark = pytest.mark.usefixtures("mz")


def test_deploy_then_maintain(tmp_path: Path) -> None:
    wf = Workflow("w")

    @wf.run
    def go(ctx: Ctx, inp: dict) -> str:
        return "ok"

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(Endpoint([wf], code_version="v").manifest().model_dump(mode="json", by_alias=True)))
    db = f"cli_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(trusted(f"CREATE DATABASE {db}"))
    url = _url_for(MZ_URL, db)
    try:
        main(["deploy", "--url", url, str(manifest)])
        main(["deploy", "--url", url, str(manifest)])  # Deploying again is a no-op for state.
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO agents.facts (workflow, case_id, kind, payload, at) "
                "VALUES ('w', 'c', 'start', '{}', now())"
            )
            assert conn.execute("SELECT workflow, case_id FROM agents.due").fetchall() == [("w", "c")]
        main(["maintain", "--url", url, str(manifest)])
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(trusted(f"DROP DATABASE IF EXISTS {db} CASCADE"))


def test_stop_writes_a_stop(tmp_path: Path) -> None:
    wf = Workflow("w")

    @wf.run
    def go(ctx: Ctx, inp: dict) -> str:
        return "ok"

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(Endpoint([wf], code_version="v").manifest().model_dump(mode="json", by_alias=True)))
    db = f"cli_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(trusted(f"CREATE DATABASE {db}"))
    url = _url_for(MZ_URL, db)
    try:
        main(["deploy", "--url", url, str(manifest)])
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO agents.facts (workflow, case_id, kind, payload, at) "
                "VALUES ('w', 'c', 'start', '{}', now())"
            )
            assert conn.execute("SELECT case_id FROM agents.cases").fetchall() == [("c",)]
            main(["stop", "--url", url, "w", "c"])
            assert conn.execute("SELECT workflow, case_id FROM agents.facts WHERE kind = 'stop'").fetchall() == [
                ("w", "c")
            ]
            assert conn.execute("SELECT case_id FROM agents.cases").fetchall() == []
            assert conn.execute("SELECT * FROM agents.due").fetchall() == []
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(trusted(f"DROP DATABASE IF EXISTS {db} CASCADE"))


def test_decide_records_a_decision(tmp_path: Path, capsys) -> None:
    wf = Workflow("w")

    @wf.run
    def go(ctx: Ctx, inp: dict) -> str:
        return "ok"

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(Endpoint([wf], code_version="v").manifest().model_dump(mode="json", by_alias=True)))
    db = f"cli_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(trusted(f"CREATE DATABASE {db}"))
    url = _url_for(MZ_URL, db)
    eid = "a" * 32
    try:
        main(["deploy", "--url", url, str(manifest)])
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO agents.outbox (workflow, effect_id, action, key, args, state, at) "
                "VALUES ('w', %s, 'pay', '[\"o-1\"]', '{}', 'unknown', now())",
                [eid],
            )
            main(["decide", "--url", url, eid, "done", "--by", "ana", "--result", '{"ref": "re_1"}', "--note", "x"])
            assert f"decided {eid}: done" in capsys.readouterr().out
            assert conn.execute("SELECT choice, result, decided_by, note FROM agents.decisions").fetchall() == [
                ("done", {"ref": "re_1"}, "ana", "x")
            ]
            with pytest.raises(SystemExit, match="already has a decision"):
                main(["decide", "--url", url, eid, "abandon", "--by", "ana"])
            with pytest.raises(SystemExit, match="only with the choice 'done'"):
                main(["decide", "--url", url, "b" * 32, "reissue", "--by", "ana", "--result", "1"])
            with pytest.raises(SystemExit, match="not JSON"):
                main(["decide", "--url", url, eid, "done", "--by", "ana", "--result", "{"])
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(trusted(f"DROP DATABASE IF EXISTS {db} CASCADE"))


def test_rollout_apply_needs_an_endpoint_only_to_move_cases(tmp_path: Path, capsys) -> None:
    wf = Workflow("w")

    @wf.run
    def go(ctx: Ctx, inp: dict) -> str:
        return "ok"

    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps(Endpoint([wf], code_version="v").manifest().model_dump(mode="json", by_alias=True)))
    db = f"cli_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(trusted(f"CREATE DATABASE {db}"))
    url = _url_for(MZ_URL, db)
    try:
        main(["deploy", "--url", url, str(manifest)])
        main(["rollout", "apply", "--url", url, "w", "--to", "v1"])  # No open case: nothing to preview.
        assert "0 open cases move" in capsys.readouterr().out
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO agents.facts (workflow, case_id, kind, payload, at) "
                "VALUES ('w', 'c', 'start', '{}', now())"
            )
            with pytest.raises(SystemExit, match="pass the endpoint serving v2"):
                main(["rollout", "plan", "--url", url, "w", "--to", "v2"])
            main(["rollout", "apply", "--url", url, "w", "--to", "v2", "--canary", "50", "--force"])
            assert conn.execute("SELECT live, canary, canary_percent FROM agents.rollouts").fetchall() == [
                ("v1", "v2", 50)
            ]
    finally:
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(trusted(f"DROP DATABASE IF EXISTS {db} CASCADE"))


def test_dev_starts() -> None:
    """`mz-workflows dev` deploys, serves the endpoint, runs the runtime and prints the endpoint URL."""
    db = f"cli_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(MZ_URL, autocommit=True) as admin:
        admin.execute(trusted(f"CREATE DATABASE {db}"))
    url = _url_for(MZ_URL, db)
    proc = subprocess.Popen(
        [sys.executable, "-m", "mz_workflows.cli", "dev", "tests.engine.dev_app:ENDPOINT", "--url", url],
        cwd=Path(__file__).parents[2],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    lines: queue.Queue[str] = queue.Queue()
    stdout = proc.stdout
    assert stdout is not None
    threading.Thread(target=lambda: [lines.put(line) for line in stdout], daemon=True).start()
    try:
        deadline, seen = time.monotonic() + 60, []
        endpoint = None
        while endpoint is None:
            assert time.monotonic() < deadline and proc.poll() is None, f"dev did not start: {seen}"
            try:
                seen.append(lines.get(timeout=0.5))
            except queue.Empty:
                continue
            endpoint = next((w.rstrip(",") for w in seen[-1].split() if w.startswith("http://")), None)
        with urllib.request.urlopen(endpoint + "/healthz", timeout=5) as resp:
            assert resp.status == 200
        with Client(url) as client:
            assert client.start("dev_echo", "c-1", {"n": 1}).result(timedelta(seconds=30)) == CaseResult(
                "done", {"n": 1}
            )
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        with psycopg.connect(MZ_URL, autocommit=True) as admin:
            admin.execute(trusted(f"DROP DATABASE IF EXISTS {db} CASCADE"))


def test_dev_names_the_docker_command_when_materialize_is_unreachable() -> None:
    with pytest.raises(SystemExit) as raised:
        main(["dev", "tests.engine.dev_app:ENDPOINT", "--url", "postgresql://materialize@127.0.0.1:1/materialize"])
    message = str(raised.value.code)
    assert "docker run" in message and "materialize/materialized" in message and "\n" not in message
