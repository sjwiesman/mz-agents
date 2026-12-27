"""A fresh installation through the public CLIs. The runtime and the worker are separate processes."""

import asyncio
import subprocess
import sys
from contextlib import asynccontextmanager

from psycopg.conninfo import make_conninfo

from tests.ddir.test_quote import OUTPUT, quotes, setup, wait
from tests.reference.db import scratch

app = quotes([])
TARGET = "tests.ddir.test_cli:app"

# Importing any of these in a runtime process raises ModuleNotFoundError.
BLOCKED = [
    "examples",
    "greenlet",
    "mz_workflows_host",
    "mz_workflows",
    "pydantic",
    "tests",
]
ISOLATED = f"import sys; sys.modules.update(dict.fromkeys({BLOCKED}))\n"
RUNTIME = ISOLATED + "import runpy; runpy.run_module('mz_workflows_runtime.cli', run_name='__main__', alter_sys=True)"
LOAD = """
from pathlib import Path
from mz_workflows_runtime.registration import registration
from mz_workflows_runtime.registry import load
deployed = load(Path(sys.argv[1]).read_bytes())
assert list(registration(deployed, "test", 30))
print(deployed.fingerprint, *deployed.functions)
"""


@asynccontextmanager
async def command(*args, stderr=None):
    process = await asyncio.create_subprocess_exec(sys.executable, *args, stdout=subprocess.PIPE, stderr=stderr)
    try:
        yield process
    finally:
        if process.returncode is None:
            process.terminate()
        await process.wait()


def runtime(*args, stderr=None):
    return command("-c", RUNTIME, *args, stderr=stderr)


def sdk(*args):
    return command("-m", "mz_workflows.sdk.cli", *args)


def python(*args) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, *args], capture_output=True, text=True, timeout=60)


def test_the_runtime_never_imports_the_sdk(tmp_path):
    artifact = tmp_path / "app.pb"
    built = python("-m", "mz_workflows.sdk.cli", "build", TARGET, "--out", str(artifact))
    assert built.returncode == 0, built.stderr
    assert built.stdout.strip() == app.fingerprint
    assert artifact.read_bytes() == app.build_artifact()

    for name in BLOCKED:
        blocked = python("-c", f"{ISOLATED}import {name}")
        assert blocked.returncode and "ModuleNotFoundError" in blocked.stderr, name

    loaded = python("-c", ISOLATED + LOAD, str(artifact))
    assert loaded.returncode == 0, loaded.stderr
    assert loaded.stdout.split() == [app.fingerprint, "quote"]

    usage = python("-c", RUNTIME, "--help")
    assert usage.returncode == 0, usage.stderr
    assert all(name in usage.stdout for name in ("install", "run", "replay", "maintain"))


def test_quote_cli(mz, tmp_path):
    artifact = str(tmp_path / "app.pb")

    async def run():
        with scratch(mz) as db:
            setup(db)
            url = make_conninfo(mz, dbname=db.info.dbname)
            async with asyncio.timeout(45):
                async with sdk("build", TARGET, "--out", artifact) as build:
                    assert await build.wait() == 0
                async with runtime("install", artifact, "--url", url) as install:
                    assert await install.wait() == 0
                async with runtime("run", "--port", "0", "--url", url) as engine:
                    assert engine.stdout
                    address = (await engine.stdout.readline()).decode().strip()
                    assert address.startswith("ws://")
                    async with sdk("serve", TARGET, "--connect", address):
                        await wait(db, OUTPUT, [("A17", 12)])
                        db.execute("UPDATE app.rates SET price=5 WHERE zone='West'")
                        await wait(db, OUTPUT, [("A17", 15)])
                        [(n,)] = db.execute("SELECT count(*) FROM mw.obsolete").fetchall()
                        assert n > 0
                        async with runtime("maintain", "--limit", "1", "--url", url) as maintenance:
                            assert await maintenance.wait() == 0
                        await wait(db, "SELECT count(*) FROM mw.obsolete", [(0,)])
                        await wait(db, OUTPUT, [("A17", 15)])

                # The receipts of the first session are gone, so a second one must not start by accident.
                async with runtime("run", "--port", "0", "--url", url, stderr=subprocess.PIPE) as second:
                    _, error = await second.communicate()
                    assert second.returncode == 1 and error.startswith(b"An earlier session has used this database")
                async with runtime("run", "--port", "0", "--url", url, "--allow-repeats") as engine:
                    assert engine.stdout
                    assert (await engine.stdout.readline()).startswith(b"ws://")

    asyncio.run(run())
