"""Run the scenarios of a worker without an SDK against an installed runtime.

scripts/check_standalone.sh runs this where only the wheels of the contracts and the runtime are
installed. It is a script and not a pytest module, because the environment of the other tests has the
SDK. scenarios.py says what a runtime has to do. This file starts one and checks what is specific to
the Python runtime: its wheels, the deployment it stores, its exit status and its error messages.

Another runtime needs a command that supports two calls:

    COMMAND install ARTIFACT --url URL    install the artifact file in this database and exit with 0
    COMMAND run --port 0 --url URL        print ws://HOST:PORT/PATH as the first line and serve until SIGTERM

Pass it as arguments, with a path that is absolute or relative to the root of the checkout:

    bash scripts/check_standalone.sh COMMAND [ARGUMENT...]

Then the runtime wheel is not installed, and the scenarios alone decide.
"""

import asyncio
import hashlib
import subprocess
import sys
from contextlib import asynccontextmanager
from importlib.util import find_spec, module_from_spec, spec_from_file_location
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg

import mz_workflows_contracts

RUNTIME = [sys.executable, "-I", "-m", "mz_workflows_runtime.cli"]
ABSENT = [
    "mz_workflows",
    "mz_workflows_core",
    "mz_sdk_python",
    "mz_workflows_host",
    "greenlet",
    "pydantic",
    "examples",
    "tests",
]
CHECKOUT = Path(__file__).resolve().parents[3]


def check_environment(absent: list[str]):
    present = [name for name in absent if find_spec(name)]
    assert not present, f"not isolated: {present}"
    installed = Path(mz_workflows_contracts.__path__[0]).resolve()
    assert not installed.is_relative_to(CHECKOUT / "packages"), "this checks installed wheels, not the checkout"


class Command:
    """A runtime behind a command line. It gets a database URL and nothing about the application."""

    def __init__(self, command: list[str]):
        self.command = command

    def install(self, url: str, artifact: bytes):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "app.pb"
            path.write_bytes(artifact)
            subprocess.run([*self.command, "install", str(path), "--url", url], check=True, timeout=60)

    @asynccontextmanager
    async def start(self, url: str, stderr: int | None = None):
        process = await asyncio.create_subprocess_exec(
            *self.command, "run", "--port", "0", "--url", url, stdout=asyncio.subprocess.PIPE, stderr=stderr
        )
        try:
            assert process.stdout
            address = (await process.stdout.readline()).decode().strip()
            assert address.startswith("ws://"), "the runtime did not start"
            yield address, process
        finally:
            if process.returncode is None:
                process.terminate()
            await process.wait()

    @asynccontextmanager
    async def run(self, url: str):
        async with self.start(url) as (address, _):
            yield address


class Python(Command):
    """The installed wheel. With an error, the runtime has to stop on its own and say why."""

    def __init__(self, error: str = ""):
        super().__init__(RUNTIME)
        self.error = error

    def install(self, url: str, artifact: bytes):
        super().install(url, artifact)
        with psycopg.connect(url, autocommit=True) as db:
            stored = db.execute("SELECT artifact, fingerprint FROM mw.deployment").fetchall()
        assert stored == [(artifact, hashlib.sha256(artifact).hexdigest())]

    @asynccontextmanager
    async def run(self, url: str):
        async with self.start(url, asyncio.subprocess.PIPE if self.error else None) as (address, process):
            yield address
            if self.error:
                _, stderr = await process.communicate()
                assert process.returncode and self.error in stderr.decode(), (process.returncode, stderr.decode())


async def check(command: list[str]):
    if __package__:
        from . import scenarios
    else:
        # Isolated mode leaves out the directory of the script. Loading the one file by its path keeps
        # everything else in the checkout out of reach.
        spec = spec_from_file_location("scenarios", Path(__file__).with_name("scenarios.py"))
        assert spec and spec.loader
        scenarios = module_from_spec(spec)
        # Dataclasses look up their module by name while the file runs.
        sys.modules[spec.name] = scenarios
        spec.loader.exec_module(scenarios)

    # The relay sees the gap. Only DDIR can tell that the result ignores a pending receipt.
    errors = {"skipped fact": "invalid fact sequence", "forged result": "invalid invocation facts"}
    runtime = Command(command) if command else Python()
    await scenarios.outputs(runtime)
    for fault, error in errors.items():
        await scenarios.rejected(runtime if command else Python(error), fault)
    await scenarios.evidence(runtime)


def main():
    command = sys.argv[1:]
    check_environment([*ABSENT, "mz_workflows_runtime"] if command else ABSENT)
    asyncio.run(check(command))
    print("standalone conformance: ok")


if __name__ == "__main__":
    main()
