"""Check one installed wheel. scripts/check_wheels.sh runs this where only its dependencies are installed."""

import asyncio
import sys
from importlib import import_module
from importlib.metadata import entry_points
from importlib.util import find_spec
from pathlib import Path
from pkgutil import walk_packages
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
# The sources of each package, its command, and what must not come with it.
PACKAGES = {
    "contracts": (
        ["packages/contracts/src/mz_workflows_contracts"],
        [],
        [
            "mz_workflows_host",
            "mz_workflows",
            "mz_workflows_core",
            "mz_workflows_runtime",
            "greenlet",
            "psycopg",
            "pydantic",
            "websockets",
        ],
    ),
    "core": (
        ["packages/core/src/mz_workflows_core"],
        [],
        ["mz_workflows_host", "mz_workflows", "mz_workflows_runtime", "greenlet", "psycopg", "pydantic", "websockets"],
    ),
    "runtime": (
        ["packages/runtime/src/mz_workflows_runtime"],
        ["mz-workflows"],
        ["mz_workflows_host", "mz_workflows", "mz_workflows_core", "greenlet", "pydantic"],
    ),
    "native": (
        ["sdk-core/python/mz_workflows_host"],
        [],
        [
            "mz_workflows",
            "mz_workflows_core",
            "mz_workflows_runtime",
            "greenlet",
            "grpc_tools",
            "psycopg",
            "pydantic",
            "websockets",
        ],
    ),
    "sdk": (
        ["src/mz_workflows"],
        ["mz-workflows-sdk"],
        ["mz_workflows_core", "mz_workflows_runtime", "anthropic", "grpc_tools", "openai", "psycopg"],
    ),
}
# Importing these without their extra raises ImportError.
EXTRAS = {"mz_workflows.agents.anthropic", "mz_workflows.agents.openai"}


def files(root: Path) -> dict[str, bytes]:
    """Every file except the extension, which an editable install also builds into the checkout."""
    found = {path.relative_to(root): path for path in root.rglob("*") if path.is_file()}
    return {
        name.as_posix(): path.read_bytes()
        for name, path in found.items()
        if path.suffix != ".so" and not any(part.startswith((".", "__pycache__")) for part in name.parts)
    }


def check_source(source: Path):
    package = import_module(source.name)
    installed = Path(package.__path__[0])
    assert installed != source, "this checks an installed wheel, not the checkout"
    different = sorted({file for file, _ in files(installed).items() ^ files(source).items()})
    assert not different, different
    for module in walk_packages(package.__path__, f"{source.name}."):
        if module.name not in EXTRAS:
            import_module(module.name)


def check_runtime():
    from mz_workflows_runtime import deployment, engine, programs, waits

    expected = {*programs.DEFINITIONS, *(f"program/{part}" for part in programs.PARTS), "waits"}
    ddp = programs.DDP_ROOT
    assert {path.relative_to(ddp).with_suffix("").as_posix() for path in ddp.rglob("*.ddp")} == expected
    assert engine.program(1) and waits.QUERY
    for script in ("bridge.sql", "inputs.sql"):
        conn = Mock()
        deployment._script(conn, script)
        assert conn.execute.called, script


def check_native():
    from mz_workflows_host import _native
    from mz_workflows_host.planning import Plan

    session, closed = _native.open(b"\xff")
    assert session is None and closed
    assert Plan("saga").next == {"proceed": {}}


async def check_sdk():
    """Run the callbacks of a real application on the installed core, against the runtime's side of a trace."""
    from websockets.asyncio.server import ServerConnection, serve

    # Installed packages come first on the path, so the checkout supplies only the application and its trace.
    sys.path.append(str(ROOT))
    from mz_workflows.sdk import worker
    from mz_workflows_contracts.protocol import runtime_pb2 as pb
    from tests.protocol.traces import app, traces

    assert "mz_workflows_host._native" in sys.modules, "the SDK does not use the Rust core"
    trace = traces()["nested call and repeat"]
    sent: list[pb.Frame] = []

    async def runtime(socket: ServerConnection):
        for side, frame in trace:
            if side == "runtime":
                await socket.send(frame.SerializeToString())
            else:
                sent.append(pb.Frame.FromString(await socket.recv(decode=False)))
        await socket.close()

    async with asyncio.timeout(10), serve(runtime, "127.0.0.1", 0) as server:
        await worker.serve(app, f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/connect")
    assert sent == [frame for side, frame in trace if side == "worker"]


def main(name: str):
    paths, commands, absent = PACKAGES[name]
    present = [module for module in absent if find_spec(module)]
    assert not present, present
    sources = [ROOT / path for path in paths]
    for source in sources:
        check_source(source)
    modules = {source.name for source in sources}
    scripts = [e for e in entry_points(group="console_scripts") if e.module.partition(".")[0] in modules]
    assert [script.name for script in scripts] == commands
    for script in scripts:
        sys.argv = [script.name, "--help"]
        try:
            script.load()()
        except SystemExit as done:
            assert done.code == 0
        else:
            raise AssertionError("--help did not exit")
    if name == "runtime":
        check_runtime()
    elif name == "native":
        check_native()
    elif name == "sdk":
        asyncio.run(check_sdk())


main(sys.argv[1])
