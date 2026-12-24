"""Check one installed wheel. scripts/check_wheels.sh runs this where only its dependencies are installed."""

import sys
from importlib import import_module
from importlib.metadata import entry_points
from importlib.util import find_spec
from pathlib import Path
from pkgutil import walk_packages
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
# The source of each package, its command, and what must not come with it.
PACKAGES = {
    "contracts": (
        "packages/contracts/src/mz_workflows_contracts",
        [],
        ["mz_workflows", "mz_workflows_core", "mz_workflows_runtime", "greenlet", "psycopg", "pydantic", "websockets"],
    ),
    "core": (
        "packages/core/src/mz_workflows_core",
        [],
        ["mz_workflows", "mz_workflows_runtime", "greenlet", "psycopg", "pydantic", "websockets"],
    ),
    "runtime": (
        "packages/runtime/src/mz_workflows_runtime",
        ["mz-workflows"],
        ["mz_workflows", "mz_workflows_core", "greenlet", "pydantic"],
    ),
    "sdk": ("src/mz_workflows", ["mz-workflows-sdk"], ["mz_workflows_runtime", "anthropic", "openai", "psycopg"]),
}
# Importing these without their extra raises ImportError.
EXTRAS = {"mz_workflows.agents.anthropic", "mz_workflows.agents.openai"}


def files(root: Path) -> dict[str, bytes]:
    found = {path.relative_to(root): path for path in root.rglob("*") if path.is_file()}
    return {
        name.as_posix(): path.read_bytes()
        for name, path in found.items()
        if not any(part.startswith((".", "__pycache__")) for part in name.parts)
    }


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


def main(name: str):
    path, commands, absent = PACKAGES[name]
    source = ROOT / path
    package = import_module(source.name)
    installed = Path(package.__path__[0])
    assert installed != source, "this checks an installed wheel, not the checkout"
    different = sorted({file for file, _ in files(installed).items() ^ files(source).items()})
    assert not different, different
    present = [module for module in absent if find_spec(module)]
    assert not present, present
    for module in walk_packages(package.__path__, f"{source.name}."):
        if module.name not in EXTRAS:
            import_module(module.name)
    scripts = [e for e in entry_points(group="console_scripts") if e.module.partition(".")[0] == source.name]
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


main(sys.argv[1])
