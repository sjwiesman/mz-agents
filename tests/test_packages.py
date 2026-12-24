"""Each package imports exactly what it declares. scripts/check_wheels.sh checks the built wheels."""

import ast
import re
import runpy
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
# The modules of each project and what it requires.
PACKAGES = {
    "packages/contracts": (["src/mz_workflows_contracts"], {"protobuf"}),
    "packages/core": (["src/mz_workflows_core"], {"mz-workflows-contracts"}),
    "packages/runtime": (["src/mz_workflows_runtime"], {"mz-workflows-contracts", "psycopg", "websockets"}),
    "sdk-core/python": (
        ["mz_sdk_python", "mz_workflows_host"],
        {"mz-workflows-contracts", "protobuf", "pydantic", "websockets"},
    ),
    ".": (
        ["src/mz_workflows"],
        {
            "anthropic",
            "greenlet",
            "mz-sdk-python",
            "mz-workflows-contracts",
            "openai",
            "protobuf",
            "pydantic",
            "websockets",
        },
    ),
}


def imports(source: Path) -> set[str]:
    found = set()
    for path in source.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                found.update(alias.name.partition(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                found.add(node.module.partition(".")[0])
    return found


@pytest.mark.parametrize("path", PACKAGES)
def test_a_package_imports_what_it_declares(path):
    names, declared = PACKAGES[path]
    sources = [ROOT / path / name for name in names]
    project = tomllib.loads((ROOT / path / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    extras = project.get("optional-dependencies", {}).values()
    requirements = [*project["dependencies"], *(item for extra in extras for item in extra)]
    assert {re.split(r"[^\w-]", item)[0] for item in requirements} == declared
    modules = {"google" if item == "protobuf" else item.replace("-", "_") for item in declared}
    found = set().union(*map(imports, sources))
    assert found - sys.stdlib_module_names - {source.name for source in sources} == modules


def test_the_runtime_has_no_way_to_load_code():
    found = imports(ROOT / "packages/runtime/src/mz_workflows_runtime")
    assert not found & {"importlib", "inspect", "pickle", "pkgutil", "runpy"}


def test_the_generated_host_modules_match_their_schemas(tmp_path):
    host = ROOT / "sdk-core/python"
    stage = runpy.run_path(str(host / "stage.py"))
    stage["generate"](tmp_path)
    written = sorted(path.relative_to(tmp_path).as_posix() for path in tmp_path.rglob("*") if path.is_file())
    assert written == sorted(stage["GENERATED"])
    for name in written:
        assert (host / name).read_bytes() == (tmp_path / name).read_bytes(), f"run {host / 'stage.py'} generate"
