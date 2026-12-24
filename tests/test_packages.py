"""Each package imports exactly what it declares. scripts/check_wheels.sh checks the built wheels."""

import ast
import re
import sys
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = {
    "packages/contracts/src/mz_workflows_contracts": {"protobuf"},
    "packages/core/src/mz_workflows_core": {"mz-workflows-contracts"},
    "packages/runtime/src/mz_workflows_runtime": {"mz-workflows-contracts", "psycopg", "websockets"},
    "src/mz_workflows": {
        "anthropic",
        "greenlet",
        "mz-workflows-contracts",
        "mz-workflows-core",
        "openai",
        "protobuf",
        "pydantic",
        "websockets",
    },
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
    source = ROOT / path
    project = tomllib.loads((source.parents[1] / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    extras = project.get("optional-dependencies", {}).values()
    requirements = [*project["dependencies"], *(item for extra in extras for item in extra)]
    assert {re.split(r"[^\w-]", item)[0] for item in requirements} == PACKAGES[path]
    modules = {"google" if item == "protobuf" else item.replace("-", "_") for item in PACKAGES[path]}
    assert imports(source) - sys.stdlib_module_names - {source.name} == modules


def test_the_runtime_has_no_way_to_load_code():
    found = imports(ROOT / "packages/runtime/src/mz_workflows_runtime")
    assert not found & {"importlib", "inspect", "pickle", "pkgutil", "runpy"}
