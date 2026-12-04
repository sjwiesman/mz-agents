"""The guide names only what the code has: every `ctx.`, `client.` and `sim.` attribute it uses, and every
name it imports from `mz_workflows`, exists."""

from __future__ import annotations

import importlib
import importlib.util
import inspect
import re
from pathlib import Path

import pytest

from mz_workflows import Ctx
from mz_workflows.client import CaseHandle, Client
from mz_workflows.testing import Simulation

GUIDE = Path(__file__).resolve().parents[2] / "docs" / "guide"
PAGES = sorted(GUIDE.rglob("*.md"))

# Receivers the guide writes, and what each one is.
RECEIVERS = {
    "ctx": (Ctx,),
    "client": (Client,),
    "Client": (Client,),
    "sim": (Simulation,),
    "handle": (CaseHandle,),
}
ATTR = re.compile(r"\b(ctx|client|Client|sim)\.([a-z_][A-Za-z0-9_]*)\b")
IMPORT = re.compile(r"^\s*from (mz_workflows[\w.]*) import \(?([^)\n]+)\)?", re.M)


def _names() -> list[tuple[str, str, str]]:
    found = []
    for page in PAGES:
        text = page.read_text()
        for receiver, attr in ATTR.findall(text):
            if attr == "md":  # A link to a reference page, such as ctx.md.
                continue
            found.append((page.relative_to(GUIDE).as_posix(), receiver, attr))
    return sorted(set(found))


def _imports() -> list[tuple[str, str, str]]:
    found = []
    for page in PAGES:
        for module, names in IMPORT.findall(page.read_text()):
            for name in names.split(","):
                name = name.strip().split(" as ")[0]
                if name and name.isidentifier():
                    found.append((page.relative_to(GUIDE).as_posix(), module, name))
    return sorted(set(found))


def _has(cls: type, attr: str) -> bool:
    """Whether `cls` has `attr`: on the class, or set on an instance by one of its methods."""
    if hasattr(cls, attr):
        return True
    source = "".join(inspect.getsource(c) for c in cls.__mro__ if c.__module__.startswith("mz_workflows"))
    return (
        re.search(rf"\bself\.{attr}\b\s*(?::[^=]+)?=", source) is not None
        or re.search(rf"\bself\.{attr}\s*,", source) is not None
    )


@pytest.mark.parametrize("page, receiver, attr", _names())
def test_every_attribute_the_guide_uses_exists(page: str, receiver: str, attr: str) -> None:
    assert any(_has(cls, attr) for cls in RECEIVERS[receiver]), f"{page}: {receiver}.{attr} does not exist"


@pytest.mark.parametrize("page, module, name", _imports())
def test_every_name_the_guide_imports_exists(page: str, module: str, name: str) -> None:
    try:
        mod = importlib.import_module(module)
    except ImportError as e:
        if module.startswith("mz_workflows.integrations"):
            pytest.skip(f"{module} needs an optional extra: {e}")
        raise
    assert hasattr(mod, name) or importlib.util.find_spec(f"{module}.{name}") is not None, (
        f"{page}: {module} has no {name}"
    )
