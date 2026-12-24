"""The runtime shares a package with the SDK and never loads it."""

import subprocess
import sys

import pytest

import mz_workflows

LOADED = """
import pkgutil, sys
from importlib import import_module

package = import_module(sys.argv[1])
for module in pkgutil.iter_modules(package.__path__, package.__name__ + "."):
    import_module(module.name)
sdk = "mz_workflows.sdk", "mz_workflows.agents", "mz_workflows.saga"
print(*(name for name in sys.modules if name.startswith(sdk)))
"""


@pytest.mark.parametrize("package", ["mz_workflows.runtime", "mz_workflows.protocol", "mz_workflows_contracts"])
def test_the_sdk_stays_out(package):
    done = subprocess.run([sys.executable, "-c", LOADED, package], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == []


def test_every_export_resolves():
    for name in mz_workflows.__all__:
        assert getattr(mz_workflows, name) is not None
    with pytest.raises(AttributeError, match="missing"):
        _ = mz_workflows.missing  # ty: ignore[missing-attribute]
