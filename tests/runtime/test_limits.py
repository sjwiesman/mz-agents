"""The runtime allows itself the open files that its workers need."""

import subprocess
import sys

import pytest

resource = pytest.importorskip("resource")

SCRIPT = """
import resource, sys
from mz_workflows_runtime.cli import allow_connections
soft, hard, workers = map(int, sys.argv[1:])
resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
allow_connections(workers)
print(*resource.getrlimit(resource.RLIMIT_NOFILE))
"""


@pytest.mark.parametrize(
    ("soft", "hard", "workers", "after", "warns"),
    [
        (256, 1000, 256, "576 1000", False),
        # A higher limit stays.
        (900, 1000, 4, "900 1000", False),
        (256, 500, 256, "500 500", True),
    ],
)
def test_open_files(soft, hard, workers, after, warns):
    # A process can never raise its hard limit again, so each case has its own.
    done = subprocess.run(
        [sys.executable, "-c", SCRIPT, str(soft), str(hard), str(workers)], capture_output=True, text=True, check=True
    )
    assert done.stdout.strip() == after
    assert ("warning" in done.stderr) is warns
