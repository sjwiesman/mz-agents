"""Run the in-process integration suite against both experimental substitutions."""

import pytest

from mz_workflows.ddir import engine

from .probes import ranked, specialized

if __name__ == "__main__":
    # The fixtures use small fixed pools. This bound must cover every slot
    # for the whole run. Install before pytest imports the test modules.
    engine.PROGRAM = ranked(32, specialized())
    raise SystemExit(
        pytest.main(["-q", "tests/ddir", "--ignore=tests/ddir/test_cli.py", "--ignore=tests/ddir/test_resolver.py"])
    )
