"""Shared fixtures.

Tests that need Materialize use the `mz` fixture, usually through
`pytestmark = pytest.mark.usefixtures("mz")`. Without a reachable Materialize
they skip, or fail when MZ_REQUIRED=1 so CI cannot pass by skipping them.

The first test that uses `mz` drops the scratch databases a run that was killed
left behind (`SCRATCH` prefixes), so one run on a Materialize at a time.
"""

from __future__ import annotations

import os

import psycopg
import pytest
from psycopg import sql

from mz_workflows.testing import DEFAULT_URL

MZ_URL = os.environ.get("MZ_URL", DEFAULT_URL)

# The prefixes of the databases tests create and drop: Simulation (`sim_`), the engine harness (`wf_`), the
# CLI tests (`cli_`) and the end-to-end tests (`e2e_`). `demo_` is left alone: `--keep` keeps a demo's.
SCRATCH = ("sim_", "wf_", "cli_", "e2e_")


def drop_scratch(url: str) -> list[str]:
    """Drops every database whose name starts with a `SCRATCH` prefix. Returns their names."""
    with psycopg.connect(url, autocommit=True) as admin:
        names = [n for (n,) in admin.execute("SELECT name FROM mz_databases").fetchall() if n.startswith(SCRATCH)]
        for name in names:
            admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} CASCADE").format(sql.Identifier(name)))
    return names


@pytest.fixture(scope="session")
def mz() -> str:
    """The Materialize URL, once it is known to be reachable and the scratch databases of an earlier run
    are dropped."""
    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error as e:
        if os.environ.get("MZ_REQUIRED") == "1":
            pytest.fail(f"Materialize not reachable at {MZ_URL}: {e}")
        pytest.skip(f"Materialize not reachable at {MZ_URL}")
    drop_scratch(MZ_URL)
    return MZ_URL
