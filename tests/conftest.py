"""Shared fixtures.

Tests that need Materialize use the `mz` fixture, usually through
`pytestmark = pytest.mark.usefixtures("mz")`. Without a reachable Materialize
they skip, or fail when MZ_REQUIRED=1 so CI cannot pass by skipping them.
"""

from __future__ import annotations

import os

import pytest

DEFAULT_URL = "postgresql://materialize@localhost:16875/materialize"

MZ_URL = os.environ.get("MZ_URL", DEFAULT_URL)


@pytest.fixture(scope="session")
def mz() -> str:
    """The Materialize URL, once it is known to be reachable."""
    # The tests of the contracts and the core run where no database driver is installed.
    import psycopg

    try:
        psycopg.connect(MZ_URL, connect_timeout=3).close()
    except psycopg.Error as e:
        if os.environ.get("MZ_REQUIRED") == "1":
            pytest.fail(f"Materialize not reachable at {MZ_URL}: {e}")
        pytest.skip(f"Materialize not reachable at {MZ_URL}")
    return MZ_URL
