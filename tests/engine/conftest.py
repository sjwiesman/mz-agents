import itertools

import psycopg
import pytest

from tests.engine.harness import MZ_URL, Engine, fresh_engine


def _reachable() -> bool:
    try:
        with psycopg.connect(MZ_URL, connect_timeout=3):
            return True
    except psycopg.Error:
        return False


@pytest.fixture(scope="module")
def engine() -> Engine:
    if not _reachable():
        pytest.skip(f"Materialize not reachable at {MZ_URL}")
    with fresh_engine() as e:
        yield e


_ids = itertools.count()


@pytest.fixture
def ns() -> str:
    """A prefix that keeps each test's rows apart in a shared database."""
    return f"t{next(_ids)}"
