import hashlib
import itertools
from collections.abc import Iterator

import pytest

from tests.engine.harness import SETUP, Engine, fresh_deployed, manifest


@pytest.fixture(scope="package")
def engine(mz: str) -> Iterator[Engine]:
    """One deployed engine for the engine tests, dropped when they finish so its dataflows do not slow
    later tests. Tests keep apart by namespacing their rows with `ns`."""
    with fresh_deployed([manifest()], SETUP) as e:
        e.execute("INSERT INTO support.refund_policy VALUES ('default', 20000)")
        yield e


_ids = itertools.count()


def hexid(*parts: str) -> str:
    """A fingerprint-shaped ID (32 lowercase hex, docs/keys.abnf) unique to `parts`."""
    return hashlib.md5("/".join(parts).encode()).hexdigest()


@pytest.fixture
def ns() -> str:
    """A prefix that keeps each test's rows apart in a shared database."""
    return f"t{next(_ids)}"
