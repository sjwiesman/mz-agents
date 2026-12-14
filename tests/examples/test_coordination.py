"""Additional application patterns over the same SDK and runtime."""

import asyncio

import pytest

from examples.workflows.batch import demo as batch
from examples.workflows.claims import demo as claims
from examples.workflows.ordered import demo as ordered
from examples.workflows.saga import demo as saga


@pytest.mark.parametrize("demo", [batch, claims, ordered, saga], ids=["batch", "claims", "ordered", "saga"])
def test_pattern(mz, demo):
    asyncio.run(demo.main())
