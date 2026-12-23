"""Additional application patterns over the same SDK and runtime."""

import asyncio

import pytest

from examples.workflows.batch import demo as batch
from examples.workflows.claims import demo as claims
from examples.workflows.ordered import demo as ordered
from examples.workflows.payments import demo as payments
from examples.workflows.renders import demo as renders
from examples.workflows.reviews import demo as reviews
from examples.workflows.saga import demo as saga
from examples.workflows.trailers import demo as trailers


@pytest.mark.parametrize(
    "demo",
    [batch, claims, ordered, saga, reviews, payments, renders, trailers],
    ids=["batch", "claims", "ordered", "saga", "reviews", "payments", "renders", "trailers"],
)
def test_pattern(mz, demo):
    asyncio.run(demo.main())
