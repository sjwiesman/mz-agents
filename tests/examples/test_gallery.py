"""Run the public scenarios against Materialize without credentials or network model calls."""

import asyncio

import pytest

from examples.agents import provider
from examples.agents.bookshop import demo as bookshop
from examples.agents.incidents import demo as incidents
from examples.agents.pickup import demo as pickup
from examples.workflows.dunning import demo as dunning
from examples.workflows.inspection import demo as inspection
from examples.workflows.parcels import demo as parcels
from examples.workflows.studios import demo as studios
from examples.workflows.workspaces import demo as workspaces
from tests.examples import answers


@pytest.mark.parametrize(
    "demo",
    [dunning, parcels, studios, inspection, workspaces],
    ids=["dunning", "parcels", "studios", "inspection", "workspaces"],
)
def test_workflow(mz, demo):
    asyncio.run(demo.main())


@pytest.mark.parametrize(
    "demo, answer",
    [(pickup, answers.pickup), (incidents, answers.incidents), (bookshop, answers.bookshop)],
    ids=["pickup", "incidents", "bookshop"],
)
def test_agent(mz, monkeypatch, demo, answer):
    monkeypatch.setattr(provider, "complete", answer)
    asyncio.run(demo.main())
