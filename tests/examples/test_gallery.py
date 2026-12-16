"""Run the public scenarios against Materialize without credentials or network model calls."""

import asyncio

import pytest

from examples.agents import provider
from examples.agents.cash_application import demo as cash_application
from examples.agents.freight import demo as freight
from examples.agents.quality import demo as quality
from examples.workflows.checkout import demo as checkout
from examples.workflows.dunning import demo as dunning
from examples.workflows.imagery import demo as imagery
from examples.workflows.inspection import demo as inspection
from examples.workflows.parcels import demo as parcels
from examples.workflows.studios import demo as studios
from examples.workflows.trading import demo as trading
from examples.workflows.warehouse import demo as warehouse
from examples.workflows.workspaces import demo as workspaces
from tests.examples import answers


@pytest.mark.parametrize(
    "demo",
    [checkout, trading, warehouse, imagery, dunning, parcels, studios, inspection, workspaces],
    ids=["checkout", "trading", "warehouse", "imagery", "dunning", "parcels", "studios", "inspection", "workspaces"],
)
def test_workflow(mz, demo):
    asyncio.run(demo.main())


@pytest.mark.parametrize(
    "demo, answer",
    [(quality, answers.quality), (freight, answers.freight), (cash_application, answers.cash_application)],
    ids=["quality", "freight", "cash_application"],
)
def test_agent(mz, monkeypatch, demo, answer):
    monkeypatch.setattr(provider, "complete", answer)
    asyncio.run(demo.main())
