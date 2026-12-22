"""Run the public scenarios against Materialize without credentials or network model calls."""

import asyncio

import pytest

from examples.agents import provider
from examples.agents.cash_application import demo as cash_application
from examples.agents.drug_safety import demo as drug_safety
from examples.agents.fraud_ring import demo as fraud_ring
from examples.agents.freight import demo as freight
from examples.agents.quality import demo as quality
from examples.agents.storm import demo as storm
from examples.workflows.checkout import demo as checkout
from examples.workflows.dunning import demo as dunning
from examples.workflows.inspection import demo as inspection
from examples.workflows.parcels import demo as parcels
from examples.workflows.studios import demo as studios
from examples.workflows.trading import demo as trading
from examples.workflows.warehouse import demo as warehouse
from examples.workflows.workspaces import demo as workspaces
from tests.examples import answers


@pytest.mark.parametrize(
    "demo",
    [checkout, trading, warehouse, dunning, parcels, studios, inspection, workspaces],
    ids=["checkout", "trading", "warehouse", "dunning", "parcels", "studios", "inspection", "workspaces"],
)
def test_workflow(mz, demo):
    asyncio.run(demo.main())


@pytest.mark.parametrize(
    "demo, answer",
    [
        (quality, answers.quality),
        (freight, answers.freight),
        (cash_application, answers.cash_application),
        (fraud_ring, answers.fraud_ring),
        (drug_safety, answers.drug_safety),
        (storm, answers.storm),
    ],
    ids=["quality", "freight", "cash_application", "fraud_ring", "drug_safety", "storm"],
)
def test_agent(mz, monkeypatch, demo, answer):
    monkeypatch.setattr(provider, "complete", answer)
    asyncio.run(demo.main())
