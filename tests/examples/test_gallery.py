"""Run the public scenarios against Materialize without credentials or network model calls."""

import asyncio

import pytest

from examples.agents.cash_application import demo as cash_application
from examples.agents.dispatch import demo as dispatch
from examples.agents.disruption import demo as disruption
from examples.agents.freight import demo as freight
from examples.agents.oncall import demo as oncall
from examples.agents.quality import demo as quality
from examples.agents.rescue import demo as rescue
from examples.agents.restock import demo as restock
from examples.agents.support import demo as support
from examples.agents.trip import demo as trip
from examples.workflows.checkout import demo as checkout
from examples.workflows.dunning import demo as dunning
from examples.workflows.inspection import demo as inspection
from examples.workflows.parcels import demo as parcels
from examples.workflows.studios import demo as studios
from examples.workflows.trading import demo as trading
from examples.workflows.warehouse import demo as warehouse
from examples.workflows.workspaces import demo as workspaces


@pytest.mark.parametrize(
    "demo",
    [checkout, trading, warehouse, dunning, parcels, studios, inspection, workspaces],
    ids=["checkout", "trading", "warehouse", "dunning", "parcels", "studios", "inspection", "workspaces"],
)
def test_workflow(mz, demo):
    asyncio.run(demo.main())


@pytest.mark.parametrize(
    "demo",
    [quality, freight, cash_application, dispatch, oncall, rescue, restock, support, disruption, trip],
    ids=[
        "quality",
        "freight",
        "cash_application",
        "dispatch",
        "oncall",
        "rescue",
        "restock",
        "support",
        "disruption",
        "trip",
    ],
)
def test_agent(mz, monkeypatch, demo):
    monkeypatch.delenv("EXAMPLE_MODEL", raising=False)
    asyncio.run(demo.main())
