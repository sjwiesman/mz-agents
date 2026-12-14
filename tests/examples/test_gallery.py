"""Run the public scenarios against Materialize without credentials or network model calls."""

import asyncio
from functools import partial

import pytest

from examples.agents import provider
from examples.agents.booking import demo as booking
from examples.agents.catalog import demo as catalog
from examples.agents.editor import demo as editor
from examples.agents.live import demo as shipping
from examples.agents.mailbox import demo as mailbox
from examples.agents.supervisor import demo as supervisor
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
    [
        (shipping, answers.shipping),
        (supervisor, answers.support),
        (supervisor, partial(answers.support, checks=("region", "balance"))),
        (booking, answers.booking),
        (catalog, answers.catalog),
        (editor, answers.editor),
        (mailbox, answers.mailbox),
    ],
    ids=["shipping", "supervisor", "region-first", "booking", "catalog", "editor", "mailbox"],
)
def test_agent(mz, monkeypatch, demo, answer):
    monkeypatch.setattr(provider, "complete", answer)
    asyncio.run(demo.main())
