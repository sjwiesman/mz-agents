"""Inspect wire facts and relay them with scripted, pinned DDIR reads."""

import asyncio
from typing import Any
from unittest.mock import AsyncMock

from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.inputs import AssignmentId, Evaluation
from mz_workflows_runtime.stream import Stream


class Reads:
    """Read from a real server, and keep the staged rows for the test to send, change or drop."""

    def __init__(self, db, rows):
        self.peek, self.request, self.rows = db.peek, db.request, rows

    async def stage(self, rows):
        self.rows.extend(rows)


class Relay:
    def __init__(self, app, invoke, *, epoch=1, db=None):
        self.app, self.invoke = app, invoke
        workflow, key = invoke.owner.split(":", 1)
        self.job = Evaluation(AssignmentId(1, epoch), (workflow, key), invoke.fn, invoke.args)
        self.facts = []
        self.rows = []
        self.db: Any = Reads(db, self.rows) if db else AsyncMock()
        if db is None:
            self.db.peek.return_value = []
            self.db.stage.side_effect = self.rows.extend
        self.deployed = load(app.build_artifact())
        self.stream = Stream(self.db, self.deployed, self.job, "proposal")

    async def exchange(self, batch):
        self.facts.extend(batch.facts)
        response = await self.stream.batch(batch)
        if isinstance(response, pb.Found):
            return pb.Frame(found=response)
        if isinstance(response, pb.Values):
            return pb.Frame(values=response)
        return None

    async def run(self, batch_size=128):
        result = await evaluate(self.app, self.invoke, self.exchange, self.job.id.epoch, batch_size)
        return await self.stream.finish(result)

    def values(self, channel):
        return [row.value[-1] for name, row in self.rows if name == channel and isinstance(row.value, tuple)]


def terminal(app, invoke, read_at=0):
    facts = []

    async def exchange(batch):
        facts.extend(batch.facts)

    finish = asyncio.run(evaluate(app, invoke, exchange, read_at))
    assert finish.count == len(facts) == 1
    return facts[0].end
