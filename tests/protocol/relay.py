"""Inspect wire facts and relay them with scripted, pinned DDIR reads."""

import asyncio
from unittest.mock import AsyncMock

from mz_workflows.sdk.worker import evaluate
from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.codec import Tagged, optional
from mz_workflows_runtime.deployment import load
from mz_workflows_runtime.inputs import AssignmentId, Audience, Evaluation
from mz_workflows_runtime.providers import Answer
from mz_workflows_runtime.stream import Stream

# The audiences of a scripted receipt.
SHARED, PRIVATE = Audience.SHARED(), Audience.PRIVATE


def receipt(outcome: Tagged, acquired_by: tuple[str, str] | None = None, operation: str = "op") -> Answer:
    """What the receipts lookup returns. A saga that may give the success back is its grantee."""
    return Answer(operation, outcome, optional(acquired_by))


class Relay:
    def __init__(self, app, invoke, *, epoch=1, db=None):
        self.app, self.invoke = app, invoke
        workflow, key = invoke.owner.split(":", 1)
        self.job = Evaluation(AssignmentId(1, epoch), (workflow, key), invoke.fn, invoke.args)
        self.events = asyncio.Queue()
        self.db = db or AsyncMock()
        if db is None:
            self.db.peek.return_value = []
        self.deployed = load(app.build_artifact())
        self.stream = Stream(self.db, self.deployed, self.job, self.events)
        self.facts = []
        self.rows = []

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
        completion = await self.stream.finish(result)
        while not self.events.empty():
            self.rows.extend(self.events.get_nowait().rows)
        return completion

    def values(self, channel):
        return [row.value[-1] for name, row in self.rows if name == channel and isinstance(row.value, tuple)]


def terminal(app, invoke, read_at=0):
    facts = []

    async def exchange(batch):
        facts.extend(batch.facts)

    finish = asyncio.run(evaluate(app, invoke, exchange, read_at))
    assert finish.count == len(facts) == 1
    return facts[0].end
