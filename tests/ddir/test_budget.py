"""DDIR schedules a root that runs out of calls in the order that scripts/measure_stream.py assumes."""

import asyncio

from mz_workflows_contracts.protocol import runtime_pb2 as pb
from mz_workflows_runtime.codec import Update, checked
from mz_workflows_runtime.engine import INPUTS, PROGRAM
from mz_workflows_runtime.registration import registration
from mz_workflows_runtime.server import pulse, server
from mz_workflows_runtime.shard import ASSIGNMENT, EVALUATION
from scripts.measure_stream import DEPLOYED, OWNER, app, record
from tests.protocol.relay import Relay


def test_the_benchmark_follows_the_engine():
    async def run():
        expected = [(run.job.fn, run.job.args) for run in await record(5, 2)]
        found = []
        async with server(PROGRAM, INPUTS) as db:
            driver = Update(("app.rows", OWNER[1]), '{"count":5}')
            await db.advance(
                [
                    *registration(DEPLOYED, "test", 30),
                    ("workers", Update(1, (DEPLOYED.fingerprint, 1))),
                    ("rows", driver),
                ]
            )
            while assigned := await db.peek("evaluate", db.epoch):
                [row] = assigned
                _, epoch = checked(ASSIGNMENT, row.key)
                owner, (fn, args) = checked(EVALUATION, row.value)
                found.append((fn, args))
                assert len(found) <= len(expected), found
                relay = Relay(app, pb.Invoke(fn=fn, owner=":".join(owner), args=args), epoch=epoch, db=db)
                finish = await relay.run(2)
                await db.stage(relay.rows)
                await db.advance(pulse("finish", finish.id, (1, finish.count), db.epoch + 1))
                assert not await db.peek("invalid", db.epoch)
            assert await db.peek("live", db.epoch) == [Update(OWNER, "true")]
        assert found == expected

    asyncio.run(run())
