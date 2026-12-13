"""Measure range questions at the transport boundary and changed membership in SQL."""

import asyncio
from collections import Counter

from mz_workflows.protocol import runtime_pb2 as pb
from tests.engine.test_effects import connection
from tests.engine.test_loops import app, lab, ran


class Meter:
    def __init__(self, socket):
        self.socket = socket
        self.counts = Counter()

    def record(self, data):
        frame = pb.Frame.FromString(data)
        self.counts[frame.WhichOneof("message")] += 1
        self.counts["bytes"] += len(data)

    async def send(self, data):
        self.record(data)
        await self.socket.send(data)

    async def recv(self):
        data = await self.socket.recv()
        self.record(data)
        return data


def test_boundaries(mz):
    async def run():
        async with lab(mz, app, size=1024) as (rows, edit, tick, drain), connection(app, batch_size=1024) as socket:
            worker = Meter(socket)
            for size in (64, 256, 1024):
                ran.clear()
                edit({"driver": size})
                await drain(worker)
                assert ran == list(range(size))
                ran.clear()
                worker.counts.clear()
                edit({"driver": size})
                await drain(worker)
                clean = worker.counts.copy()
                assert not ran
                assert clean["lookup"] == size.bit_length()
                assert clean["fetch"] == 0
                assert clean["invoke"] == 1
                before = set(rows("SELECT eid FROM members WHERE owner='decide:i'"))
                assert len(before) == 2 * size - size.bit_length() + 1
                worker.counts.clear()
                pos = size // 2 + 1
                edit({pos: 4})
                await drain(worker)
                assert ran == [pos]
                assert worker.counts["fetch"] == 1
                after = set(rows("SELECT eid FROM members WHERE owner='decide:i'"))
                assert len(before - after) == len(after - before) == size.bit_length()
                print(size, dict(clean), dict(worker.counts), len(before - after), flush=True)

                # A blocked first leaf adds an open path. The old suffix
                # stays in one role even when its own evidence changes.
                ran.clear()
                active = set(rows("SELECT eid FROM candidates"))
                edit({0: 0})
                assert await tick(worker)
                assert ran == [0]
                assert rows("SELECT provider FROM needed_calls") == [("permission",)]
                paused = set(rows("SELECT eid FROM candidates"))
                assert active <= paused and len(paused - active) == 2
                edit({pos: 6})
                assert paused == set(rows("SELECT eid FROM candidates"))
                assert after == set(rows("SELECT eid FROM members"))
                assert not rows("SELECT owner FROM work")
                assert rows("SELECT provider FROM needed_calls") == [("permission",)]
                edit({0: 2})
                await drain(worker)
                assert ran == [0, pos]
                assert not rows("SELECT provider FROM needed_calls")

    asyncio.run(run())
