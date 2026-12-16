"""Compare DDIR matching to an oldest-waiting-first queue."""

import asyncio
from random import Random

import pytest

from mz_workflows.ddir.codec import Update
from mz_workflows.ddir.engine import INPUTS, PROGRAM
from mz_workflows.ddir.server import pulse, server


@pytest.mark.parametrize("workers", [1, 4])
def test_parallel_assignment(workers):
    async def check():
        async with server(PROGRAM, INPUTS, workers) as db:
            assignments = await db.tail("assigned")
            rng = Random(2)
            slots = set(range(4))
            owners = [("quote", str(i)) for i in range(16)]
            held = {}
            queue = {}
            values = {}
            seen = set()
            changes = [("bindings", Update("orders", ("quote", "@quote"))), *(("slots", Update(s)) for s in slots)]
            for epoch in range(1, 41):
                # Every completion deliberately leaves its work outstanding.
                # Include repeated and old completions for the same slot.
                changes.extend(pulse("tick", (), epoch, epoch))
                for slot, (start, _) in list(held.items()):
                    if rng.random() < 0.7:
                        del held[slot]
                        changes.extend(pulse("done", (slot, start), (), epoch))
                        changes.extend(pulse("done", (slot, start), (), epoch))
                    changes.extend(pulse("done", (slot, 0), (), epoch))
                for owner in owners:
                    if epoch == 1 or rng.random() < 0.1:
                        k = ("orders", owner[1])
                        if owner in values:
                            changes.append(("rows", Update(k, values[owner], -1)))
                        values[owner] = str(epoch)
                        changes.append(("rows", Update(k, values[owner])))
                for owner in owners:
                    if not any(o == owner for _, o in held.values()):
                        queue.setdefault(owner, epoch)
                ready = sorted(queue, key=lambda o: (queue[o], o))
                expected = set()
                for slot, o in zip(sorted(slots - held.keys()), ready, strict=False):
                    del queue[o]
                    held[slot] = (epoch, o)
                    expected.add(Update((slot, epoch), (o, ("quote", values[o])), 1, epoch))
                    seen.add(o)
                await db.advance(changes)
                changes = []
                assert {u for u in assignments.drain(epoch) if u.diff > 0} == expected
            assert seen == set(owners)

    asyncio.run(check())
